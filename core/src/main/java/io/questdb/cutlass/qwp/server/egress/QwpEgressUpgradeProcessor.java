/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.cutlass.qwp.server.egress;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.QueryHostUnavailableException;
import io.questdb.cutlass.SelectCache;
import io.questdb.cutlass.SelectCacheKey;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpRequestProcessor;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressFrameWriter;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.server.QwpIngressHttpProcessor;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.cutlass.qwp.websocket.WebSocketFrameParser;
import io.questdb.cutlass.qwp.websocket.WebSocketFrameWriter;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlTimeoutException;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.Net;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.ServerDisconnectException;
import io.questdb.network.Socket;
import io.questdb.std.AssociativeCache;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.Zstd;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.TestOnly;

/**
 * HTTP request processor for the QWP egress endpoint at {@code /read/v1}.
 * <p>
 * The processor owns three distinct responsibilities, each triggered by a
 * different callback from the HTTP framework:
 * <ol>
 *   <li><b>WebSocket handshake</b> ({@code onHeadersReady} -> {@code onRequestComplete}
 *       -> {@code resumeSend}). Validates the upgrade headers, writes the 101
 *       response, then defers {@code rawSocket.send} to
 *       {@code onRequestComplete} so a partial write (e.g. under
 *       {@code DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE}) can park the
 *       connection for write-ready; {@code resumeSend} finalises the protocol
 *       switch after the flush completes.</li>
 *   <li><b>Inbound frame dispatch</b> ({@code resumeRecv} -> {@code processWebSocketFrames}
 *       -> {@code dispatchEgressMessage}). Decodes WebSocket frames from the
 *       recv buffer and routes QWP messages: {@code QUERY_REQUEST} to
 *       {@link #handleQueryRequest}, {@code CANCEL} to {@link #handleCancel},
 *       {@code CREDIT} to {@link #handleCredit}, plus PING/PONG/CLOSE for
 *       WebSocket control frames.</li>
 *   <li><b>Query streaming</b> ({@link #streamResults}, re-entered from
 *       {@link #resumeStreaming}). Iterates the cursor
 *       batch-by-batch, emits {@code RESULT_BATCH} frames, and yields
 *       cooperatively on cancellation, credit exhaustion, or peer back-pressure.
 *       Non-SELECT statements (DDL / INSERT / UPDATE / ALTER / DROP / etc.) run
 *       synchronously via {@link #executeNonSelect} and reply with
 *       {@code EXEC_DONE}.</li>
 * </ol>
 * <p>
 * Per-connection state lives on {@link QwpEgressProcessorState} held via
 * {@code LocalValue} on the connection context. It carries the in-flight
 * cursor, schema registry, bind-variable service, credit / cancel flags, the
 * per-batch {@link QwpResultBatchBuffer}, and the connection-scoped SYMBOL
 * dictionary shared across queries on the same connection.
 * <p>
 * A request can ask for what /exec reports besides the rows, through the
 * query-details bits of {@code query_flags} (advertised by
 * {@code CAP_QUERY_DETAILS}): the error position, execution statistics, the
 * size of the whole result set, and a row window to page through it. The
 * answers ride as trailers on {@code QUERY_ERROR}, {@code RESULT_END} and
 * {@code EXEC_DONE}; a request without those bits gets the baseline frames.
 * <p>
 * Wire-level flags on every {@code RESULT_BATCH}: {@code FLAG_DELTA_SYMBOL_DICT}
 * (SYMBOL values ship once per connection, per-row payload is a varint id) and
 * {@code FLAG_GORILLA} (TIMESTAMP / TIMESTAMP_NANOS / DATE columns carry a 1-byte
 * encoding discriminator; ordered columns compress via delta-of-delta, jumpy
 * ones fall back to raw).
 */
public class QwpEgressUpgradeProcessor implements HttpRequestProcessor, QuietCloseable {

    /**
     * Phase 1 row cap on a single batch. The size cap is enforced separately
     * via partial-emit: {@link QwpResultBatchBuffer#findLargestEmittablePrefix}
     * binary-searches the largest row prefix that fits inside the send buffer
     * and the remainder carries over into the next batch. Larger batches
     * amortise per-batch overhead (WS header, send syscall, client queue
     * hand-off) across more rows, which is the dominant
     * per-byte throughput lever once the per-row emit cost has been
     * columnarised. Client cap is 1_048_576 so there is ample headroom for
     * future raises if wider schemas benefit.
     * <p>
     * Exposed as public only so batch-boundary tests can pin their assertions
     * against the live value; bumping this constant won't silently turn tests
     * into no-ops.
     */
    public static final int MAX_ROWS_PER_BATCH = 16_384;
    /**
     * {@link #pageFrameOrder} of a query that streams through its RecordCursor.
     */
    public static final int NO_PAGE_FRAMES = -1;
    // Tests swap this logger via reflection through LogFactory.enableGuaranteedLogging().
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(QwpEgressUpgradeProcessor.class);
    private static final LocalValue<QwpEgressProcessorState> LV = new LocalValue<>();
    // Carries the byte count of a 4xx upgrade rejection staged in the raw
    // response buffer by onHeadersReady, to be flushed by onRequestComplete
    // (which is allowed to propagate PeerIsSlowToReadException to the
    // framework's park-on-write path). Mirrors the same construct on the
    // ingress side; sized for the rare 400 / 426 rejection paths --
    // successful upgrades use the QwpEgressProcessorState handshake flush
    // flags instead and never touch this LocalValue.
    private static final LocalValue<RejectFlushTracker> REJECT_FLUSH = new LocalValue<>();
    /**
     * Space the handshake send buffer must have left for the SERVER_INFO frame
     * after the 101 response: 26 bytes of fixed body fields, 2 bytes for the
     * CAP_ZONE length prefix, 2 bytes for the browser compression trailer, and
     * 65535 bytes -- the u16 wire cap -- for each of cluster_id and node_id.
     * <p>
     * A configured zone_id shares that same reservation instead of extending
     * it: {@link QwpEgressFrameWriter#writeServerInfo} gives each id whatever
     * is left of the cap it was handed and truncates the rest, so the frame
     * cannot overrun the buffer even with all three ids at their wire maximum.
     * Sizing the check for two full-length ids keeps the required buffer at
     * ~128 KB rather than ~192 KB while still rejecting one too small to carry
     * a realistic SERVER_INFO.
     */
    private static final int SERVER_INFO_BODY_MAX_BYTES = 26 + 2 + 2 + 0xFFFF + 0xFFFF;
    /**
     * Largest WebSocket frame header the server emits for its own frames:
     * 2-byte base + 8-byte extended length (no masking on server-to-client).
     * Used as a fit check when reserving space in the handshake send buffer.
     */
    private static final int WS_HEADER_MAX_BYTES = 10;
    /**
     * Injects a one-shot streaming error after the first batch.
     */
    public static volatile int DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 0;
    /**
     * Test-only: when set to {@code N > 0}, the next {@code N} SELECT cursor-open
     * attempts throw {@link TableReferenceOutOfDateException} before any bytes are
     * streamed to the client. Tests use this to exercise the bounded stale-plan
     * recompile loop deterministically without racing real DDL. Production leaves
     * the counter at 0 and pays one volatile read per SELECT cursor open.
     */
    @TestOnly
    public static volatile int DEBUG_FORCE_STALE_PLAN_RECOMPILES = 0;
    /**
     * Test-only: when set to {@code N > 0}, {@link #streamResults} throws
     * {@link PeerDisconnectedException#INSTANCE} once {@code N} batches have
     * already been committed on the current stream. That propagates through
     * the exact same teardown path the HTTP framework follows on a real peer
     * disconnect (the fd is closed, the client's socket sees RST / FIN), so
     * integration tests can exercise the client-side failover + replay path
     * without an external signal. One-shot: the first trigger resets the
     * field to {@code 0}, so a single armed value fires on exactly one
     * connection and leaves subsequent streams alone.
     * <p>
     * Process-global: tests that use this must not run in parallel against
     * the same JVM. Standard Surefire forks isolate them. A zero value (the
     * default) is a no-op on the hot path: one volatile read and a compare
     * per batch, no effect on production streams.
     */
    public static volatile int DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES = 0;
    private final CairoEngine engine;
    private final int forceRecvFragmentationChunkSize;
    private final WebSocketFrameParser frameParser = new WebSocketFrameParser();
    private final HttpFullFatServerConfiguration httpConfiguration;
    private final boolean isBrowserTlsTerminationEnabled;
    private final int maxSqlRecompileAttempts;
    private final QwpEgressMetrics metrics;
    // Times the QUERY_FLAG_STATS durations. The HTTP clock, which /exec times
    // its queries with, so http.frozen.clock freezes both.
    private final NanosecondClock nanosecondClock;
    private final int recvBufferSize;
    // Carries the QUERY_FLAG_SKIP_ROWS row count into RecordCursor.skipRows.
    // One per processor: a processor serves one worker, and the skip runs
    // synchronously inside handleQueryRequest.
    private final RecordCursor.Counter rowWindowSkipCounter = new RecordCursor.Counter();
    private final SelectCacheKey selectCacheKey = new SelectCacheKey();
    private final int sharedWorkerCount;

    public QwpEgressUpgradeProcessor(
            CairoEngine engine,
            HttpFullFatServerConfiguration httpConfiguration,
            int sharedWorkerCount
    ) {
        this.engine = engine;
        this.httpConfiguration = httpConfiguration;
        this.forceRecvFragmentationChunkSize = httpConfiguration.getHttpContextConfiguration()
                .getForceRecvFragmentationChunkSize();
        this.metrics = engine.getMetrics().qwpEgressMetrics();
        this.nanosecondClock = httpConfiguration.getHttpContextConfiguration().getNanosecondClock();
        this.isBrowserTlsTerminationEnabled = httpConfiguration.isBrowserTlsTerminationEnabled();
        this.recvBufferSize = httpConfiguration.getRecvBufferSize();
        this.maxSqlRecompileAttempts = engine.getConfiguration().getMaxSqlRecompileAttempts();
        this.sharedWorkerCount = sharedWorkerCount;
    }

    /**
     * Returns the message a {@code QUERY_ERROR} reports for {@code e}. Under
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION} ({@code isBare}) that is
     * the bare message, which the {@code error} of /exec carries too; the
     * baseline frame keeps {@code getMessage()}, whose {@code [n]} prefix is a
     * position or an errno depending on the error. Falls back to the class name
     * for an error without a message. Exposed for unit tests.
     */
    public static CharSequence errorMessage(Throwable e, boolean isBare) {
        if (isBare && e instanceof FlyweightMessageContainer container) {
            final CharSequence msg = container.getFlyweightMessage();
            if (msg != null) {
                return msg;
            }
        }
        final String msg = e.getMessage();
        return msg != null ? msg : e.getClass().getSimpleName();
    }

    /**
     * Returns the {@code position} a {@code QUERY_ERROR} reports under
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION}: the position the SQL
     * engine attached to the error, matching the {@code position} of /exec, or
     * {@link QwpEgressMsgKind#NO_ERROR_POSITION} for an error that does not come
     * from compiling or running the SQL text. Exposed for unit tests.
     */
    public static int errorPosition(Throwable e) {
        if (e instanceof SqlException
                || e instanceof ImplicitCastException
                || e instanceof CairoException
                || e instanceof CairoError) {
            return ((FlyweightMessageContainer) e).getPosition();
        }
        return QwpEgressMsgKind.NO_ERROR_POSITION;
    }

    // Exposed for unit tests in a different package that verify the error ->
    // status mapping (QwpEgressCancelTest). No production callers outside
    // this class.
    public static byte mapErrorStatus(Throwable e) {
        return mapErrorStatus(e, false);
    }

    /**
     * Maps a query failure to its {@code QUERY_ERROR} status. {@code hasQueryTimeout}
     * tells whether the query carried a per-query timeout
     * ({@link QwpEgressMsgKind#QUERY_FLAG_TIMEOUT}). Only such a client knows
     * {@link QwpConstants#STATUS_QUERY_TIMEOUT}, so a timeout of any other query
     * keeps {@link QwpConstants#STATUS_LIMIT_EXCEEDED}.
     */
    public static byte mapErrorStatus(Throwable e, boolean hasQueryTimeout) {
        // A statement that ran out of time waiting for the table writer. It extends
        // SqlException, but a time limit is not a parse error. The server's writer
        // limits raise it, never the client's timeout, so it stays a server limit
        // whether or not the query carried a timeout.
        if (e instanceof SqlTimeoutException) {
            return QwpConstants.STATUS_LIMIT_EXCEEDED;
        }
        // SqlException covers both syntax errors and semantic errors (e.g., table not found).
        // Its getMessage() already embeds the "[position] text" form.
        if (e instanceof SqlException) {
            return QwpConstants.STATUS_PARSE_ERROR;
        }
        // QwpParseException signals a client-side protocol error (truncated frame,
        // unknown bind type code, out-of-range scale/precision, etc). It originates
        // entirely from client input so it belongs in the same bucket as SqlException
        // rather than STATUS_INTERNAL_ERROR.
        if (e instanceof QwpParseException) {
            return QwpConstants.STATUS_PARSE_ERROR;
        }
        // Single-row overflow is a data-shape failure (one row exceeds the
        // configured send buffer). Surface as a limit error so the client can
        // act on it -- generic INTERNAL_ERROR would mask the diagnostic.
        if (e instanceof QwpRowExceedsBufferException) {
            return QwpConstants.STATUS_LIMIT_EXCEEDED;
        }
        if (e instanceof CairoException ce) {
            if (ce.isAuthorizationError()) {
                return QwpConstants.STATUS_SECURITY_ERROR;
            }
            // Explicit cancellation (setCancellation=true) surfaces as STATUS_CANCELLED.
            if (ce.isCancellation()) {
                return QwpConstants.STATUS_CANCELLED;
            }
            // The query ran past its own timeout, as opposed to other interruptions
            // such as a dropped connection.
            if (hasQueryTimeout
                    && ce.isInterruption()
                    && ce.getInterruptionReason() == SqlExecutionCircuitBreaker.STATE_TIMEOUT) {
                return QwpConstants.STATUS_QUERY_TIMEOUT;
            }
            // Non-cancellation interruptions (query timeout, circuit breaker) and
            // out-of-memory both map to STATUS_LIMIT_EXCEEDED -- the client can
            // distinguish them via the message text.
            if (ce.isInterruption() || ce.isOutOfMemory()) {
                return QwpConstants.STATUS_LIMIT_EXCEEDED;
            }
            return QwpConstants.STATUS_INTERNAL_ERROR;
        }
        return QwpConstants.STATUS_INTERNAL_ERROR;
    }

    /**
     * Resolves the optional client compression preference. Native clients use
     * the upgrade header; browsers use the URL parameter because the browser
     * WebSocket API cannot set custom headers. When both are present the URL
     * parameter wins: it can only have come from the client's own connect URL,
     * so a reverse proxy cannot override the browser's choice by injecting a
     * header -- the same threat {@link #negotiateMaxBatchRows} guards against
     * by taking the stricter of its two carriers.
     * <p>
     * The caller advertises {@code CAP_COMPRESSION}, and appends the codec and
     * level to SERVER_INFO, exactly when the URL parameter is present. Because
     * the URL parameter always wins, that is also exactly when its value
     * decided the wire, so a client that asked through the URL learns the
     * result, while a header-only client, which reads
     * {@code X-QWP-Content-Encoding} instead, never meets a trailer it does not
     * expect. That does not cover a request with no URL parameter: a header
     * injected into it still compresses the wire while SERVER_INFO says
     * nothing, and a browser behind such an intermediary would decode
     * compressed frames as raw. A browser client closes that gap by always
     * sending the parameter, {@code raw} included, which the server then
     * reports back as a raw codec.
     * <p>
     * <b>The URL carrier must be percent-encoded.</b> The two carriers share a
     * value grammar ({@code zstd;level=1}), but only the header is delivered
     * verbatim: the query string goes through
     * {@code HttpHeaderParser.urlDecode}, which re-keys the parameter on every
     * unescaped {@code '='}. So {@code ?qwp_accept_encoding=zstd;level=5}
     * parses as the parameter {@code zstd;level} with value {@code 5} and the
     * {@code qwp_accept_encoding} key is not present at all -- the request is
     * silently read as "no preference" and the wire stays raw. Clients must
     * send {@code ?qwp_accept_encoding=zstd%3Blevel%3D5}, which every
     * {@code URLSearchParams}/{@code encodeURIComponent}-based URL builder
     * produces already. The bare {@code ?qwp_accept_encoding=zstd} form carries
     * no {@code '='} and is unaffected either way.
     */
    public static Utf8Sequence negotiateAcceptEncoding(Utf8Sequence headerValue, Utf8Sequence urlParamValue) {
        return urlParamValue != null ? urlParamValue : headerValue;
    }

    /**
     * Resolves the optional client batch-row preference. Native clients use
     * the upgrade header; browsers use the URL parameter because the browser
     * WebSocket API cannot set custom headers. When both are present, both
     * limits apply and the lower valid value wins. This prevents a reverse
     * proxy from widening the browser client's URL-bound limit by injecting a
     * header.
     */
    public static int negotiateMaxBatchRows(Utf8Sequence headerValue, Utf8Sequence urlParamValue) {
        return Math.min(parseMaxBatchRows(headerValue), parseMaxBatchRows(urlParamValue));
    }

    /**
     * Returns the order to ask {@code factory} for page frames in, or
     * {@link #NO_PAGE_FRAMES} when the query streams through its RecordCursor:
     * a factory without page frames does, and so does one whose page frames do
     * not carry their column data, see
     * {@link RecordCursorFactory#producesMaterializedPageFrames()}, and a query
     * with a row window, which needs the RecordCursor's {@code skipRows} and
     * {@code size}. A backward scan asks for
     * {@link PartitionFrameCursorFactory#ORDER_DESC} frames, which come last
     * first; {@link QwpResultBatchBuffer#appendPageFrameBackward} then appends
     * each frame's rows, stored ascending, last to first. Exposed for unit tests.
     */
    public static int pageFrameOrder(RecordCursorFactory factory, boolean hasRowWindow) {
        if (hasRowWindow || !factory.supportsPageFrameCursor() || !factory.producesMaterializedPageFrames()) {
            return NO_PAGE_FRAMES;
        }
        return factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD
                ? PartitionFrameCursorFactory.ORDER_DESC
                : PartitionFrameCursorFactory.ORDER_ASC;
    }

    /**
     * Returns the worst-case number of bytes a {@code RESULT_END} frame takes in
     * the send buffer: the WebSocket header reservation, the QWP message header,
     * msg_kind, request_id, the final_seq and total_rows varints, and the
     * row_count varint and the statistics block the request asked for, every
     * varint at its longest. Exposed for unit tests.
     */
    public static int resultEndWorstCase(boolean isRowCountRequested, boolean isStatsRequested) {
        return QwpEgressFrameWriter.WS_HEADER_RESERVATION + QwpConstants.HEADER_SIZE + 1 + 8
                + 2 * QwpVarint.MAX_VARINT_BYTES
                + (isRowCountRequested ? QwpVarint.MAX_VARINT_BYTES : 0)
                + (isStatsRequested ? QwpEgressFrameWriter.QUERY_STATS_MAX_BYTES : 0);
    }

    /**
     * Returns the bound on the rows a row window reads from the cursor after
     * skipping to its start, which {@code RecordCursor.skipRows} takes as
     * {@code maxRowsAfterSkip}: {@code maxRows}, or no bound when the request
     * asked for the row count and the cursor does not know its size,
     * {@code cursorSize} -1. Such a count reads the rest of the cursor with
     * {@code calculateSize}, and the bound would cut it short. A cursor that
     * knows its size reports it whatever its position, and keeps the bound, so
     * a page-frame scan decodes only the window's rows. Exposed for unit tests.
     */
    public static long rowWindowReadBound(long maxRows, boolean isRowCountRequested, long cursorSize) {
        return isRowCountRequested && cursorSize < 0 ? RecordCursor.UNBOUNDED_ROW_COUNT : maxRows;
    }

    /**
     * Writes a RESULT_END body followed by the trailers the request asked for:
     * {@code row_count} under {@link QwpEgressMsgKind#QUERY_FLAG_COUNT_ROWS},
     * then the statistics block under {@link QwpEgressMsgKind#QUERY_FLAG_STATS}.
     * The frame, its WebSocket header reservation included, takes at most
     * {@link #resultEndWorstCase} bytes. Exposed for unit tests.
     *
     * @return address just past the body
     */
    public static long writeResultEndBody(
            long bodyStart,
            QwpEgressProcessorState state,
            long requestId,
            long finalSeq,
            long totalRows
    ) {
        long p = QwpEgressFrameWriter.writeResultEnd(bodyStart, requestId, finalSeq, totalRows);
        if (state.isRowCountRequested()) {
            // streamResults counts the rows before it ends the stream.
            assert state.getQueryRowCount() > -1 : "RESULT_END before the row count";
            p = QwpVarint.encode(p, state.getQueryRowCount());
        }
        return writeQueryStatsIfRequested(p, state);
    }

    /**
     * Writes a self-contained {@code SERVER_INFO} WebSocket frame into the given
     * buffer region and returns the total number of bytes written (WS header +
     * QWP message). The frame has the shape {@code [WS header][QWP header][body]};
     * the body layout is defined on {@link QwpEgressMsgKind#SERVER_INFO}.
     * <p>
     * Unlike {@link #sendFrame}, this helper builds the frame in place without
     * the {@code WS_HEADER_RESERVATION} trick: the QWP payload is written at
     * offset {@code +2} (the common-case WS header size for payloads below 126
     * bytes), and on the rare path where a larger header is required the
     * payload is memmoved to make room. SERVER_INFO with default cluster + node
     * ids sits comfortably below 126 bytes, so the memmove is cold.
     *
     * @return total bytes written, or -1 if {@code bufSize} is too small
     */
    public static int writeServerInfoFrame(
            long bufAddr,
            int bufSize,
            byte qwpVersion,
            QwpServerInfoProvider provider,
            long serverWallNs,
            boolean advertiseCompression,
            byte compressionCodec,
            byte compressionLevel
    ) {
        // 26 bytes covers the fixed body; CAP_ZONE adds another 2 bytes for the
        // zone_id length prefix, and browser compression adds its 2-byte trailer.
        // Size for the worst case unconditionally (a few bytes are negligible
        // against the egress send buffer).
        int compressionTrailerSize = advertiseCompression ? 2 : 0;
        int minSize = 2 + QwpConstants.HEADER_SIZE + 28 + compressionTrailerSize;
        if (bufSize < minSize) {
            return -1;
        }
        // Optimistic 2-byte WS header; fix up after measuring the QWP payload.
        long qwpStart = bufAddr + 2;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, qwpVersion, (byte) 0, 0, 0);
        int bodyCap = bufSize - 2 - QwpConstants.HEADER_SIZE - compressionTrailerSize;
        // This processor implements the per-query timeout and the query
        // details, so it advertises CAP_QUERY_TIMEOUT and CAP_QUERY_DETAILS
        // itself, for every provider; CAP_COMPRESSION follows this connection's
        // negotiation.
        int capabilities = (provider.getCapabilities() & ~QwpEgressMsgKind.CAP_COMPRESSION)
                | QwpEgressMsgKind.CAP_QUERY_TIMEOUT
                | QwpEgressMsgKind.CAP_QUERY_DETAILS
                | (advertiseCompression ? QwpEgressMsgKind.CAP_COMPRESSION : 0);
        long bodyEnd = QwpEgressFrameWriter.writeServerInfo(
                bodyStart,
                bodyCap,
                provider.role(),
                provider.getEpoch(),
                capabilities,
                serverWallNs,
                provider.getClusterId(),
                provider.getNodeId(),
                provider.getZoneId()
        );
        if (bodyEnd < 0) {
            return -1;
        }
        if (advertiseCompression) {
            Unsafe.putByte(bodyEnd++, compressionCodec);
            Unsafe.putByte(bodyEnd++, compressionLevel);
        }
        int qwpSize = (int) (bodyEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);

        int wsHeaderSize = WebSocketFrameWriter.headerSize(qwpSize, false);
        if (wsHeaderSize != 2) {
            // Rare branch: SERVER_INFO body grew past the 2-byte-header threshold.
            // Shift the QWP bytes to make room for the longer WS header.
            if (bufSize < wsHeaderSize + qwpSize) {
                return -1;
            }
            Unsafe.copyMemory(qwpStart, bufAddr + wsHeaderSize, qwpSize);
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(bufAddr, qwpSize);
        return wsHeaderSize + qwpSize;
    }

    @Override
    public void close() {
    }

    @Override
    public boolean isBrowserCredentialAccepted(HttpConnectionContext context) {
        final HttpRequestHeader requestHeader = context.getRequestHeader();
        return httpConfiguration.getQwpBrowserAllowedOrigins().isAllowed(requestHeader.getHeader(HttpConstants.HEADER_ORIGIN))
                && selectBrowserWebSocketProtocol(requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_SEC_WEBSOCKET_PROTOCOL)) != null;
    }

    @Override
    public boolean isCrossOriginBrowserUpgrade(HttpConnectionContext context) {
        return QwpIngressHttpProcessor.isCrossOrigin(context.getRequestHeader(), isSecureConnection(context));
    }

    @Override
    public boolean isCrossSiteRequestAccepted() {
        // validateHandshake() admits browser origins by the QWP policy, which
        // includes the origins listed in qwp.browser.allowed.origins
        return true;
    }

    @Override
    public void onConnectionClosed(HttpConnectionContext context) {
        LOG.info().$("Egress WebSocket connection closed [fd=").$(context.getFd()).I$();
        QwpEgressProcessorState state = LV.get(context);
        if (state == null) {
            return;
        }
        if (state.deferredQuerySize > 0) {
            context.cancelDeferredQuery();
        }
        // Decrement only when a state existed -- pairs with the increment in
        // finalizeHandshake so half-open connections (failed upgrade) don't
        // drift the gauge negative.
        if (state.isWsHandshakeSent()) {
            metrics.connectionCountGauge().dec();
        }
        // Leave the state instance in the LocalValueMap slot. onDisconnected
        // releases the per-connection resources (cursor / factory / dict /
        // zstd CCtx) via clear(); the connection-scoped native
        // scaffolding (pageFrameMemoryPool, pageFrameAddressCache,
        // zstdCompressScratch) is sized to the HttpConnectionContext and gets
        // reused by the next connection that lands on this context. The
        // LocalValueMap invokes close() at HTTP context teardown.
        state.onDisconnected();
    }

    @Override
    public void onHeadersReady(HttpConnectionContext context) throws PeerDisconnectedException {
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        String validationError = QwpIngressHttpProcessor.validateHandshake(
                context.getRequestHeader(),
                isSecureConnection(context),
                httpConfiguration.getQwpBrowserAllowedOrigins()
        );
        if (validationError != null) {
            LOG.error().$("Egress WebSocket handshake validation failed [fd=").$(context.getFd())
                    .$(", error=").$(validationError).I$();
            final boolean versionError = QwpIngressHttpProcessor.isVersionValidationError(validationError);
            final int written = versionError
                    ? QwpIngressUpgradeProcessor.writeUpgradeRequiredResponse(bufferAddr, bufferSize)
                    : QwpIngressUpgradeProcessor.writeBadRequestResponse(bufferAddr, bufferSize, validationError);
            if (written <= 0) {
                throw HttpException.instance("egress handshake error response does not fit send buffer");
            }
            // Defer rawSocket.send to onRequestComplete (mirrors the ingress
            // reject path). onHeadersReady is forbidden from throwing
            // PeerIsSlowToReadException, so a small send-fragmentation cap
            // splitting the reject body across two sends would otherwise
            // turn into a fatal HttpException -- killing the connection
            // before the residual fragment reached the client and stranding
            // the diagnostic mid-frame.
            stageReject(context, written);
            return;
        }

        HttpRequestHeader requestHeader = context.getRequestHeader();
        Utf8Sequence wsKey = QwpIngressHttpProcessor.getWebSocketKey(requestHeader);

        int negotiatedVersion = negotiateQwpVersion(requestHeader, context.getFd());
        // Pick the compression codec now so the response size reflects the
        // optional X-QWP-Content-Encoding header. The negotiator returns
        // RESULT_NONE when the header is absent or no supported codec is
        // listed, which leaves the wire raw and omits the response header.
        Utf8Sequence acceptEncodingHeader = requestHeader.getHeader(
                QwpIngressHttpProcessor.HEADER_X_QWP_ACCEPT_ENCODING);
        Utf8Sequence acceptEncodingUrlParam = requestHeader.getUrlParam(
                QwpIngressHttpProcessor.URL_PARAM_QWP_ACCEPT_ENCODING);
        // A client that asked through the URL cannot read the Content-Encoding
        // response header and needs the codec in the SERVER_INFO frame. The URL
        // value always wins, so its presence also means it decided the wire;
        // negotiateAcceptEncoding documents the case this leaves uncovered.
        boolean browserCompressionNegotiation = acceptEncodingUrlParam != null;
        Utf8Sequence acceptEncoding = negotiateAcceptEncoding(acceptEncodingHeader, acceptEncodingUrlParam);
        long negotiatedCompression = QwpEgressCompressionNegotiator.negotiate(acceptEncoding);
        byte negotiatedCodec = QwpEgressCompressionNegotiator.codec(negotiatedCompression);
        byte negotiatedLevel = QwpEgressCompressionNegotiator.level(negotiatedCompression);
        // Apply the operator's force-level override (if any). Read from the
        // live configuration on every handshake -- a hot config reload picks
        // up the new value on the next new connection. Already-established
        // connections keep their negotiated level since the ZSTD context is
        // built once and mutating its level mid-stream is not safe.
        byte effectiveLevel = QwpEgressCompressionNegotiator.resolveEffectiveZstdLevel(
                negotiatedCodec, negotiatedLevel,
                engine.getConfiguration().getQwpEgressForcedZstdLevel());
        byte[] contentEncodingHeaderBytes = QwpEgressCompressionNegotiator.responseHeaderValue(
                negotiatedCodec, effectiveLevel);

        byte[] acceptKey = QwpIngressHttpProcessor.computeAcceptKey(wsKey);
        byte[] sessionCookieValueBytes = QwpIngressHttpProcessor.getSessionCookieValueBytes(context);
        boolean isQwpV1WebSocketProtocolSelected = selectBrowserWebSocketProtocol(
                requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_SEC_WEBSOCKET_PROTOCOL)) != null;
        int requiredHandshakeSize = QwpIngressHttpProcessor.responseSize(
                acceptKey, negotiatedVersion, contentEncodingHeaderBytes, false, null, null,
                sessionCookieValueBytes, false, isQwpV1WebSocketProtocolSelected);
        // The server appends a SERVER_INFO WebSocket frame right after the 101
        // response bytes, in the same send buffer. Reserve an upper-bound for the
        // frame so a tiny send buffer that would fit the 101 response alone but
        // not the follow-up frame is rejected here rather than silently
        // truncating SERVER_INFO on the wire. The upper bound matches the fixed
        // part of the frame plus the 16-bit-capped cluster + node id strings.
        int serverInfoUpperBound = WS_HEADER_MAX_BYTES + QwpConstants.HEADER_SIZE + SERVER_INFO_BODY_MAX_BYTES;
        if (requiredHandshakeSize + serverInfoUpperBound > bufferSize) {
            throw HttpException.instance("egress 101 handshake response does not fit send buffer [required=")
                    .put(requiredHandshakeSize + serverInfoUpperBound).put(", available=").put(bufferSize).put(']');
        }

        QwpEgressProcessorState state = LV.get(context);
        if (state == null) {
            state = new QwpEgressProcessorState(engine.getConfiguration(), nanosecondClock);
            state.setSelectCache(context.getSelectCache());
            LV.set(context, state);
        } else {
            state.clear();
        }
        state.of(context.getFd(), context.getSecurityContext());
        state.setNegotiatedVersion((byte) negotiatedVersion);
        state.setCompression(negotiatedCodec, effectiveLevel);
        // Optional client preference for per-batch row cap. Browsers cannot
        // set the header, so they carry the same preference in the URL. Read
        // both carriers because a proxy may add the header; the stricter valid
        // value wins. Absent or malformed values fall back to the hard cap.
        Utf8Sequence maxBatchRowsHeader = requestHeader.getHeader(
                QwpIngressHttpProcessor.HEADER_X_QWP_MAX_BATCH_ROWS);
        Utf8Sequence maxBatchRowsUrlParam = requestHeader.getUrlParam(
                QwpIngressHttpProcessor.URL_PARAM_QWP_MAX_BATCH_ROWS);
        int effectiveMaxBatchRows = negotiateMaxBatchRows(maxBatchRowsHeader, maxBatchRowsUrlParam);
        state.setMaxBatchRows(effectiveMaxBatchRows);

        int bytesWritten = QwpIngressHttpProcessor.writeResponse(
                bufferAddr, acceptKey, negotiatedVersion, contentEncodingHeaderBytes, false, null, null,
                sessionCookieValueBytes, false, isQwpV1WebSocketProtocolSelected);
        // Append an unsolicited SERVER_INFO WebSocket frame to the same send
        // buffer. The client reads it as the first frame after the upgrade
        // handshake completes, which lets it route reads to primary vs replica
        // without a round trip.
        // server_wall_ns on the SERVER_INFO frame is spec'd as nanoseconds since
        // the epoch. We source it from the configured MicrosecondClock
        // (wall-clock us) and upshift, which gives honest us precision in a
        // ns-typed field rather than the 1 ms quantum a currentTimeMillis
        // upshift would leave on the wire.
        long serverWallNs = engine.getConfiguration().getMicrosecondClock().getTicks() * 1000L;
        int frameBytes = writeServerInfoFrame(
                bufferAddr + bytesWritten,
                bufferSize - bytesWritten,
                (byte) negotiatedVersion,
                engine.getQwpServerInfoProvider(),
                serverWallNs,
                browserCompressionNegotiation,
                negotiatedCodec,
                effectiveLevel
        );
        if (frameBytes < 0) {
            throw HttpException.instance("egress SERVER_INFO frame does not fit send buffer");
        }
        bytesWritten += frameBytes;
        // The HttpRequestProcessor contract forbids PeerIsSlowToReadException
        // from onHeadersReady, so we defer the raw-socket send to
        // onRequestComplete where PISR propagates cleanly into the framework's
        // park-on-write path. State carries the byte count across the two
        // calls (the framework invokes them back-to-back in handleClientRecv).
        state.setPendingHandshakeBytes(bytesWritten);
        state.setHandshakeFlushPending(true);
    }

    @Override
    public void onRequestComplete(HttpConnectionContext context)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        RejectFlushTracker rejectTracker = REJECT_FLUSH.get(context);
        if (rejectTracker != null && rejectTracker.pendingBytes > 0) {
            // Flush the deferred 400 / 426 reject body. PISR propagates into
            // the framework's park-on-write path; resumeSend picks the
            // residual flush back up and disconnects after the last byte.
            // pendingBytes stays non-zero until the send returns normally so
            // resumeSend can recognise that it is still in the reject path.
            HttpRawSocket rawSocketReject = context.getRawResponseSocket();
            rawSocketReject.send(rejectTracker.pendingBytes);
            rejectTracker.pendingBytes = 0;
            // Send completed in a single call. Throw HttpException so the
            // framework tears the connection down after the reject body has
            // fully landed on the wire.
            throw HttpException.instance("Egress WebSocket upgrade rejected");
        }
        QwpEgressProcessorState state = LV.get(context);
        if (state == null || !state.isHandshakeFlushPending()) {
            // Either we're already past the handshake (protocol-switched
            // connection's onRequestComplete after a recv cycle) or a previous
            // handshake failure already disconnected us.
            if (state != null && state.isWsHandshakeSent()) {
                LOG.debug().$("Egress WebSocket ready for frames [fd=").$(context.getFd()).I$();
            }
            return;
        }
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        // rawSocket.send may park us (partial write against a small send
        // fragmentation cap, or kernel send buffer full). PISR propagates to
        // handleClientRecv which parks the connection for write and schedules
        // resumeSend -- resumeSend finalises the protocol switch after the
        // rest of the handshake bytes flush.
        rawSocket.send(state.getPendingHandshakeBytes());
        finalizeHandshake(context, state);
    }

    @Override
    public boolean processServiceAccountCookie(HttpConnectionContext context, SecurityContext securityContext) {
        return context.getCookieHandler().processServiceAccountCookie(context, securityContext);
    }

    @Override
    public boolean readsControlDuringWrite(HttpConnectionContext context) {
        QwpEgressProcessorState state = LV.get(context);
        return state != null && state.isStreamingActive() && state.controlScanOffset >= 0
                && state.getRecvBufferLen() < context.getRecvBufferSize();
    }

    @Override
    public void resumeRecv(HttpConnectionContext context)
            throws PeerIsSlowToWriteException, ServerDisconnectException, PeerIsSlowToReadException {
        QwpEgressProcessorState state = LV.get(context);
        if (state == null) {
            LOG.error().$("Egress resumeRecv but no state available [fd=").$(context.getFd()).I$();
            throw ServerDisconnectException.INSTANCE;
        }

        try {
            // Complete frames never wait in the buffer for a read: every path that leaves them resumes on a send. A
            // full buffer is the start of a frame that cannot fit.
            if (state.getRecvBufferLen() >= context.getRecvBufferSize()) {
                LOG.error().$("Egress WebSocket frame too large for recv buffer [fd=").$(context.getFd())
                        .$(", bufferSize=").$(context.getRecvBufferSize()).I$();
                sendFatalClose(context, "frame payload exceeds receive buffer capacity");
                return; // unreachable -- sendFatalClose always throws.
            }
            int read = readWebSocketFrames(context, state);
            resumeDeferredQuery(context, state);
            resumeStreaming(context, state);
            if (read == 0 || read == forceRecvFragmentationChunkSize) {
                throw PeerIsSlowToWriteException.INSTANCE;
            }
        } catch (ServerDisconnectException | PeerIsSlowToWriteException | PeerIsSlowToReadException e) {
            throw e;
        } catch (Throwable e) {
            LOG.error().$("Egress WebSocket error [fd=").$(context.getFd()).$(", error=").$(e).I$();
            throw ServerDisconnectException.INSTANCE;
        }
    }

    /**
     * Continues a send that was parked on {@code PeerIsSlowToReadException}.
     * <p>
     * Always flushes any deferred bytes first -- even when {@code isStreamingActive()}
     * is false. The PARKED bytes may belong to a {@code QUERY_ERROR} frame, or the
     * {@code RESULT_END} frame from a completed query (streamResults releases the
     * cursor BEFORE sending RESULT_END, so by the time we re-enter here streaming
     * is already inactive). If we skipped the flush in that case, the client would
     * see a stalled socket and never receive the final payload.
     * <p>
     * After the flush succeeds, two follow-on states are possible:
     * <ul>
     *   <li>streaming inactive -- nothing to do, return (error/end already flushed).</li>
     *   <li>streaming active and still producing -- re-enter the loop.</li>
     * </ul>
     */
    @Override
    public void resumeSend(HttpConnectionContext context)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        RejectFlushTracker rejectTracker = REJECT_FLUSH.get(context);
        if (rejectTracker != null && rejectTracker.pendingBytes > 0) {
            // Residual bytes of a 4xx upgrade reject were parked mid-write.
            // Flush the rest (PISR re-parks until the kernel takes the last
            // byte) and then close the connection -- there is no protocol to
            // switch to on a reject.
            context.resumeResponseSend();
            rejectTracker.pendingBytes = 0;
            throw ServerDisconnectException.INSTANCE;
        }

        QwpEgressProcessorState state = LV.get(context);

        if (state != null && state.isStreamingActive() && context.isReadingDuringWrite()) {
            readControlWhileWriting(context, state);
        }

        // 1. Flush any deferred bytes from the previous send, regardless of
        //    streaming state. Throws PeerIsSlowToReadException if still blocked
        //    -- we'll be parked again and re-entered via another resumeSend.
        LOG.debug().$("Egress resumeSend flushing deferred bytes [fd=").$(context.getFd())
                .$(", streaming=").$(state != null && state.isStreamingActive())
                .I$();
        context.resumeResponseSend();

        // 2. If a CLOSE frame (echo or fatal diagnostic) was parked mid-write
        //    by handleClose / sendFatalClose, the flush above finishes it.
        //    Tear the connection down now -- the bytes are on the wire, and
        //    there is nothing else this connection should do.
        if (state != null && state.isPendingDisconnectAfterFlush()) {
            state.setPendingDisconnectAfterFlush(false);
            gracefulCloseAndDisconnect(context);
            return; // unreachable -- gracefulCloseAndDisconnect always throws.
        }

        // 3. If the handshake response was parked mid-write, the flush above
        //    just completed it. Finalise the protocol switch now so subsequent
        //    recvs parse WebSocket frames rather than HTTP.
        if (state != null && state.isHandshakeFlushPending()) {
            finalizeHandshake(context, state);
            return;
        }

        if (state != null && state.deferredQuerySize > 0) {
            // Admission can race a socket event. Handle any available input before starting SQL.
            readWebSocketFrames(context, state);
            resumeDeferredQuery(context, state);
        } else if (state != null && state.getRecvBufferLen() > 0) {
            // Now every response can use the send buffer again, in arrival order, including
            // PONG, the error for a second query, and the terminal response for a cancelled query.
            state.controlScanOffset = 0;
            processWebSocketFrames(context, state, context.getRecvBuffer(), state.getRecvBufferLen());
        }
        if (state != null) {
            resumeStreaming(context, state);
        }
    }

    /**
     * Waits for the writer operation of a non-SELECT statement. INSERT, INSERT AS
     * SELECT, CREATE TABLE AS SELECT, DROP, and an UPDATE or ALTER that finds the
     * writer free all complete inside {@code execute()}. Such a statement has taken
     * effect, so this method returns at once, even past a per-query timeout, as
     * {@code /exec} does. A statement queued behind a busy writer waits through
     * {@link OperationFuture#await()}, bounded by the server-side writer limits
     * ({@code cairo.writer.alter.busy.wait.timeout} and
     * {@code cairo.writer.alter.max.wait.timeout}) whatever the client's timeout:
     * that wait spins the worker without checking the circuit breaker, so a client
     * must not be able to lengthen it.
     */
    private static void awaitOperation(OperationFuture fut) throws SqlException {
        if (fut.getStatus() == OperationFuture.QUERY_COMPLETE) {
            // The statement has taken effect. Report it as done even past its
            // timeout, or a client that retries it would apply it twice.
            return;
        }
        fut.await();
    }

    /**
     * Returns {@code true} when a compiled query should stream result rows back
     * to the client. {@code SELECT} and {@code EXPLAIN} always do; {@code
     * PSEUDO_SELECT} only when the compiler produced a cursor (it returns null
     * for synchronous variants like certain {@code COPY} forms).
     */
    private static boolean isStreamingType(short type, CompiledQuery cq) {
        if (type == CompiledQuery.SELECT || type == CompiledQuery.EXPLAIN) {
            return true;
        }
        return type == CompiledQuery.PSEUDO_SELECT && cq.getRecordCursorFactory() != null;
    }

    private static int parseClientMaxVersion(HttpRequestHeader requestHeader) {
        Utf8Sequence maxVersionHeader = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_MAX_VERSION);
        if (maxVersionHeader == null) {
            return QwpConstants.VERSION;
        }
        int parsed = Numbers.parseNonNegativeIntQuiet(maxVersionHeader);
        return parsed >= QwpConstants.VERSION ? parsed : QwpConstants.VERSION;
    }

    private static int parseMaxBatchRows(Utf8Sequence value) {
        if (value != null) {
            int clientRequested = Numbers.parseNonNegativeIntQuiet(value);
            if (clientRequested > 0) {
                return Math.min(clientRequested, MAX_ROWS_PER_BATCH);
            }
        }
        return MAX_ROWS_PER_BATCH;
    }

    /**
     * Returns the subprotocol the 101 response names for a browser offer:
     * questdb.qwp.v1 when offered, otherwise null. Egress does not negotiate
     * durable ACK, so an offer of only questdb.qwp.durable-ack.v1 selects
     * nothing. The credential gate accepts exactly the offers this selects.
     */
    private static Utf8Sequence selectBrowserWebSocketProtocol(Utf8Sequence offeredProtocols) {
        return QwpIngressHttpProcessor.containsWebSocketProtocol(offeredProtocols, QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_V1)
                ? QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_V1
                : null;
    }

    /**
     * Patches the WebSocket frame header into the reserved 10-byte prefix and
     * memmoves the QWP payload left if the actual header is shorter. Flushes
     * via {@link HttpRawSocket#send(int)}.
     */
    private static void sendFrame(HttpRawSocket rawSocket, long bufAddr, long qwpStart, int qwpSize)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        int wsHeaderSize = WebSocketFrameWriter.headerSize(qwpSize, false);
        long frameStart = qwpStart - wsHeaderSize;
        if (frameStart != bufAddr) {
            // memmove QWP bytes so the frame abuts offset 0
            Unsafe.copyMemory(qwpStart, bufAddr + wsHeaderSize, qwpSize);
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(bufAddr, qwpSize);
        rawSocket.send(wsHeaderSize + qwpSize);
    }

    private static void stageReject(HttpConnectionContext context, int bytesWritten) {
        RejectFlushTracker tracker = REJECT_FLUSH.get(context);
        if (tracker == null) {
            tracker = new RejectFlushTracker();
            REJECT_FLUSH.set(context, tracker);
        }
        tracker.pendingBytes = bytesWritten;
    }

    /**
     * Writes the statistics block when the current request set
     * {@link QwpEgressMsgKind#QUERY_FLAG_STATS}, at most
     * {@link QwpEgressFrameWriter#QUERY_STATS_MAX_BYTES}. {@code execute_ns} ends
     * now, as the terminator frame is composed. The clamps keep each varint
     * unsigned should a clock run backwards.
     *
     * @return address just past what was written
     */
    private static long writeQueryStatsIfRequested(long p, QwpEgressProcessorState state) {
        if (!state.isStatsRequested()) {
            return p;
        }
        return QwpEgressFrameWriter.writeQueryStats(
                p,
                Math.max(0, state.getQueryCompileNanos()),
                Math.max(0, state.getQueryElapsedNanos()),
                Math.max(0, state.getQueryCountNanos()),
                Math.max(0, state.getQueryClientWaitNanos()),
                state.isQueryJitCompiled()
        );
    }

    /**
     * Step 1 of the cache-reset emission. Checks whether any connection-scoped
     * cache has exceeded its soft cap; if so, applies the matching server-side
     * reset NOW so that the new query's cursor and first batch allocate
     * against a fresh cache, and stashes the bitmask on state for
     * {@link #emitPendingCacheReset} to emit on the wire once
     * {@code streamingActive=true}.
     * <p>
     * Splitting "apply locally" from "emit on the wire" keeps the wire-send
     * inside a streaming-active region so a PISR park is recoverable via
     * {@code resumeSend} -> {@code streamResults}. Emitting from
     * {@code handleQueryRequest} -- the earlier shape -- abandoned the query
     * on PISR because {@code resumeSend} saw {@code streamingActive=false},
     * drained the CACHE_RESET bytes, and returned; the QUERY_REQUEST was
     * never processed and the client hung waiting for a response.
     * <p>
     * Called at query-completion boundaries (after {@code RESULT_END},
     * {@code EXEC_DONE}, or {@code QUERY_ERROR}) -- never mid-stream, because
     * resetting the dict mid-stream would invalidate ids referenced by
     * in-flight RESULT_BATCH frames.
     */
    private boolean applyCacheResetForUpcomingQuery(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            boolean forceDictReset
    ) {
        byte resetMask = state.computeCacheResetMask(forceDictReset);
        if (resetMask == 0) {
            return false;
        }
        state.applyCacheReset(resetMask);
        // OR-merge rather than overwrite: an earlier query may have staged
        // bits whose CACHE_RESET frame never went out (a non-SELECT routed
        // through executeNonSelect, or a SELECT that threw before
        // emitPendingCacheReset ran). Overwriting
        // would drop those bits while the server-side caches they cleared
        // stay cleared -- the client would keep its stale entries and the
        // next batch's deltaStart would land out of sync with connDictSize.
        state.mergePendingCacheResetMask(resetMask);
        if ((resetMask & QwpEgressMsgKind.RESET_MASK_DICT) != 0) {
            metrics.markCacheResetDict();
        }
        LOG.debug().$("Egress cache reset staged [fd=").$(context.getFd())
                .$(", mask=0x").$(Integer.toHexString(resetMask & 0xFF))
                .I$();
        return true;
    }

    private void dispatchEgressMessage(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long payload,
            int length
    ) throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        if (length < 1) {
            LOG.error().$("Egress empty binary frame [fd=").$(context.getFd()).I$();
            throw ServerDisconnectException.INSTANCE;
        }
        byte msgKind = state.getDecoder().peekMsgKind(payload);
        switch (msgKind) {
            case QwpEgressMsgKind.QUERY_REQUEST -> handleQueryRequest(context, state, payload, length);
            case QwpEgressMsgKind.CANCEL -> handleCancel(context, state, payload, length);
            case QwpEgressMsgKind.CREDIT -> handleCredit(context, state, payload, length);
            default -> {
                LOG.error().$("Egress unknown msg_kind [fd=").$(context.getFd())
                        .$(", kind=0x").$(Integer.toHexString(msgKind & 0xFF)).I$();
                throw ServerDisconnectException.INSTANCE;
            }
        }
    }

    // Egress message dispatch and query execution

    /**
     * Step 2 of the cache-reset emission. Writes the CACHE_RESET frame using
     * the bitmask staged by {@link #applyCacheResetForUpcomingQuery} and
     * sends it. Clears the staged mask BEFORE the send so that a PISR park
     * (residual bytes drained by {@code resumeResponseSend}) does not cause a
     * re-entry through {@code streamResults} to double-emit the frame.
     * <p>
     * Called at the top of {@link #streamResults}, before the first batch.
     * The CACHE_RESET frame ordering invariant (must arrive before any
     * RESULT_BATCH for the new query) is satisfied: this site runs after
     * {@code beginStreaming} but strictly before {@code beginBatch} on the
     * first iteration.
     */
    private void emitPendingCacheReset(HttpConnectionContext context, QwpEgressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        byte resetMask = state.getPendingCacheResetMask();
        if (resetMask == 0) {
            return;
        }
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        long qwpStart = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, state.getNegotiatedVersion(), (byte) 0, 0, 0 /* payload len patched */);
        long bodyEnd = QwpEgressFrameWriter.writeCacheReset(bodyStart, resetMask);
        int qwpSize = (int) (bodyEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);
        // Clear the staged mask BEFORE the send. On PISR the residual bytes
        // live in the framework send buffer (resumeResponseSend drains them);
        // resumeSend then re-enters streamResults, and a non-zero mask there
        // would re-write the same CACHE_RESET on top of the already-buffered
        // bytes and double-emit it on the wire.
        state.setPendingCacheResetMask((byte) 0);
        sendFrame(rawSocket, bufAddr, qwpStart, qwpSize);
    }

    /**
     * Runs a non-SELECT {@link CompiledQuery} synchronously and replies with an
     * {@code EXEC_DONE}. The HTTP worker blocks until the operation future
     * completes -- same shape that {@code JsonQueryProcessor} uses, minus its
     * async-retry dance (egress doesn't have an HTTP-level retry hook so a
     * bounded await is pointless). The server-side writer limits bound the wait
     * (see {@link #awaitOperation}). Throws so the caller's catch maps it to a
     * {@code QUERY_ERROR}.
     */
    private void executeNonSelect(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            SqlExecutionContextImpl sqlCtx,
            CompiledQuery cq,
            long requestId
    ) throws Exception {
        final short type = cq.getType();
        // rows_affected is an unsigned varint on the wire: a statement without a
        // row count (DDL, parse-time-executed) reports 0, never a negative sentinel.
        long rowsAffected = 0;
        switch (type) {
            case CompiledQuery.INSERT:
            case CompiledQuery.INSERT_AS_SELECT: {
                try (InsertOperation op = cq.popInsertOperation()) {
                    try (OperationFuture fut = op.execute(sqlCtx)) {
                        awaitOperation(fut);
                        rowsAffected = fut.getAffectedRowsCount();
                    }
                }
                break;
            }
            case CompiledQuery.UPDATE: {
                try (OperationFuture fut = cq.execute(sqlCtx, state.getEventSubSequence(), true)) {
                    awaitOperation(fut);
                    rowsAffected = fut.getAffectedRowsCount();
                }
                break;
            }
            case CompiledQuery.ALTER: {
                try (OperationFuture fut = cq.execute(state.getEventSubSequence())) {
                    awaitOperation(fut);
                }
                break;
            }
            case CompiledQuery.DROP:
            case CompiledQuery.CREATE_TABLE:
            case CompiledQuery.CREATE_TABLE_AS_SELECT:
            case CompiledQuery.CREATE_MAT_VIEW:
            case CompiledQuery.CREATE_LIVE_VIEW:
            case CompiledQuery.CREATE_VIEW: {
                try (
                        Operation op = cq.getOperation();
                        OperationFuture fut = op.execute(sqlCtx, state.getEventSubSequence())
                ) {
                    awaitOperation(fut);
                }
                break;
            }
            case CompiledQuery.COPY_REMOTE: {
                // Ingress `/write/v4` is the supported channel for bulk load.
                // The error points at the start of the statement, as on /exec.
                cq.closeAllButSelect();
                sendQueryError(context, state, requestId, QwpConstants.STATUS_PARSE_ERROR,
                        "COPY ... FROM is not supported on egress", 0);
                return;
            }
            case CompiledQuery.SET:
                // SET and RESET take effect at compile time. Save the selection before the reply can park.
                state.setSessionResourceGroup(sqlCtx.getSessionResourceGroup());
                break;
            default: {
                // Parse-time-executed statements (TRUNCATE, RENAME TABLE,
                // VACUUM, CHECKPOINT, BEGIN / COMMIT / ROLLBACK, DEALLOCATE,
                // TABLE_RESUME / SUSPEND / SET_TYPE, CREATE/ALTER USER, etc.)
                // need no further execute -- the compiler already did the work.
                // They carry no row count.
                break;
            }
        }
        sendExecDone(context, state, requestId, type, rowsAffected);
    }

    private void finalizeHandshake(HttpConnectionContext context, QwpEgressProcessorState state) {
        state.setWsHandshakeSent(true);
        state.setHandshakeFlushPending(false);
        state.setPendingHandshakeBytes(0);
        // Count connections only after the upgrade actually succeeded; a failed
        // handshake is an HTTP-level 400/403/etc. and never reaches this path.
        metrics.connectionCountGauge().inc();
        LOG.info().$("Egress WebSocket handshake sent [fd=").$(context.getFd())
                .$(", qwpVersion=").$(state.getNegotiatedVersion() & 0xFF).I$();
        context.switchProtocol();
    }

    /**
     * Half-closes the write side of the socket so the kernel emits FIN instead
     * of an abortive RST, then raises ServerDisconnect so the framework tears
     * the connection down. shutdown(WR) is best-effort.
     */
    private void gracefulCloseAndDisconnect(HttpConnectionContext context)
            throws ServerDisconnectException {
        try {
            Socket socket = context.getSocket();
            if (socket != null) {
                socket.shutdown(Net.SHUT_WR);
                context.drainRecvBuffer();
            }
        } catch (Throwable ignored) {
        }
        throw ServerDisconnectException.INSTANCE;
    }

    private static boolean hasBatchRows(ResultBatch resultBatch) throws PeerIsSlowToReadException {
        return switch (resultBatch.poll()) {
            case READY -> true;
            case END -> false;
            case PENDING -> throw PeerIsSlowToReadException.INSTANCE;
            case FAILED -> throw resultBatch.getFailure();
        };
    }

    private void cancelStream(QwpEgressProcessorState state) {
        state.getBatchBuffer().rollbackCurrentBatch();
        state.endStreaming();
        metrics.markQueryCancelled();
    }

    private void handleCancel(HttpConnectionContext context, QwpEgressProcessorState state, long payload, int length)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        try {
            long requestId = state.getDecoder().decodeCancel(payload, length);
            if (state.cancelReplyPending && state.cancelledRequestId == requestId) {
                state.cancelReplyPending = false;
            } else if (state.deferredQuerySize > 0 && Unsafe.getLong(state.deferredQueryAddress + 1) == requestId) {
                state.deferredQuerySize = 0;
                metrics.markQueryCancelled();
            } else if (state.isStreamingActive() && state.getStreamingRequestId() == requestId) {
                cancelStream(state);
            } else {
                return;
            }
            context.cancelDeferredQuery();
            sendQueryError(context, state, requestId, QwpConstants.STATUS_CANCELLED, "cancelled by client",
                    QwpEgressMsgKind.NO_ERROR_POSITION);
        } catch (QwpParseException e) {
            LOG.error().$("Egress CANCEL malformed [fd=").$(context.getFd())
                    .$(", error=").$safe(e.getFlyweightMessage()).I$();
        }
    }

    private void handleClose(HttpConnectionContext context, QwpEgressProcessorState state, long payload, int length)
            throws PeerIsSlowToReadException {
        context.cancelDeferredQuery();
        state.deferredQuerySize = 0;
        int closeCode = -1;
        if (length >= 2) {
            int high = Unsafe.getByte(payload) & 0xFF;
            int low = Unsafe.getByte(payload + 1) & 0xFF;
            closeCode = (high << 8) | low;
        }
        LOG.info().$("Egress WebSocket close [fd=").$(context.getFd()).$(", code=").$(closeCode).I$();
        try {
            HttpRawSocket rawSocket = context.getRawResponseSocket();
            int written = WebSocketFrameWriter.writeCloseFrame(
                    rawSocket.getBufferAddress(),
                    rawSocket.getBufferSize(),
                    WebSocketCloseCode.NORMAL_CLOSURE,
                    null);
            if (written > 0) {
                try {
                    rawSocket.send(written);
                } catch (PeerIsSlowToReadException e) {
                    // CLOSE frame was partially written under a small send
                    // fragmentation cap. The framework holds the residual
                    // bytes; resumeSend completes the flush and then runs
                    // gracefulCloseAndDisconnect.
                    state.setPendingDisconnectAfterFlush(true);
                    throw e;
                }
            }
        } catch (PeerDisconnectedException e) {
            // Peer is gone, nothing more to do.
        }
    }

    private void handleCredit(HttpConnectionContext context, QwpEgressProcessorState state, long payload, int length) {
        try {
            // decodeCredit validates length >= 10 before any payload read. Only
            // then is the 8-byte unsafe read at (payload + 1) guaranteed to sit
            // inside the declared frame; the earlier order let a truncated
            // CREDIT frame read past payload+length.
            long additional = state.getDecoder().decodeCredit(payload, length);
            long targetRequestId = Unsafe.getLong(payload + 1);
            if (additional <= 0) {
                LOG.error().$("Egress CREDIT rejected [fd=").$(context.getFd())
                        .$(", requestId=").$(targetRequestId)
                        .$(", additional=").$(additional).I$();
                return;
            }
            if (!state.isStreamingActive() || state.getStreamingRequestId() != targetRequestId) {
                LOG.debug().$("Egress CREDIT for unknown query [fd=").$(context.getFd())
                        .$(", targetRequestId=").$(targetRequestId).I$();
                return;
            }
            state.addStreamingCredit(additional);
            state.clearStreamingCreditSuspended();
        } catch (QwpParseException e) {
            LOG.error().$("Egress CREDIT malformed [fd=").$(context.getFd())
                    .$(", error=").$safe(e.getFlyweightMessage()).I$();
        }
    }

    private void handlePing(HttpConnectionContext context, long payload, int length)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        int frameSize = WebSocketFrameWriter.headerSize(length, false) + length;
        if (frameSize > rawSocket.getBufferSize()) {
            // PING payloads are RFC-capped at 125 bytes, so a real client
            // cannot trigger this. Log loudly and drop instead of crashing.
            LOG.error().$("Egress pong frame exceeds response buffer [fd=").$(context.getFd())
                    .$(", frameSize=").$(frameSize)
                    .$(", bufferSize=").$(rawSocket.getBufferSize()).I$();
            return;
        }
        int written = WebSocketFrameWriter.writePongFrame(rawSocket.getBufferAddress(), payload, length);
        // PeerDisconnected / PeerIsSlowToRead must propagate. Swallowing
        // PISR here leaves the partially-written pong parked in the
        // response sink with no one to drain it, since the framework only
        // re-arms the fd for write when the exception escapes -- the
        // client then waits indefinitely for the pong. PeerDisconnected
        // converts to ServerDisconnectException in resumeRecv.
        rawSocket.send(written);
        LOG.debug().$("Egress WebSocket pong sent [fd=").$(context.getFd()).I$();
    }

    private void handleQueryRequest(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long payload,
            int length
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        long requestId = 0;
        // Phase 1 supports a single in-flight query per connection. A second QUERY_REQUEST
        // arriving while the first is still streaming (e.g., the send side is parked on
        // PeerIsSlowToReadException) would overwrite streamingFactory/streamingCursor in
        // beginStreaming without freeing the previous ones. Reject early, before we touch
        // bind variables or the SQL compiler. The requestId lives at a fixed offset
        // (msg_kind + requestId), so we can peek it without invoking the full decoder.
        // The rejection is a baseline QUERY_ERROR: the request's flags are never
        // read, and the per-query details on state belong to the streaming query.
        if (state.isStreamingActive() || state.cancelReplyPending || state.deferredQuerySize > 0) {
            if (length >= 9) {
                requestId = Unsafe.getLong(payload + 1);
            }
            sendBaselineQueryError(context, state, requestId, QwpConstants.STATUS_PARSE_ERROR,
                    "Phase 1 egress supports a single in-flight query per connection");
            return;
        }

        // Starts the execution clock of QUERY_FLAG_STATS and drops the previous
        // query's details. The flags stay 0, so the baseline frames, until the
        // request decodes.
        state.beginQuery();
        QwpEgressRequestDecoder decoder = state.getDecoder();
        boolean streamingHandedOff = false;
        RecordCursorFactory factory = null;
        RecordCursor cursor = null;
        PageFrameCursor pageFrameCursor = null;
        CharSequence cacheKey = null;
        boolean isPageFrameBackward = false;
        try {
            // Seed requestId before decoding so a decode failure (e.g. a malformed
            // query_flags trailer) still reports the right id instead of 0.
            if (length >= 9) {
                requestId = Unsafe.getLong(payload + 1);
            }
            // Cleared first, so a request that fails to decode does not inherit the
            // previous query's timeout. The streaming check above returned before
            // this point, so no query of this connection is still running.
            state.setHasQueryTimeout(false);
            decoder.decodeQueryRequest(payload, length, state.getBindVariableService());
            requestId = decoder.requestId;
            state.setHasQueryTimeout(decoder.timeoutMs > 0);
            state.setQueryDetails(decoder.queryFlags, decoder.maxRows);
            boolean forceDictReset = (decoder.queryFlags & QwpEgressMsgKind.QUERY_FLAG_RESET_DICT) != 0;
            metrics.markQueryStarted();
            // Check connection-scoped cache caps BEFORE processing the new
            // query. If any soft cap is over, apply the matching local reset
            // so the new query's cursor and dict allocations see a fresh
            // cache; stash the bitmask so streamResults emits the
            // CACHE_RESET frame once streamingActive=true (which keeps the
            // wire-send recoverable through resumeSend on PISR). Doing the
            // apply here -- between queries, not between batches -- guarantees
            // the reset fires at a clean frame boundary and never interleaves
            // with a RESULT_BATCH already staged in the response buffer.
            boolean cacheResetApplied = applyCacheResetForUpcomingQuery(context, state, forceDictReset);
            LOG.info().$("Egress QUERY_REQUEST [fd=").$(context.getFd())
                    .$(", requestId=").$(requestId)
                    .$(", sqlLen=").$(decoder.sql.length()).I$();

            SqlExecutionContextImpl sqlCtx = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
            NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
            circuitBreaker.resetTimer();
            sqlCtx.with(
                    context.getSecurityContext(),
                    state.getBindVariableService(),
                    null,
                    context.getFd(),
                    circuitBreaker.of(context.getFd())
            );
            // QWP queries run on the configured engine; an /exec or /exp request served before the
            // upgrade may have left its request query engine on the shared context.
            sqlCtx.setQueryEngine(engine.getConfiguration().getSqlQueryEngine());
            sqlCtx.setSessionResourceGroup(state.getSessionResourceGroup());
            sqlCtx.initNow();
            // The breaker is shared with the plain-HTTP processors that may have served this
            // connection before the upgrade; /exec and /exp set per-statement timeouts on it,
            // so reset to the default, matching JsonQueryProcessor.
            circuitBreaker.resetMaxTimeToDefault();
            if (decoder.timeoutMs > 0) {
                // The client's per-query timeout replaces query.timeout for this
                // query, like the Statement-Timeout header of /exec. The reset above
                // restores the default for the next query on this connection.
                circuitBreaker.setTimeout(decoder.timeoutMs);
            }

            // Bounded retry loop: a cached SELECT factory or compiled INSERT can
            // become stale after a concurrent schema change. Cursor acquisition or
            // insert writer validation throws TableReferenceOutOfDateException before
            // producing query results. Recompile with HTTP/PGWire's bounded
            // maxSqlRecompileAttempts behavior.
            //
            // Compose the select-cache key: SQL text on its own for bindless
            // queries (existing shape), or [type0,type1,...]sql when binds are
            // present so factories compiled under different bind signatures
            // occupy different cache slots. A SQL-only key can otherwise
            // return a factory whose bind signature does not match the
            // current request. Mirrors pgwire's TypesAndSelect design. SelectCacheKey
            // qualifies the key further, e.g. by engine, planner and the principal's select cache scope.
            final AssociativeCache<RecordCursorFactory> selectCache = context.getSelectCache();
            final BindVariableService bindVars = state.getBindVariableService();
            final CharSequence typedSql = bindVars.getIndexedVariableCount() == 0
                    ? decoder.sql
                    : decoder.buildSelectCacheKey(QueryEngine.LEGACY, null, bindVars);
            cacheKey = selectCacheKey.of(sqlCtx).key(typedSql);
            short compiledQueryType = CompiledQuery.SELECT;
            boolean queryCacheable = true;
            // A row window (QUERY_FLAG_SKIP_ROWS / QUERY_FLAG_MAX_ROWS) streams
            // through the RecordCursor: skipRows() positions it as SQL LIMIT
            // does, and size() or calculateSize() count the rows past it as
            // /exec's count does. The page-frame path has neither.
            final boolean hasRowWindow = decoder.skipRows > 0 || decoder.maxRows != Long.MAX_VALUE;
            for (int retries = 0; ; retries++) {
                try {
                    // Cache lookup only on first attempt. Retry always recompiles.
                    if (retries == 0) {
                        factory = SelectCache.poll(selectCache, cacheKey);
                    }
                    sqlCtx.setCacheHit(factory != null);
                    if (factory == null) {
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            final CompiledQuery cq;
                            // Scope the compiler's session support to QWP SQL on the shared HTTP context.
                            sqlCtx.setSessionScoped(true);
                            try {
                                final long compileStartNanos = nanosecondClock.getTicks();
                                cq = compiler.compile(decoder.sql, sqlCtx);
                                state.addQueryCompileNanos(nanosecondClock.getTicks() - compileStartNanos);
                            } finally {
                                sqlCtx.setSessionScoped(false);
                            }
                            selectCacheKey.ofCompiled(cq);
                            cacheKey = selectCacheKey.key(typedSql);
                            short type = cq.getType();
                            compiledQueryType = type;
                            queryCacheable = type == CompiledQuery.SELECT && cq.isCacheable();
                            // Non-SELECT (DDL / INSERT / UPDATE / parse-time-executed) -- route to the
                            // synchronous exec path which awaits the operation and replies with an
                            // EXEC_DONE carrying the op type + rows affected. Non-SELECTs are never
                            // cached: they mutate state and can't be reused as plans.
                            if (!isStreamingType(type, cq)) {
                                try {
                                    // Keep the request's owner across stale-plan retries, as on the streaming path.
                                    if (!state.isSqlExecutionOwnerStarted()) {
                                        state.beginSqlExecutionOwner(decoder.sql, sqlCtx, type);
                                    }
                                } catch (RuntimeException | Error e) {
                                    cq.freeAfterOwnerStartFailure(e);
                                    throw e;
                                }
                                state.publishSqlExecutionOwner(decoder.sql, sqlCtx.containsSecret());
                                executeNonSelect(context, state, sqlCtx, cq, requestId);
                                // A non-SELECT never streams, so it misses the scratch shrink
                                // beginStreaming owns. Run it here when this query reset the dict.
                                if (cacheResetApplied) {
                                    state.getBatchBuffer().resetForNewQuery();
                                }
                                return;
                            }
                            factory = cq.getRecordCursorFactory();
                        }
                    }
                    if (!state.isSqlExecutionOwnerStarted()) {
                        state.beginSqlExecutionOwner(decoder.sql, sqlCtx, compiledQueryType);
                    }
                    // Acquire the cursor inside the retry loop so a stale SELECT factory
                    // can be recompiled. Prefer the PageFrameCursor fast path when the
                    // factory supports it and its frames carry their column data: the
                    // columnar emit reads each frame's page addresses directly, and the
                    // SYMBOL fast path resolves dict keys via PageFrameMemoryRecord.getInt.
                    // A single-key covering index scan (sym = 'x') supports page frames
                    // but produces them metadata-only: its covered columns exist only once
                    // the engine's parallel decode has drained the frame cursor, frozen the
                    // posting readers and decoded each frame on a worker. Its RecordCursor
                    // reads the same values from the index sidecar row by row, as fast,
                    // without buffering a decoded frame. Factories that don't support page
                    // frames (filtered/joined/grouped queries) keep the RecordCursor path
                    // without change. A backward scan takes its frames newest first, and
                    // the stream reads each one from its last row down.
                    int forcedStalePlanRecompiles = DEBUG_FORCE_STALE_PLAN_RECOMPILES;
                    if (forcedStalePlanRecompiles > 0) {
                        DEBUG_FORCE_STALE_PLAN_RECOMPILES = forcedStalePlanRecompiles - 1;
                        throw TableReferenceOutOfDateException.of("qwp_debug_stale_plan");
                    }
                    final int pageFrameOrder = pageFrameOrder(factory, hasRowWindow);
                    isPageFrameBackward = pageFrameOrder == PartitionFrameCursorFactory.ORDER_DESC;
                    if (pageFrameOrder != NO_PAGE_FRAMES) {
                        pageFrameCursor = factory.getPageFrameCursor(sqlCtx, pageFrameOrder);
                    }
                    if (pageFrameCursor == null) {
                        cursor = factory.getCursor(sqlCtx);
                    }
                    break; // cursor acquired; finish setup outside the loop
                } catch (TableReferenceOutOfDateException e) {
                    // Free any partially-acquired resources from this attempt. After
                    // beginStreaming{,PageFrame} they'd be owned by state, but the
                    // exception fires before that, so we still own them here.
                    // executeNonSelect closes the failed INSERT operation's resources.
                    cursor = Misc.free(cursor);
                    pageFrameCursor = Misc.free(pageFrameCursor);
                    if (factory != null) {
                        final RecordCursorFactory outOfDate = factory;
                        factory = null;
                        SelectCache.release(selectCache, cacheKey, outOfDate, false);
                    }
                    if (retries == maxSqlRecompileAttempts) {
                        throw SqlException.$(0, e.getFlyweightMessage());
                    }
                    LOG.info().$("Egress query plan stale, recompiling [fd=").$(context.getFd())
                            .$(", requestId=").$(requestId)
                            .$(", retry=").$(retries + 1)
                            .$(", error=").$safe(e.getFlyweightMessage()).I$();
                }
            }
            state.publishSqlExecutionOwner(decoder.sql, sqlCtx.containsSecret());
            state.setQueryJitCompiled(factory.usesCompiledFilter());
            RecordMetadata metadata = factory.getMetadata();
            int columnCount = metadata.getColumnCount();
            ObjList<QwpEgressColumnDef> columnDefs = state.borrowColumnDefs(columnCount);
            for (int i = 0; i < columnCount; i++) {
                columnDefs.getQuick(i).of(metadata.getColumnName(i), metadata.getColumnType(i));
            }
            // Hand the composite cache key to beginStreaming so cache-back
            // on successful completion writes under the [types]sql key that
            // SelectCacheKey qualifies by the compiled query, or the one the
            // factory was polled from. State stringifies the CharSequence into its own heap copy,
            // so the decoder's scratch is free to be overwritten by the next
            // request on this connection.
            if (pageFrameCursor != null) {
                // SEQUENTIAL_CACHED hints the kernel to read ahead and to drop
                // page cache after streaming, so a 10M-row scan doesn't evict
                // the server's working set: Linux gives the pages read through
                // a MADV_SEQUENTIAL mapping no recency, so reclaim takes them
                // first. Unlike SEQUENTIAL_EVICT (used by the parquet exporter),
                // the partition stays mapped on pool return so the next QWP
                // query reuses the FdCache. A backward scan needs the hint as
                // much as a forward one, but the hint's readahead only runs
                // forward, so it reads its frames ahead itself, see
                // QwpBackwardReadAhead.
                pageFrameCursor.setScanProfile(ReaderScanProfile.SEQUENTIAL_CACHED);
                state.beginStreamingPageFrame(requestId, factory, pageFrameCursor, isPageFrameBackward,
                        sqlCtx.getMemoryTracker(), columnCount, decoder.initialCredit, cacheKey, compiledQueryType, queryCacheable);
            } else {
                state.beginStreaming(requestId, factory, cursor,
                        columnCount, decoder.initialCredit, cacheKey, compiledQueryType, queryCacheable);
            }
            streamingHandedOff = true;     // ownership of factory + cursor passed to state
            if (state.getStreamingResultBatch() == null && context.returnToHomeWrite()) {
                if (hasRowWindow) {
                    state.setRowWindowStartPending(decoder.skipRows);
                }
                throw PeerIsSlowToReadException.INSTANCE;
            }
            if (hasRowWindow) {
                if (state.getStreamingResultBatch() == null) {
                    skipRowWindowStart(state, cursor, decoder.skipRows, decoder.maxRows);
                } else {
                    state.setRowWindowToSkip(decoder.skipRows);
                }
            }
            // Streaming may complete here (cursor short and fast), or throw PeerIsSlowToReadException
            // (we'll be re-entered via resumeSend) or another exception (handled below).
            streamResults(context, state);
        } catch (PeerDisconnectedException e) {
            // PDX can only arrive from streamResults (the one network call in this
            // try block). By then streamingHandedOff is true, so state owns the
            // cursor/factory and the only cleanup we owe is endStreaming.
            if (state.isStreamingActive()) {
                state.endStreaming();
            }
            throw e;
        } catch (PeerIsSlowToReadException e) {
            // The response is committed to the HTTP send buffer. A streaming query
            // retains its cursor and parks its owner until resumeSend drains it;
            // a non-streaming statement reaches finally below and ends its owner.
            if (streamingHandedOff && state.isStreamingActive()) {
                state.parkSqlExecutionOwner();
            }
            LOG.debug().$("Egress query response parked (slow peer) [fd=").$(context.getFd())
                    .$(", requestId=").$(requestId)
                    .$(", batchSeq=").$(state.getStreamingBatchSeq())
                    .$(", rowsEmitted=").$(state.getStreamingRowsEmitted())
                    .I$();
            throw e;
        } catch (Throwable e) {
            LOG.error().$("Egress query failed [fd=").$(context.getFd())
                    .$(", requestId=").$(requestId)
                    .$(", error=").$(e).I$();
            if (state.isStreamingActive()) {
                state.abortStreaming(e);
            } else if (!streamingHandedOff) {
                // Free anything we allocated before handing ownership to the state. Without this,
                // an exception between factory.getCursor() and beginStreaming() (e.g., OOM, table
                // metadata error, borrowColumnDefs growth failure) leaks the factory and cursor.
                Misc.free(cursor, e);
                Misc.free(pageFrameCursor, e);
                if (factory != null) {
                    try {
                        SelectCache.release(context.getSelectCache(), cacheKey, factory, false);
                    } catch (Throwable th) {
                        Misc.foldCleanupFailure(e, th);
                    }
                }
            }
            byte status = mapErrorStatusAndMark(e, state);
            try {
                sendQueryError(context, state, requestId, status, e);
            } catch (PeerDisconnectedException | PeerIsSlowToReadException sendFail) {
                throw sendFail;
            } catch (Throwable ignored) {
                // Best-effort error report; drop.
            }
        } finally {
            if (!streamingHandedOff) {
                state.endSqlExecutionOwner();
            }
        }
    }

    private void handleWebSocketFrame(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            int opcode,
            boolean fin,
            long payload,
            int length
    ) throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        switch (opcode) {
            case WebSocketOpcode.BINARY -> {
                if (!fin) {
                    LOG.error().$("Egress fragmented BINARY frame rejected [fd=").$(context.getFd()).I$();
                    throw ServerDisconnectException.INSTANCE;
                }
                dispatchEgressMessage(context, state, payload, length);
            }
            case WebSocketOpcode.CONTINUATION -> {
                LOG.error().$("Egress unexpected CONTINUATION frame [fd=").$(context.getFd()).I$();
                throw ServerDisconnectException.INSTANCE;
            }
            case WebSocketOpcode.TEXT -> {
                LOG.error().$("Egress TEXT frame rejected (binary only) [fd=").$(context.getFd()).I$();
                throw ServerDisconnectException.INSTANCE;
            }
            case WebSocketOpcode.PING -> handlePing(context, payload, length);
            case WebSocketOpcode.PONG -> LOG.debug().$("Egress pong [fd=").$(context.getFd()).I$();
            case WebSocketOpcode.CLOSE -> {
                handleClose(context, state, payload, length);
                throw ServerDisconnectException.INSTANCE;
            }
            default -> LOG.debug().$("Egress unknown opcode [fd=").$(context.getFd()).$(", opcode=").$(opcode).I$();
        }
    }

    private boolean isBatchQueryEngine() {
        return engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH;
    }

    private boolean isSecureConnection(HttpConnectionContext context) {
        return context.getSocket().isTlsSessionStarted() || isBrowserTlsTerminationEnabled;
    }

    private byte mapErrorStatusAndMark(Throwable e, QwpEgressProcessorState state) {
        byte status = mapErrorStatus(e, state.hasQueryTimeout());
        if (status == QwpConstants.STATUS_CANCELLED) {
            metrics.markQueryCancelled();
        } else {
            metrics.markQueryErrored();
        }
        return status;
    }

    private int negotiateQwpVersion(HttpRequestHeader requestHeader, long fd) {
        int clientMaxVersion = parseClientMaxVersion(requestHeader);
        int negotiated = Math.min(clientMaxVersion, QwpConstants.VERSION);
        Utf8Sequence clientId = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_CLIENT_ID);
        if (clientId != null) {
            LOG.info().$("Egress QWP version negotiated [fd=").$(fd)
                    .$(", clientId=").$(clientId)
                    .$(", clientMax=").$(clientMaxVersion)
                    .$(", negotiated=").$(negotiated).I$();
        } else {
            LOG.info().$("Egress QWP version negotiated [fd=").$(fd)
                    .$(", clientMax=").$(clientMaxVersion)
                    .$(", negotiated=").$(negotiated).I$();
        }
        return negotiated;
    }

    private void processWebSocketFrames(HttpConnectionContext context, QwpEgressProcessorState state, long buffer, int bufferLen)
            throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        long bufferEnd = buffer + bufferLen;
        long pos = buffer;
        boolean admissionRequested = false;
        try {
            while (pos < bufferEnd) {
                frameParser.reset();
                int consumed = frameParser.parse(pos, bufferEnd);

                if (frameParser.getState() == WebSocketFrameParser.STATE_ERROR) {
                    LOG.error().$("Egress WebSocket frame error [fd=").$(context.getFd())
                            .$(", code=").$(frameParser.getErrorCode()).I$();
                    throw ServerDisconnectException.INSTANCE;
                }
                if (frameParser.getState() == WebSocketFrameParser.STATE_NEED_PAYLOAD) {
                    long totalFrameSize = frameParser.getHeaderSize() + frameParser.getPayloadLength();
                    if (totalFrameSize > recvBufferSize) {
                        LOG.error().$("Egress WebSocket frame too large [fd=").$(context.getFd())
                                .$(", payloadLength=").$(frameParser.getPayloadLength())
                                .$(", bufferSize=").$(recvBufferSize).I$();
                        sendFatalClose(context,
                                "frame payload exceeds maximum size");
                        return; // unreachable -- sendFatalClose always throws.
                    }
                    break;
                }
                if (consumed == 0 || frameParser.getState() == WebSocketFrameParser.STATE_NEED_MORE) {
                    break;
                }

                int opcode = frameParser.getOpcode();
                long payloadPtr = pos + frameParser.getHeaderSize();
                int payloadLen = (int) frameParser.getPayloadLength();
                boolean saveQuery = false;
                QueryHostUnavailableException unavailable = null;
                if (opcode == WebSocketOpcode.BINARY && payloadLen > 0) {
                    final int kind = (Unsafe.getByte(payloadPtr) & 0xff) ^ (frameParser.getMaskKey() >>> 24);
                    if (kind == QwpEgressMsgKind.QUERY_REQUEST && frameParser.isFin() && payloadLen >= 9
                            && state.deferredQuerySize == 0 && !state.isStreamingActive() && !state.cancelReplyPending) {
                        try {
                            if (isBatchQueryEngine()) {
                                if (context.deferQueryOrRead(engine)) {
                                    if (!context.isQueryAdmissionPending()) {
                                        throw PeerIsSlowToReadException.INSTANCE;
                                    }
                                    saveQuery = true;
                                }
                            } else if (context.returnToHomeWrite()) {
                                throw PeerIsSlowToReadException.INSTANCE;
                            }
                        } catch (QueryHostUnavailableException e) {
                            unavailable = e;
                        }
                    }
                }
                if (frameParser.isMasked()) {
                    frameParser.unmaskPayload(payloadPtr, payloadLen);
                }
                pos += consumed;
                if (unavailable != null) {
                    sendBaselineQueryError(context, state, Unsafe.getLong(payloadPtr + 1), mapErrorStatusAndMark(unavailable, state), unavailable.getFlyweightMessage());
                } else if (saveQuery) {
                    state.saveDeferredQuery(payloadPtr, payloadLen);
                    admissionRequested = true;
                } else {
                    handleWebSocketFrame(context, state, opcode, frameParser.isFin(), payloadPtr, payloadLen);
                }
            }
        } catch (PeerIsSlowToReadException e) {
            if (admissionRequested) {
                // A later frame in this recv parked a real write. Drain that response first;
                // resumeSend will request admission again for the saved query.
                context.cancelDeferredQuery();
            }
            // The same recv can contain both QUERY_REQUEST and CANCEL. Inspect its suffix before
            // waiting on a socket whose inbound bytes may already have been drained.
            if (state.isStreamingActive() && pos < bufferEnd) {
                state.controlScanOffset = 0;
                bufferEnd = pos + scanBufferedControl(context, state, pos, (int) (bufferEnd - pos));
            }
            throw e;
        } finally {
            int remaining = (int) (bufferEnd - pos);
            if (remaining > 0 && pos > buffer) {
                Unsafe.copyMemory(pos, buffer, remaining);
            }
            state.setRecvBufferLen(remaining);
        }
        if (admissionRequested && state.deferredQuerySize > 0) {
            throw PeerIsSlowToReadException.INSTANCE;
        }
    }

    /**
     * While a committed frame still owns the output buffer, collect a bounded amount of input.
     * A matching CANCEL releases the execution immediately. Its frame stays in the receive
     * buffer, so its reply and any surrounding control replies retain wire order after the flush.
     * A buffer full of frames that wait for replies, none of them a CANCEL or a CLOSE, leaves no
     * room for one: the peer sends requests while it reads nothing, which a client of the protocol
     * never does, so the query ends now and the connection after the committed frame.
     */
    private void readControlWhileWriting(HttpConnectionContext context, QwpEgressProcessorState state) {
        if (state.controlScanOffset < 0) {
            return;
        }
        final long buffer = context.getRecvBuffer();
        int len = state.getRecvBufferLen();
        final int room = context.getRecvBufferSize() - len;
        if (room > 0) {
            int n = context.getSocket().recv(buffer + len, Math.min(room, forceRecvFragmentationChunkSize));
            if (n < 0) {
                // A peer may still be reading after shutting down its write side. Release the
                // interrupted query now and allow its already committed frame to finish.
                state.getBatchBuffer().rollbackCurrentBatch();
                state.endStreaming();
                state.setPendingDisconnectAfterFlush(true);
                metrics.markQueryErrored();
                return;
            }
            len += n;
        }
        len = scanBufferedControl(context, state, buffer, len);
        state.setRecvBufferLen(len);
        if (state.isStreamingActive() && state.controlScanOffset >= 0 && len >= context.getRecvBufferSize()) {
            LOG.error().$("Egress receive buffer full of frames that wait for replies while a send is blocked [fd=")
                    .$(context.getFd()).I$();
            cancelStream(state);
            state.setPendingDisconnectAfterFlush(true);
            state.controlScanOffset = -1;
        }
    }

    /**
     * Scans the buffered frames from the control scan offset for a CANCEL of the streamed query or a CLOSE. A CREDIT
     * for the streamed query needs no reply, so it applies now and leaves the buffer, out of its order. Returns the
     * bytes the buffer still holds.
     */
    private int scanBufferedControl(HttpConnectionContext context, QwpEgressProcessorState state, long buffer, int len) {
        while (state.controlScanOffset < len) {
            final long frame = buffer + state.controlScanOffset;
            frameParser.reset();
            final int consumed = frameParser.parse(frame, buffer + len);
            if (frameParser.getState() != WebSocketFrameParser.STATE_COMPLETE) {
                if (frameParser.getState() == WebSocketFrameParser.STATE_ERROR) {
                    // The connection fails at this frame once the committed frame is out: nothing reads the
                    // query's further results, so it ends now.
                    cancelStream(state);
                    state.controlScanOffset = -1;
                }
                break;
            }
            if (frameParser.getOpcode() == WebSocketOpcode.CLOSE) {
                // The peer closes the connection after the committed frame; it reads no further results.
                cancelStream(state);
                state.controlScanOffset = -1;
                break;
            }
            if (frameParser.getOpcode() == WebSocketOpcode.BINARY && frameParser.isFin() && frameParser.getPayloadLength() >= 9) {
                final long payload = frame + frameParser.getHeaderSize();
                // Only the kind and request id are needed; leave the buffered wire bytes intact.
                frameParser.unmaskPayload(payload, 9);
                final int kind = state.getDecoder().peekMsgKind(payload);
                final boolean isStreamed = Unsafe.getLong(payload + 1) == state.getStreamingRequestId();
                frameParser.unmaskPayload(payload, 9);
                if (isStreamed && kind == QwpEgressMsgKind.CANCEL) {
                    state.cancelledRequestId = state.getStreamingRequestId();
                    state.cancelReplyPending = true;
                    cancelStream(state);
                    break;
                }
                if (isStreamed && kind == QwpEgressMsgKind.CREDIT) {
                    final int payloadLen = (int) frameParser.getPayloadLength();
                    frameParser.unmaskPayload(payload, payloadLen);
                    handleCredit(context, state, payload, payloadLen);
                    final int tail = len - state.controlScanOffset - consumed;
                    if (tail > 0) {
                        Unsafe.copyMemory(frame + consumed, frame, tail);
                    }
                    len -= consumed;
                    continue;
                }
            }
            state.controlScanOffset += consumed;
        }
        return len;
    }

    private int readWebSocketFrames(HttpConnectionContext context, QwpEgressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        final long buffer = context.getRecvBuffer();
        if (state.getRecvBufferLen() > 0) {
            processWebSocketFrames(context, state, buffer, state.getRecvBufferLen());
        }
        // On a capacity wakeup, a complete CANCEL can already be in the socket across several
        // short reads. Drain available input before admitting its query, up to one buffer per turn.
        final int limit = context.getRecvBufferSize();
        int total = 0;
        do {
            final int buffered = state.getRecvBufferLen();
            final int remaining = limit - buffered;
            if (remaining <= 0) {
                sendFatalClose(context, "frame payload exceeds receive buffer capacity");
                return total;
            }
            final int chunk = Math.min(Math.min(forceRecvFragmentationChunkSize, remaining), limit - total);
            final int read = context.getSocket().recv(buffer + buffered, chunk);
            if (read < 0) {
                throw ServerDisconnectException.INSTANCE;
            }
            if (read == 0) {
                break;
            }
            total += read;
            processWebSocketFrames(context, state, buffer, buffered + read);
        } while ((state.deferredQuerySize > 0 || context.isQueryAdmissionPending()) && total < limit);
        return total;
    }

    private void resumeDeferredQuery(HttpConnectionContext context, QwpEgressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        final int size = state.deferredQuerySize;
        if (size > 0) {
            try {
                if (isBatchQueryEngine()) {
                    if (context.deferQueryOrRead(engine)) {
                        throw PeerIsSlowToReadException.INSTANCE;
                    }
                } else if (context.returnToHomeWrite()) {
                    throw PeerIsSlowToReadException.INSTANCE;
                }
            } catch (QueryHostUnavailableException e) {
                state.deferredQuerySize = 0;
                sendBaselineQueryError(context, state, Unsafe.getLong(state.deferredQueryAddress + 1), mapErrorStatusAndMark(e, state), e.getFlyweightMessage());
                return;
            }
            // Mark it consumed before the first response send, which may suspend this connection.
            state.deferredQuerySize = 0;
            handleQueryRequest(context, state, state.deferredQueryAddress, size);
        }
    }

    private void resumeStreaming(HttpConnectionContext context, QwpEgressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (!state.isStreamingActive() || state.isStreamingCreditSuspended()) {
            return;
        }

        boolean deferred = false;
        try {
            // a stream without credit suspends before it reads a row, and needs no query host for that
            if (state.hasStreamingCredit()) {
                if (state.getStreamingResultBatch() != null) {
                    deferred = context.deferQueryOrRead(engine);
                } else {
                    deferred = context.returnToHomeWrite();
                }
            }
            if (deferred) {
                throw PeerIsSlowToReadException.INSTANCE;
            }
            state.resumeSqlExecutionOwner();
            streamResults(context, state);
        } catch (PeerDisconnectedException e) {
            throw e;
        } catch (PeerIsSlowToReadException e) {
            if (deferred) {
                throw e;
            }
            state.parkSqlExecutionOwner();
            LOG.debug().$("Egress resumeSend re-parked [fd=").$(context.getFd())
                    .$(", requestId=").$(state.getStreamingRequestId())
                    .$(", batchSeq=").$(state.getStreamingBatchSeq())
                    .$(", rowsEmitted=").$(state.getStreamingRowsEmitted())
                    .I$();
            throw e;
        } catch (Throwable t) {
            LOG.error().$("Egress resume-send failed [fd=").$(context.getFd())
                    .$(", requestId=").$(state.getStreamingRequestId())
                    .$(", error=").$(t).I$();
            long failedRequestId = state.getStreamingRequestId();
            state.abortStreaming(t);
            byte status = mapErrorStatusAndMark(t, state);
            try {
                sendQueryError(context, state, failedRequestId, status, t);
            } catch (PeerDisconnectedException | PeerIsSlowToReadException sendFail) {
                throw sendFail;
            } catch (Throwable ignored) {
            }
        }
    }

    /**
     * Sends a baseline {@code QUERY_ERROR}, without the position trailer,
     * whatever the current request asked for. For a request whose flags were
     * never read.
     */
    private void sendBaselineQueryError(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            byte status,
            CharSequence msg
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        sendQueryErrorFrame(context, state, requestId, status, msg, false, QwpEgressMsgKind.NO_ERROR_POSITION);
    }

    /**
     * Ack for a non-SELECT query that completed successfully. Body is small and
     * always fits in the send buffer's header reservation plus a handful of bytes,
     * so this is a one-shot send -- no chunking.
     */
    private void sendExecDone(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            short opType,
            long rowsAffected
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        long qwpStart = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, state.getNegotiatedVersion(), (byte) 0, 0, 0 /* payload len patched */);
        long bodyEnd = writeQueryStatsIfRequested(
                QwpEgressFrameWriter.writeExecDone(bodyStart, requestId, opType, rowsAffected),
                state
        );
        int qwpSize = (int) (bodyEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);
        sendFrame(rawSocket, bufAddr, qwpStart, qwpSize);
    }

    /**
     * Best-effort emission of a WebSocket-protocol CLOSE frame followed by a
     * graceful half-close before disconnection. Used for irrecoverable framing
     * errors (oversized frame, exhausted recv buffer) where the client must be
     * told the reason rather than just seeing ECONNRESET.
     * <p>
     * The egress send path lacks the granular state machine the ingress side
     * uses, so when the send buffer is mid-stream and the inline write returns
     * {@code PeerIsSlowToReadException} / {@code PeerDisconnectedException} we
     * fall through to the half-close and disconnect rather than attempting to
     * defer. The framework still flushes whatever bytes it queued before
     * teardown; clients tolerant of a missing CLOSE see the same behaviour as
     * before, while the common ready-buffer case now lands the diagnostic.
     */
    private void sendFatalClose(HttpConnectionContext context, CharSequence reason)
            throws ServerDisconnectException, PeerIsSlowToReadException {
        QwpEgressProcessorState state = LV.get(context);
        try {
            HttpRawSocket rawSocket = context.getRawResponseSocket();
            int written = WebSocketFrameWriter.writeCloseFrame(
                    rawSocket.getBufferAddress(),
                    rawSocket.getBufferSize(),
                    WebSocketCloseCode.MESSAGE_TOO_BIG,
                    reason
            );
            if (written > 0) {
                try {
                    rawSocket.send(written);
                } catch (PeerIsSlowToReadException e) {
                    // CLOSE(1009) frame was partially written under a small
                    // send fragmentation cap. The framework holds the
                    // residual bytes; resumeSend completes the flush and
                    // then runs gracefulCloseAndDisconnect. Swallowing PISR
                    // here would tear the connection down mid-frame and the
                    // client would see EOF instead of the diagnostic.
                    if (state != null) {
                        state.setPendingDisconnectAfterFlush(true);
                    }
                    throw e;
                }
            }
        } catch (PeerDisconnectedException ignored) {
            // Peer is gone -- disconnect anyway.
        }
        gracefulCloseAndDisconnect(context);
    }

    /**
     * Sends the {@code QUERY_ERROR} that reports {@code e}. Under
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION} the frame carries the
     * bare message and the position trailer, matching the {@code error} and
     * {@code position} of /exec; see {@link #errorMessage} and
     * {@link #errorPosition}.
     */
    private void sendQueryError(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            byte status,
            Throwable e
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        sendQueryError(context, state, requestId, status, errorMessage(e, state.isErrorPositionRequested()), errorPosition(e));
    }

    /**
     * Sends a {@code QUERY_ERROR} carrying {@code msg}, with the {@code position}
     * trailer when the current request set
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION}.
     */
    private void sendQueryError(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            byte status,
            CharSequence msg,
            int position
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        sendQueryErrorFrame(context, state, requestId, status, msg, state.isErrorPositionRequested(), position);
    }

    private void sendQueryErrorFrame(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            byte status,
            CharSequence msg,
            boolean hasPosition,
            int position
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        int bufSize = rawSocket.getBufferSize();
        long qwpStart = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, state.getNegotiatedVersion(), (byte) 0, 0, 0);
        // Cap UTF-8 encoding so it can't overflow either the wire u16 length OR the send buffer.
        // Reserve a few bytes for the header + WS framing already accounted for, and
        // for the position trailer when it follows the message.
        int msgCap = Math.min(0xFFFF, bufSize - QwpEgressFrameWriter.WS_HEADER_RESERVATION
                - QwpConstants.HEADER_SIZE - 12 /* prelude bytes */ - (hasPosition ? Integer.BYTES : 0));
        long bodyEnd = hasPosition
                ? QwpEgressFrameWriter.writeQueryError(bodyStart, requestId, status, msg, msgCap, position)
                : QwpEgressFrameWriter.writeQueryError(bodyStart, requestId, status, msg, msgCap);
        int qwpSize = (int) (bodyEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);
        sendFrame(rawSocket, bufAddr, qwpStart, qwpSize);
    }

    /**
     * Writes one RESULT_BATCH frame into the rawSocket buffer and sends it.
     * <p>
     * Layout inside rawSocket buffer:
     * <pre>
     *   [0 .. 10)                 WS header reservation
     *   [10 .. 10 + qwpSize)      QWP message header + prelude + table block
     * </pre>
     * After computing {@code qwpSize}, the method picks the real WS header size
     * and may memmove the QWP bytes left so the wire frame abuts offset 0
     * (which is what {@link HttpRawSocket#send(int)} flushes). Credit debit
     * and metric bookkeeping happen internally, right before the send call,
     * so they survive a {@link PeerIsSlowToReadException} park.
     */
    private void sendResultBatch(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            long batchSeq,
            QwpResultBatchBuffer batchBuffer,
            boolean isFirstBatch,
            int rowsToShip
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        // Asserts the caller bumped streamingBatchSeq (via state.onStreamingBatchSent)
        // BEFORE reaching the socket. See QwpEgressProcessorState.consumeBatchSeqCommit.
        state.consumeBatchSeqCommit();
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        int bufSize = rawSocket.getBufferSize();
        if (bufSize < QwpEgressFrameWriter.WS_HEADER_RESERVATION + QwpConstants.HEADER_SIZE + 32) {
            throw HttpException.instance("egress send buffer too small");
        }
        long qwpStart = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        // FLAG_DELTA_SYMBOL_DICT and FLAG_GORILLA are always set on RESULT_BATCH
        // frames. The delta section sits AFTER the prelude (msg_kind + request_id
        // + batch_seq) so the I/O thread's dispatch (which peeks msg_kind at
        // HEADER_SIZE) keeps working unchanged. SYMBOL columns inside the table
        // block are stripped of their per-column dict; indices reference the
        // connection dict. TIMESTAMP / TIMESTAMP_NANOS / DATE columns carry a
        // 1-byte encoding discriminator that the decoder consumes.
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, state.getNegotiatedVersion(),
                (byte) (QwpConstants.FLAG_DELTA_SYMBOL_DICT | QwpConstants.FLAG_GORILLA),
                1, 0 /* payload len patched */);
        long preludeEnd = QwpEgressFrameWriter.writeResultBatchPrelude(bodyStart, requestId, batchSeq);
        long bufLimit = bufAddr + bufSize;
        int deltaSize = batchBuffer.emitDeltaSection(preludeEnd, bufLimit);
        if (deltaSize < 0) {
            // Defensive: streamResults pre-computed the size and chose
            // rowsToShip such that the table block fits, but the delta
            // section is independent. This indicates a bookkeeping bug; the
            // partial-emit search assumes deltaSize bytes are within budget.
            throw HttpException.instance("egress: delta section overflows send buffer");
        }
        int tableBlockSize = batchBuffer.emitTableBlockPrefix(
                preludeEnd + deltaSize, bufLimit, rowsToShip, isFirstBatch);
        if (tableBlockSize < 0) {
            // Same defensive guard as above. With compute-first sizing this
            // path is unreachable for well-formed callers.
            throw HttpException.instance("egress: table block overflows send buffer");
        }
        long qwpEnd = preludeEnd + deltaSize + tableBlockSize;

        // Optional zstd compression of the post-prelude body. The prelude stays
        // raw so the client I/O thread can peek msg_kind + requestId + batchSeq
        // for routing without paying the decompress cost. FLAG_ZSTD is only set
        // when compression actually shrinks the body; tiny batches that expand
        // under zstd's header overhead ship raw to stay within the send buffer
        // and avoid waste.
        if (state.getCompressionCodec() == QwpConstants.COMPRESSION_ZSTD) {
            int bodyLen = (int) (qwpEnd - preludeEnd);
            if (bodyLen > 0) {
                // zstd's compressed-size bound is srcLen + (srcLen >> 8) + 64;
                // pad to 128 for safety across libzstd versions.
                int scratchCap = bodyLen + (bodyLen >> 8) + 128;
                long scratch = state.zstdCompressScratch(scratchCap);
                long compLen = Zstd.compress(state.zstdCCtx(), preludeEnd, bodyLen, scratch, scratchCap);
                if (compLen > 0 && compLen < bodyLen) {
                    Vect.memcpy(preludeEnd, scratch, compLen);
                    qwpEnd = preludeEnd + compLen;
                    metrics.markBytesCompressedSaved((int) (bodyLen - compLen));
                    // Patch FLAG_ZSTD into the header's flags byte. writeMessageHeader
                    // already wrote FLAG_DELTA_SYMBOL_DICT | FLAG_GORILLA; we OR in
                    // the zstd bit without re-serialising the whole header.
                    long flagsAddr = qwpStart + QwpConstants.HEADER_OFFSET_FLAGS;
                    byte flags = Unsafe.getByte(flagsAddr);
                    Unsafe.putByte(flagsAddr, (byte) (flags | QwpConstants.FLAG_ZSTD));
                } else if (compLen < 0) {
                    LOG.error().$("zstd compress error [fd=").$(context.getFd())
                            .$(", code=").$(compLen).I$();
                    // Fall through and ship the batch raw; the flag stays off.
                }
                // When compLen >= bodyLen the batch is shipped raw. No memcpy
                // needed because preludeEnd..qwpEnd still holds the original
                // uncompressed bytes (compress wrote only into the scratch).
            }
        }

        int qwpSize = (int) (qwpEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);

        // Commits BEFORE sendFrame: rawSocket.send commits bytes to the
        // response sink and may throw PeerIsSlowToReadException while the
        // committed bytes are queued for resumeResponseSend. The bytes always
        // reach the wire, so bookkeeping must always advance.
        state.consumeStreamingCredit(qwpSize);
        batchBuffer.advanceStartRow(rowsToShip);
        metrics.markBatchSent(qwpSize, rowsToShip);
        sendFrame(rawSocket, bufAddr, qwpStart, qwpSize);
    }

    /**
     * Composes RESULT_BATCH immediately followed by RESULT_END into the rawSocket
     * buffer and ships both frames in a single {@link HttpRawSocket#send(int)}
     * call. Used on the cursor-exhausted branch of {@link #streamResults} so a
     * short query ends in one syscall / one TCP segment rather than two.
     * <p>
     * Falls back to two sends when the batch is too large to fit both frames
     * in the send buffer. The worst-case RESULT_END footprint is small
     * (51 bytes, 102 with the trailers a request can ask for, see
     * {@link #resultEndWorstCase}) so the fallback only triggers for batches
     * that already fill the buffer to within that many bytes of capacity.
     * <p>
     * Metric bookkeeping for the RESULT_BATCH portion happens internally,
     * right before the send call, so it survives a
     * {@link PeerIsSlowToReadException} park.
     */
    private void sendResultBatchAndEnd(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            long batchSeq,
            QwpResultBatchBuffer batchBuffer,
            boolean isFirstBatch,
            long totalRows,
            int rowsThisBatch
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        state.consumeBatchSeqCommit();
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        int bufSize = rawSocket.getBufferSize();
        if (bufSize < QwpEgressFrameWriter.WS_HEADER_RESERVATION + QwpConstants.HEADER_SIZE + 32) {
            throw HttpException.instance("egress send buffer too small");
        }
        // Build RESULT_BATCH into [WS_HEADER_RESERVATION .. qwp1End), identical
        // shape to sendResultBatch. Deliberately duplicated because the shared
        // structure would need a multi-parameter callback to vary the final
        // framing step, which is harder to follow than the copy.
        long qwp1Start = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwp1Start, state.getNegotiatedVersion(),
                (byte) (QwpConstants.FLAG_DELTA_SYMBOL_DICT | QwpConstants.FLAG_GORILLA),
                1, 0 /* payload len patched */);
        long preludeEnd = QwpEgressFrameWriter.writeResultBatchPrelude(bodyStart, requestId, batchSeq);
        long bufLimit = bufAddr + bufSize;
        int deltaSize = batchBuffer.emitDeltaSection(preludeEnd, bufLimit);
        if (deltaSize < 0) {
            throw HttpException.instance("egress: delta section overflows send buffer");
        }
        int tableBlockSize = batchBuffer.emitTableBlockPrefix(
                preludeEnd + deltaSize, bufLimit, rowsThisBatch, isFirstBatch);
        if (tableBlockSize < 0) {
            throw HttpException.instance("egress: table block overflows send buffer");
        }
        long qwp1End = preludeEnd + deltaSize + tableBlockSize;

        if (state.getCompressionCodec() == QwpConstants.COMPRESSION_ZSTD) {
            int bodyLen = (int) (qwp1End - preludeEnd);
            if (bodyLen > 0) {
                int scratchCap = bodyLen + (bodyLen >> 8) + 128;
                long scratch = state.zstdCompressScratch(scratchCap);
                long compLen = Zstd.compress(state.zstdCCtx(), preludeEnd, bodyLen, scratch, scratchCap);
                if (compLen > 0 && compLen < bodyLen) {
                    Vect.memcpy(preludeEnd, scratch, compLen);
                    qwp1End = preludeEnd + compLen;
                    metrics.markBytesCompressedSaved((int) (bodyLen - compLen));
                    long flagsAddr = qwp1Start + QwpConstants.HEADER_OFFSET_FLAGS;
                    byte flags = Unsafe.getByte(flagsAddr);
                    Unsafe.putByte(flagsAddr, (byte) (flags | QwpConstants.FLAG_ZSTD));
                } else if (compLen < 0) {
                    LOG.error().$("zstd compress error [fd=").$(context.getFd())
                            .$(", code=").$(compLen).I$();
                }
            }
        }

        int qwp1Size = (int) (qwp1End - qwp1Start);
        QwpEgressFrameWriter.patchPayloadLength(qwp1Start, qwp1Size - QwpConstants.HEADER_SIZE);
        int ws1HeaderSize = WebSocketFrameWriter.headerSize(qwp1Size, false);
        int frame1Size = ws1HeaderSize + qwp1Size;

        // Worst-case RESULT_END footprint: WS reservation (10) + QWP header (12)
        // + msg_kind (1) + requestId (8) + finalSeq varint (<= 10) + totalRows
        // varint (<= 10) = 51 bytes, plus the row_count varint and the
        // statistics block when the request asked for them. Checking upfront
        // avoids a half-built second frame that we'd have to rewind.
        final int resultEndMaxBytes = resultEndWorstCase(state.isRowCountRequested(), state.isStatsRequested());
        if (frame1Size + resultEndMaxBytes > bufSize) {
            // Batch fills the buffer: cannot coalesce. Fall back to two sends,
            // matching the pre-coalesce shape.
            if (qwp1Start - ws1HeaderSize != bufAddr) {
                Unsafe.copyMemory(qwp1Start, bufAddr + ws1HeaderSize, qwp1Size);
            }
            WebSocketFrameWriter.writeBinaryFrameHeader(bufAddr, qwp1Size);
            // Record the RESULT_BATCH metric BEFORE rawSocket.send: the send can
            // park on PeerIsSlowToReadException after committing bytes to the
            // sink; the bytes still reach the wire via resumeResponseSend, so
            // the counters must always advance.
            batchBuffer.advanceStartRow(rowsThisBatch);
            metrics.markBatchSent(qwp1Size, rowsThisBatch);
            // A send that parks leaves the stream active: resumeSend re-enters
            // streamResults, which finds no more rows and ends the stream with
            // RESULT_END. Until then the stream keeps its factory and cursor, so
            // the factory goes back into the compile cache only now: the no-op
            // cache frees what it gets, and another query could take a cached
            // factory and reopen its cursor under the parked stream.
            rawSocket.send(frame1Size);
            state.completeStreaming();
            sendResultEnd(context, state, requestId, batchSeq, totalRows);
            return;
        }

        // Shift RESULT_BATCH so it abuts offset 0 and write its WS header.
        if (qwp1Start - ws1HeaderSize != bufAddr) {
            Unsafe.copyMemory(qwp1Start, bufAddr + ws1HeaderSize, qwp1Size);
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(bufAddr, qwp1Size);

        // Compose RESULT_END right after frame1. Reserve WS_HEADER_RESERVATION
        // bytes of slack for its WS header, write the QWP payload, then shift
        // left to abut frame1's tail once we know the real WS header size.
        long qwp2Start = bufAddr + frame1Size + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long body2Start = QwpEgressFrameWriter.writeMessageHeader(
                qwp2Start, state.getNegotiatedVersion(), (byte) 0, 0, 0 /* payload len patched */);
        long body2End = writeResultEndBody(body2Start, state, requestId, batchSeq, totalRows);
        assert body2End - bufAddr <= frame1Size + resultEndMaxBytes : "RESULT_END outgrew its reservation";
        int qwp2Size = (int) (body2End - qwp2Start);
        QwpEgressFrameWriter.patchPayloadLength(qwp2Start, qwp2Size - QwpConstants.HEADER_SIZE);
        int ws2HeaderSize = WebSocketFrameWriter.headerSize(qwp2Size, false);
        long frame2Start = bufAddr + frame1Size;
        if (qwp2Start != frame2Start + ws2HeaderSize) {
            Unsafe.copyMemory(qwp2Start, frame2Start + ws2HeaderSize, qwp2Size);
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(frame2Start, qwp2Size);

        // Release cursor/factory BEFORE the kernel gets the bytes. Otherwise the
        // client can observe RESULT_END and issue a DROP TABLE while we still
        // hold the TableReader. See the matching notes on the two-send paths.
        state.completeStreaming();
        batchBuffer.advanceStartRow(rowsThisBatch);
        metrics.markBatchSent(qwp1Size, rowsThisBatch);
        rawSocket.send(frame1Size + ws2HeaderSize + qwp2Size);
    }

    private void sendResultEnd(
            HttpConnectionContext context,
            QwpEgressProcessorState state,
            long requestId,
            long finalSeq,
            long totalRows
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufAddr = rawSocket.getBufferAddress();
        long qwpStart = bufAddr + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        long bodyStart = QwpEgressFrameWriter.writeMessageHeader(
                qwpStart, state.getNegotiatedVersion(), (byte) 0, 0, 0 /* payload len patched */);
        long bodyEnd = writeResultEndBody(bodyStart, state, requestId, finalSeq, totalRows);
        int qwpSize = (int) (bodyEnd - qwpStart);
        int qwpPayloadLen = qwpSize - QwpConstants.HEADER_SIZE;
        QwpEgressFrameWriter.patchPayloadLength(qwpStart, qwpPayloadLen);
        sendFrame(rawSocket, bufAddr, qwpStart, qwpSize);
    }

    /**
     * Positions a freshly opened cursor at the start of the row window: skips
     * {@code skipRows} rows and records how many the result set had to skip.
     * The bound {@link #rowWindowReadBound} returns goes along as the rows
     * read after the skip, which lets a page-frame scan decode only that many,
     * the way {@code LIMIT lo, hi} does. Like {@code LIMIT}, this runs even
     * without a skip when the bound is finite.
     */
    private void skipRowWindowStart(
            QwpEgressProcessorState state,
            RecordCursor cursor,
            long skipRows,
            long maxRows
    ) {
        final boolean isRowCountRequested = state.isRowCountRequested();
        final long maxRowsAfterSkip = rowWindowReadBound(
                maxRows,
                isRowCountRequested,
                isRowCountRequested ? cursor.size() : -1
        );
        if (skipRows == 0 && maxRowsAfterSkip == RecordCursor.UNBOUNDED_ROW_COUNT) {
            return;
        }
        rowWindowSkipCounter.set(skipRows);
        cursor.skipRows(rowWindowSkipCounter, maxRowsAfterSkip);
        // The counter keeps the rows the cursor ran out before skipping.
        state.onRowWindowRowsSkipped(skipRows - rowWindowSkipCounter.get());
        rowWindowSkipCounter.clear();
    }

    /**
     * Re-entrant streaming loop. State (cursor, factory, columnDefs, batchSeq, schema-sent flag)
     * lives on {@link QwpEgressProcessorState} so that a parked send can be resumed in
     * {@link #resumeSend} without losing the iteration position.
     */
    private void streamResults(HttpConnectionContext context, QwpEgressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        // Flush any CACHE_RESET frame staged by handleQueryRequest before
        // streaming the first batch. The frame must reach the client before
        // any RESULT_BATCH from the new query so the client drops its dict
        // cache before the server starts reusing the id space.
        // Running inside the streaming-active region means a PISR park here
        // re-enters through resumeSend -> streamResults and the query
        // continues; running it inside handleQueryRequest (the previous shape)
        // would abandon the query on PISR because resumeSend saw
        // streamingActive=false. Idempotent: getPendingCacheResetMask returns
        // 0 once consumed, so resumeSend re-entries skip the emit.
        emitPendingCacheReset(context, state);
        QwpResultBatchBuffer batchBuffer = state.getBatchBuffer();
        ObjList<QwpEgressColumnDef> columnDefs = state.borrowColumnDefs(state.getStreamingColumnCount());
        long requestId = state.getStreamingRequestId();
        // Page-frame path is used when the factory supports it (typical full scans);
        // everything else comes through the RecordCursor path. Both feed the same
        // batchBuffer; the only difference is how we walk rows.
        final boolean isPageFrame = state.isStreamingPageFrame();
        final boolean isPageFrameBackward = isPageFrame && state.isStreamingPageFrameBackward();
        final ResultBatch resultBatch = state.getStreamingResultBatch();
        final RecordCursor cursor = isPageFrame ? null : state.getStreamingCursor();
        final NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
        if (state.hasRowWindowStartPending()) {
            final long skipRows = state.getRowWindowToSkip();
            state.clearRowWindowStartPending();
            skipRowWindowStart(state, cursor, skipRows, state.getRowWindowRemaining());
        }

        while (true) {
            // Test-only: when the global counter is armed, fire a simulated
            // mid-stream transport failure once the streaming sequence has
            // emitted at least the configured number of batches. The compare
            // uses getStreamingBatchSeq() (= the next batch sequence number =
            // count of batches already committed) so the counter reads as
            // "fail after N batches". One-shot: first trigger resets the
            // field to 0 so the subsequent failover reconnect's new stream is
            // unaffected. Production streams leave the counter at 0 and pay
            // a single volatile read per batch.
            int failAfter = DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES;
            if (failAfter > 0 && state.getStreamingBatchSeq() >= failAfter) {
                DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES = 0;
                LOG.info().$("Egress DEBUG_FORCE_TRANSPORT_FAILURE_AFTER_BATCHES triggered [fd=")
                        .$(context.getFd())
                        .$(", requestId=").$(requestId)
                        .$(", batchSeq=").$(state.getStreamingBatchSeq())
                        .$(", rowsEmitted=").$(state.getStreamingRowsEmitted()).I$();
                throw PeerDisconnectedException.INSTANCE;
            }
            // The page-frame path never consults the breaker inside the SQL layer; this
            // between-batch check is the only timeout/disconnect enforcement it gets.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            if (!state.hasStreamingCredit()) {
                LOG.debug().$("Egress streaming credit-suspended [fd=").$(context.getFd())
                        .$(", requestId=").$(requestId)
                        .$(", batchSeq=").$(state.getStreamingBatchSeq())
                        .I$();
                state.markStreamingCreditSuspended();
                state.parkSqlExecutionOwner();
                metrics.markStreamingCreditSuspended();
                return;
            }
            // beginBatch wires the columnDefs + symbol-table source onto the
            // scratch pool. It MUST fire when the buffer is logically empty
            // (no rows left from either a prior partial emit or a mid-fill
            // ResultBatch PENDING pause). Re-running beginBatch would clear
            // the buffered rows and reset the delta-dict watermark.
            final boolean hasBufferedRows = batchBuffer.getRowCount() > 0;
            final boolean isCarryover = state.isPartialEmitCarryover();
            assert !isCarryover || hasBufferedRows;
            // Settle a pending open before reading symbol tables. Keep the result of the first poll,
            // including END for an empty query, drain any carried suffix before polling again, and
            // never poll past a satisfied row window once batch 0 has shipped.
            final boolean shouldPollBatch = !isCarryover && resultBatch != null
                    && (state.getStreamingBatchSeq() == 0 || state.getRowWindowRemaining() > 0);
            boolean batchReady = false;
            if (shouldPollBatch) {
                batchReady = hasBatchRows(resultBatch);
                while (batchReady && state.getRowWindowToSkip() > 0) {
                    final int skipped = (int) Math.min(state.getRowWindowToSkip(), resultBatch.remaining());
                    resultBatch.skip(skipped);
                    state.onRowWindowRowsSkipped(skipped);
                    if (resultBatch.remaining() == 0) {
                        batchReady = hasBatchRows(resultBatch);
                    }
                }
            }
            if (!hasBufferedRows) {
                batchBuffer.beginBatch(columnDefs, state.getStreamingSymbolTableSource(), state.getConnSymbolDict());
            }
            // Effective cap = server MAX clamped against any client preference
            // set during the handshake. Read once per batch so a later config
            // change (e.g. a hypothetical PER-QUERY knob) would not partially
            // apply within the inner loop. Drain a suffix left by partial emit
            // before appending more rows. Scratch positions reset when the
            // suffix is exhausted, so the next iteration can reuse them from 0.
            final HttpRawSocket rawSocket = context.getRawResponseSocket();
            final int bufSize = rawSocket.getBufferSize();
            final int batchCap = state.getMaxBatchRows();
            // The row window of QUERY_FLAG_MAX_ROWS caps the rows taken from the
            // cursor too. Once it is full the loops below take none, so the
            // cursor is never read past the window. Without the flag the window
            // is effectively unbounded. On resume after a mid-fill PENDING pause
            // (!isCarryover && hasBufferedRows), keep filling only up to batchCap.
            final int rowsRequested = isCarryover
                    ? 0
                    : (int) Math.min(Math.max(0, batchCap - batchBuffer.getRowCount()), state.getRowWindowRemaining());
            int rowsToAdd = rowsRequested;
            // Dict ships as one wire unit; cap on wire bytes (heap + per-entry
            // varint headers). 60% leaves room for prelude + schema + table block.
            final int dictBudgetWireBytes = (bufSize * 6) / 10;
            boolean isCursorExhausted;
            boolean dictCapHit = false;
            // The first batch of a query (batch_seq == 0) carries the schema inline;
            // continuation batches carry rows only.
            final boolean isFirstBatch = state.getStreamingBatchSeq() == 0;
            if (isPageFrame) {
                // Slices of at most PAGE_FRAME_SLICE_ROWS rows, with a check of the
                // dictionary size after each.
                PageFrame frame = null;
                while (rowsToAdd > 0 && (frame = state.advanceToPageFrame()) != null) {
                    final long rowsEmitted = state.getStreamingPageFrameRow();
                    final long frameRows = state.getStreamingPageFrameRowHi();
                    final int sliceRows = (int) Math.min(
                            Math.min(rowsToAdd, frameRows - rowsEmitted),
                            QwpEgressProcessorState.PAGE_FRAME_SLICE_ROWS
                    );
                    // A backward frame goes out last row first: the next slice is the
                    // top of the rows it has left, appended in reverse.
                    final long lo = isPageFrameBackward ? frameRows - rowsEmitted - sliceRows : rowsEmitted;
                    if (isPageFrameBackward) {
                        // Where the OS does not read advised pages, advise() reads the next
                        // window of rows itself and waits for storage, and a batch can take
                        // several such reads: check the breaker, for the query timeout, a
                        // cancelled query and a dropped connection, before each slice, so the
                        // stream stops between windows, not at the end of the batch.
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        // Readahead only follows forward access: have this slice and the rows
                        // below it on their way into memory before the walk down reads them.
                        // The first batch goes out as soon as its own rows are in memory, so it
                        // tells the read-ahead the lowest row of the frame it can take; later
                        // batches let windows span batches, which reads in larger requests.
                        final long batchLo = isFirstBatch ? Math.max(0, lo + sliceRows - rowsToAdd) : 0;
                        metrics.markReadAhead(state.getBackwardReadAhead().advise(lo, batchLo, circuitBreaker));
                        batchBuffer.appendPageFrameBackward(frame, state.getStreamingPageFrameMemoryRecord(), lo, lo + sliceRows);
                    } else {
                        batchBuffer.appendPageFrame(frame, state.getStreamingPageFrameMemoryRecord(), lo, lo + sliceRows);
                    }
                    state.consumePageFrameRows(sliceRows);
                    rowsToAdd -= sliceRows;
                    if (batchBuffer.currentBatchDeltaWireBytes() > dictBudgetWireBytes) {
                        dictCapHit = true;
                        break;
                    }
                }
                isCursorExhausted = rowsToAdd > 0 && frame == null;
                state.onRowWindowRowsAppended(rowsRequested - rowsToAdd);
            } else if (resultBatch != null) {
                while (batchReady && rowsToAdd > 0) {
                    final int rows = Math.min(rowsToAdd, resultBatch.remaining());
                    final int appended = batchBuffer.appendBatch(resultBatch, rows, dictBudgetWireBytes);
                    rowsToAdd -= appended;
                    // Account for appended rows before hasBatchRows() can park on PENDING,
                    // so resuming mid-fill does not double-budget the row window.
                    state.onRowWindowRowsAppended(appended);
                    dictCapHit = batchBuffer.currentBatchDeltaWireBytes() > dictBudgetWireBytes;
                    if (dictCapHit) {
                        break;
                    }
                    batchReady = rowsToAdd > 0 && hasBatchRows(resultBatch);
                }
                isCursorExhausted = !dictCapHit && shouldPollBatch && (rowsToAdd > 0 || (rowsRequested == 0 && !batchReady));
            } else {
                boolean hasMore = true;
                while (rowsToAdd > 0 && (hasMore = cursor.hasNext())) {
                    batchBuffer.appendRow(cursor.getRecord());
                    rowsToAdd--;
                    if (batchBuffer.currentBatchDeltaWireBytes() > dictBudgetWireBytes) {
                        dictCapHit = true;
                        break;
                    }
                }
                isCursorExhausted = !hasMore;
                state.onRowWindowRowsAppended(rowsRequested - rowsToAdd);
            }
            // The stream ends when the cursor runs dry or the row window fills
            // up, whichever comes first.
            final boolean isStreamComplete = isCursorExhausted || state.getRowWindowRemaining() == 0;
            if (isStreamComplete && state.isRowCountPending()) {
                // Count before the last frames go out: RESULT_END carries the
                // count. When the window ended first, this reads the rest of
                // the cursor, so a failure here ends the query with QUERY_ERROR
                // through the same rollback as a failed batch.
                state.computeQueryRowCount(isCursorExhausted, circuitBreaker);
            }
            int rowsBuffered = batchBuffer.getRowCount();
            // Empty trailing batch AND we've already shipped at least one RESULT_BATCH on
            // this query -- skip straight to RESULT_END. The getStreamingBatchSeq() > 0
            // guard is load-bearing: without it, an empty cursor would take this shortcut
            // on the very first iteration and ship zero RESULT_BATCH frames, violating
            // spec section 7 (every query response carries the schema in batch 0).
            if (rowsBuffered == 0 && state.getStreamingBatchSeq() > 0) {
                long finalSeq = state.getStreamingBatchSeq() - 1;
                long totalRows = state.getStreamingRowsEmitted();
                state.completeStreaming();
                sendResultEnd(context, state, requestId, finalSeq, totalRows);
                return;
            }
            // Test-only: fire a synthetic internal error after this batch has
            // been assembled (addEntry calls committed to connSymbolDict) but
            // before any of its bytes reach the wire. Only fires after at
            // least one prior batch has committed, so the thrown exception
            // lands in the resumeSend / handleCredit Throwable catch rather
            // than the first-pass catch in handleQueryRequest. One-shot: the
            // first trigger resets the field to 0.
            if (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME > 0 && state.getStreamingBatchSeq() > 0) {
                DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME = 0;
                throw CairoException.critical(0)
                        .put("synthetic internal error on resume (DEBUG_FORCE_INTERNAL_ERROR_ON_RESUME)");
            }
            // Compute-first dispatch: ask the buffer how big a full emit would
            // be. If it fits, ship everything in one frame (happy path,
            // byte-identical to today). If not, binary-search the largest
            // emittable prefix and ship that; the suffix stays in the buffer
            // for the next loop iteration.
            int preludeBytes = 1 + 8 + QwpVarint.encodedLength(state.getStreamingBatchSeq());
            int deltaBytes = batchBuffer.computeDeltaSize();
            long budget = (long) bufSize
                    - QwpEgressFrameWriter.WS_HEADER_RESERVATION
                    - QwpConstants.HEADER_SIZE
                    - preludeBytes
                    - deltaBytes;
            int rowsToShip;
            boolean isPartialEmit;
            int fullSize = batchBuffer.computeTableBlockSize(rowsBuffered, isFirstBatch);
            if (fullSize <= budget) {
                rowsToShip = rowsBuffered;
                isPartialEmit = false;
            } else {
                int k = batchBuffer.findLargestEmittablePrefix(budget, isFirstBatch);
                if (k <= 0) {
                    throw QwpRowExceedsBufferException.instance(
                            batchBuffer.getColumnCount(), bufSize, rowsBuffered, k == -1);
                }
                rowsToShip = k;
                isPartialEmit = true;
            }
            if (dictCapHit || isPartialEmit) {
                metrics.markBatchOverflowSplit();
            }
            // Advance the streaming sequence BEFORE the network send. HttpRawSocket.send commits
            // bytes to the response sink (buffer.onWrite) before flushSingle() -- which is what
            // throws PeerIsSlowToReadException. The parked bytes are delivered to the client by
            // resumeResponseSend, so from the client's perspective the batch IS sent. If we
            // advanced the sequence after the throw, resume would re-emit the next batch with
            // the same seq number, producing two batches labelled seq=N with different rows.
            long currentSeq = state.getStreamingBatchSeq();
            state.onStreamingBatchSent(rowsToShip);
            if (isStreamComplete && !isPartialEmit) {
                // Last batch on this cursor and everything fits. Compose
                // RESULT_BATCH + RESULT_END into the send buffer and hand both
                // frames to the kernel in a single rawSocket.send() call.
                // Partial-emit iterations cannot take this shortcut because
                // the suffix still has to ship in a later iteration.
                long totalRows = state.getStreamingRowsEmitted();
                // sendResultBatchAndEnd ends streaming and caches the factory for the
                // next query with this SQL text.
                state.setPartialEmitCarryover(false);
                sendResultBatchAndEnd(context, state, requestId, currentSeq,
                        batchBuffer, isFirstBatch, totalRows, rowsToShip);
                return;
            }
            // Commit carryover state before sendResultBatch can park on PISR.
            state.setPartialEmitCarryover(isPartialEmit);
            sendResultBatch(context, state, requestId, currentSeq, batchBuffer,
                    isFirstBatch, rowsToShip);
            // Credit debit, metric update and advanceStartRow
            // all live inside the send functions so they commit before any
            // PeerIsSlowToReadException thrown by sendFrame.
        }
    }

    // Per-connection holder for the byte count of a 4xx upgrade rejection
    // deferred from onHeadersReady to onRequestComplete. Lazily allocated;
    // only connections that actually trigger a reject pay the single-object
    // cost.
    //
    // Implements Mutable so LocalValueMap.clear() (invoked by
    // HttpConnectionContext.reset() on every request boundary AND
    // HttpConnectionContext.clear() on pool-return via super.clear()) resets
    // pendingBytes to 0. Without this, a PeerDisconnectedException thrown by
    // the staged send in onRequestComplete (which skips the
    // pendingBytes = 0 reset) would leave a stale value on the context; the
    // next pool reuse of that context would land a legitimate upgrade on a
    // tracker whose pendingBytes > 0 still drives the reject branch and
    // throws HttpException instead of finalising the 101 handshake. Mirrors
    // the same construct in QwpWebSocketUpgradeProcessor.
    private static final class RejectFlushTracker implements Mutable {
        int pendingBytes;

        @Override
        public void clear() {
            pendingBytes = 0;
        }
    }
}
