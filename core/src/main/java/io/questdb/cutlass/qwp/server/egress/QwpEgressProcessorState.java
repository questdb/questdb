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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cutlass.http.ConnectionAware;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressConnSymbolDict;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionOwner;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SCSequence;
import io.questdb.std.AssociativeCache;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Zstd;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-connection state for QWP egress (query results) processing.
 * <p>
 * Holds the reusable scratch objects for the per-connection processing loop:
 * inbound decoder, outbound result-batch accumulator, schema registry, bind
 * variable service, and column-definition pool. Each is allocated once and
 * reused across queries on the same connection.
 */
public class QwpEgressProcessorState implements QuietCloseable, ConnectionAware {

    /**
     * Most rows a page-frame stream copies into the batch at a time, so that it
     * can check the batch's SYMBOL dictionary size between slices. A backward
     * stream also reads ahead and checks the circuit breaker before each slice.
     */
    public static final int PAGE_FRAME_SLICE_ROWS = 1_024;
    private static final Log LOG = LogFactory.getLog(QwpEgressProcessorState.class);
    // Test-only default overrides for the CACHE_RESET soft caps. Set these
    // before opening a connection so every new {@link QwpEgressProcessorState}
    // picks them up in its constructor; set back to {@code -1} at the end of
    // the test to restore production defaults for subsequent tests in the same
    // JVM. Production code never touches these.
    @TestOnly
    public static volatile int defaultMaxDictEntriesOverrideForTest = -1;
    @TestOnly
    public static volatile int defaultMaxDictHeapBytesOverrideForTest = -1;
    // Reads the frames of a backward stream ahead of the walk down; bound in beginStreamingPageFrame.
    private final QwpBackwardReadAhead backwardReadAhead;
    private final QwpResultBatchBuffer batchBuffer = new QwpResultBatchBuffer();
    private final BindVariableServiceImpl bindVariableService;
    private final CairoConfiguration cairoConfiguration;
    // Hears the client cancel a query that holds the connection: see QwpEgressCancelProbe.
    private final QwpEgressCancelProbe cancelProbe = new QwpEgressCancelProbe();
    private final ObjList<QwpEgressColumnDef> columnDefsPool = new ObjList<>();
    // Connection-scoped SYMBOL dictionary shared across all queries on this connection.
    // Holds the concatenated UTF-8 bytes of every unique symbol value and a parallel
    // end-offsets array; the entry index doubles as the wire-level conn-id. Per-column
    // native-key -> conn-id maps live on each {@code QwpColumnScratch} so the per-row
    // hot path does a single int probe (no Utf8 hashing / equality). Grows but never
    // shrinks; freed on connection close.
    private final QwpEgressConnSymbolDict connSymbolDict = new QwpEgressConnSymbolDict();
    private final QwpEgressRequestDecoder decoder = new QwpEgressRequestDecoder();
    // Reused consumer sequence handed to CompiledQuery.execute for async ALTER /
    // DDL operations. Subscribed to the engine's message bus on first use;
    // cleared between queries (the sequence object itself is reused).
    private final SCSequence eventSubSequence = new SCSequence();
    // Measures the QUERY_FLAG_STATS durations. The egress processor passes the
    // HTTP clock, the one /exec times its queries with.
    private final NanosecondClock nanosecondClock;
    // The service account the connection opened as, which the qdbServiceAccount
    // cookie of its upgrade assumed; empty when it opened as its principal. Set
    // by of(), cleared by clear().
    private final StringSink openingServiceAccount = new StringSink();
    // The service account the current request runs as, once recordQueryServiceAccount()
    // has recorded it; see getQueryServiceAccount().
    private final StringSink queryServiceAccount = new StringSink();
    // Receives the rows calculateSize() counts past the end of a row window.
    private final RecordCursor.Counter rowCounter = new RecordCursor.Counter();
    /**
     * Remaining send-ahead credit in bytes, under byte-based flow control.
     * <p>
     * {@code AtomicLong} rather than {@code volatile long}: {@link #addStreamingCredit}
     * performs a saturating add and {@link #consumeStreamingCredit} performs a
     * subtract, both read-modify-write sequences. Today's single-op-per-fd
     * dispatcher serialises the two callers (CREDIT handler on the read side,
     * streamResults on the write side), so a plain volatile would happen to be
     * safe; the Phase-2 plan to register READ + WRITE on the same fd during
     * streaming turns both sites into true data races. The atomic makes the
     * fix durable regardless of which dispatcher variant is active.
     */
    private final SqlExecutionOwner sqlExecutionOwner = new SqlExecutionOwner();
    private final AtomicLong streamingCreditRemaining = new AtomicLong();
    // Compression negotiated at handshake time. codec == COMPRESSION_NONE (default)
    // sends RESULT_BATCH bytes raw; COMPRESSION_ZSTD compresses the region after
    // the prelude with the zstd level the client requested (clamped server-side).
    // The native CCtx handle is allocated lazily on the first batch we compress
    // and reused across every batch on the connection; freed in close().
    private byte compressionCodec = QwpConstants.COMPRESSION_NONE;
    private byte compressionLevel;
    private long fd = -1;
    /**
     * True between {@code onHeadersReady} (which writes the 101 response bytes
     * into the raw-socket buffer) and {@code resumeSend}'s flush + protocol
     * switch. While true, {@code onRequestComplete} / {@code resumeSend} are
     * responsible for committing the bytes and calling {@code switchProtocol}.
     * Handles the case where {@code rawSocket.send} parks mid-write on a
     * fragmented send buffer.
     */
    private boolean handshakeFlushPending;
    /**
     * True when the current query carried a per-query timeout
     * ({@code QwpEgressMsgKind#QUERY_FLAG_TIMEOUT}). Such a client understands
     * {@code STATUS_QUERY_TIMEOUT}, so the processor reports a timeout of its
     * query with that status rather than {@code STATUS_LIMIT_EXCEEDED}.
     * {@code handleQueryRequest} sets it per {@code QUERY_REQUEST}, and it lasts
     * until the next one, so the error paths of a streaming continuation
     * ({@code resumeSend}, a {@code CREDIT} resume) still see it.
     */
    private boolean hasQueryTimeout;
    // Whether the current query's filter is JIT-compiled, for QUERY_FLAG_STATS.
    // Kept and cleared with the per-query details below.
    private boolean isQueryJitCompiled;
    // Whether the current request has recorded queryServiceAccount.
    private boolean isQueryServiceAccountRecorded;
    // True while a page-frame stream reads its frames backward; see beginStreamingPageFrame.
    private boolean isStreamingPageFrameBackward;
    // whether the active stream carries the answer of a pseudo-SELECT, see isStreamingPseudoSelect()
    private boolean isStreamingPseudoSelect;
    // Effective per-batch row cap for this connection: the minimum of the
    // server's hard cap ({@code QwpEgressUpgradeProcessor.MAX_ROWS_PER_BATCH})
    // and any client-requested limit sent via {@code X-QWP-Max-Batch-Rows} or
    // browser URL negotiation at handshake time. Defaults to the server's cap.
    // Set once per handshake from {@link #setMaxBatchRows}; read on every
    // iteration of the streamResults emit loop.
    private int maxBatchRows;
    // Soft-cap overrides for the CACHE_RESET mechanism. -1 means "use the
    // QwpConstants default"; any non-negative value wins. Exposed so tests can
    // trigger resets deterministically at small row / entry counts; production
    // callers never set these.
    private int maxDictEntriesOverride;
    private int maxDictHeapBytesOverride;
    private byte negotiatedVersion = QwpConstants.VERSION;
    // Page-frame iteration scaffolding. Allocated lazily on first page-frame query and
    // reused across queries on the same connection; per-query binding happens in
    // beginStreamingPageFrame. endStreaming abandons every per-query binding and releases
    // decoded resources, but keeps these reusable wrapper objects alive.
    private PageFrameAddressCache pageFrameAddressCache;
    private PageFrameMemoryPool pageFrameMemoryPool;
    private PageFrameMemoryRecord pageFrameMemoryRecord;
    /**
     * Cache-reset bitmask the upcoming query applies locally on the server
     * but has NOT yet emitted on the wire. Set by
     * {@code applyCacheResetForUpcomingQuery} in handleQueryRequest before
     * the cursor is opened; consumed by {@code emitPendingCacheReset} at
     * the top of streamResults, after {@code state.beginStreaming} has
     * flipped {@code streamingActive=true}.
     * <p>
     * Splitting "apply locally" from "emit on the wire" lets the wire-send
     * sit inside a streaming-active region. If the send parks on
     * {@code PeerIsSlowToReadException} under a small send fragmentation
     * cap, {@code resumeSend} can re-enter {@code streamResults} and the
     * query continues; emitting from {@code handleQueryRequest} (the
     * earlier shape) abandoned the query because {@code resumeSend} saw
     * {@code streamingActive=false} and returned.
     */
    private byte pendingCacheResetMask;
    /**
     * True between a CLOSE-frame send that parked on
     * {@code PeerIsSlowToReadException} (either the {@code handleClose} echo
     * or a {@code sendFatalClose} diagnostic) and the {@code resumeSend} that
     * finishes flushing the residual bytes. While true, {@code resumeSend}
     * runs {@code gracefulCloseAndDisconnect} after the deferred flush
     * completes, instead of attempting to continue streaming.
     * <p>
     * Without this flag, the catch-and-swallow pattern that used to live in
     * {@code handleClose} / {@code sendFatalClose} tore the connection down
     * before the rest of the CLOSE frame left the box, so the client saw EOF
     * mid-frame and reported "peer disconnect" instead of the close code we
     * promised.
     */
    private boolean pendingDisconnectAfterFlush;
    /**
     * Byte count of the WebSocket 101 handshake response written by
     * {@code onHeadersReady} but not yet committed. {@code onRequestComplete}
     * issues the {@code rawSocket.send(pendingHandshakeBytes)} -- PISR from
     * that path is legal (unlike in {@code onHeadersReady}) and lets the
     * framework park + resume the remainder properly.
     */
    private int pendingHandshakeBytes;
    // Per-query details: the query_flags of the request being served, the row
    // window, and what QUERY_FLAG_STATS, QUERY_FLAG_COUNT_ROWS and
    // QUERY_FLAG_DESIGNATED_TIMESTAMP report. Reset by beginQuery() when a
    // QUERY_REQUEST is accepted, and kept past endStreaming(), because the
    // terminator frames are written after the cursor is released. Cleared with
    // the connection.
    private long queryClientWaitNanos;
    // Start of the open client-wait interval, -1 when the query is not parked.
    private long queryClientWaitStartNanos = -1;
    private long queryCompileNanos;
    private long queryCountNanos;
    // Index of the result's designated timestamp column.
    private int queryDesignatedTimestamp = QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP;
    private long queryFlags;
    // Rows in the whole result set, -1 until counted.
    private long queryRowCount = -1;
    private long queryStartNanos;
    private int recvBufferLen;
    // Offset of the first recv-buffer byte the frame loop has yet to process. The frames before it are
    // unmasked and handled. Zero outside the frame loop, which compacts the buffer when it returns.
    private int recvBufferPos;
    // Rows the stream has taken from the cursor, into the batch buffer.
    private long rowWindowAppended;
    // Rows the stream may still take from the cursor before the row window
    // ends: max_rows minus rowWindowAppended.
    private long rowWindowRemaining = Long.MAX_VALUE;
    // Rows skipped at the start of the result set.
    private long rowWindowSkipped;
    private SecurityContext securityContext;
    private @Nullable String sessionResourceGroup;
    /**
     * Streaming-state for an in-flight query. Populated when the query starts; cleared
     * (and resources freed) on completion, error, or disconnect. Lets the upgrade
     * processor's {@code resumeSend} continue iteration from the cursor's current
     * position after a {@code PeerIsSlowToReadException} parks the connection.
     * <p>
     * {@code volatile} because CANCEL / CREDIT handling on the read side and
     * streamResults on the write side observe this flag across workers. Today
     * per-fd events serialise through the IO dispatcher (one registered op at
     * a time), but the Phase-2 plan to register for both READ and WRITE during
     * streaming would expose a true data race on plain fields.
     */
    private volatile boolean streamingActive;
    private long streamingBatchSeq;
    // Set by {@link #onStreamingBatchSent} and consumed by
    // {@link #consumeBatchSeqCommit} at the top of
    // {@link QwpEgressUpgradeProcessor}'s {@code sendResultBatch}.
    // Encodes the invariant "seq was incremented before the send committed bytes
    // to the response sink". Violating it (e.g. by calling sendResultBatch without
    // first calling onStreamingBatchSent) produces duplicate seq=N batches if the
    // first send parks mid-flight -- silent data corruption from the client's view.
    private boolean streamingBatchSeqCommitted;
    /**
     * Set when a CANCEL frame arriving on this connection targets the in-flight
     * streaming query's {@code requestId}. {@code streamResults} reads the flag
     * between batches and aborts with {@code STATUS_CANCELLED} when true.
     * Cleared on {@code beginStreaming}/{@code beginStreamingPageFrame} so a
     * stale cancel can't kill the next query.
     * <p>
     * {@code volatile}: see the note on {@link #streamingActive}.
     */
    private volatile boolean streamingCancelRequested;
    private int streamingColumnCount;
    /**
     * Credit-flow state for the in-flight query.
     * <p>
     * {@code initialCredit} captures the value the client advertised in
     * QUERY_REQUEST. Zero means "unbounded" (the Phase-1 default -- no credit
     * checking at all). A positive value puts the stream under byte-based flow
     * control: the server tracks {@code creditRemaining} (in bytes of egress
     * payload), refuses to start a new batch when it hits zero, and parks the
     * stream until a CREDIT frame replenishes it. The one row that a
     * pseudo-SELECT answers with never waits, see
     * {@link #isStreamingPseudoSelect()}.
     */
    private long streamingCreditInitial;
    /**
     * True when {@code streamResults} returned early because credit is exhausted.
     * The state is still "active"; an inbound CREDIT frame will replenish the
     * budget and re-enter {@code streamResults} to continue.
     * <p>
     * {@code volatile}: see the note on {@link #streamingActive}.
     */
    private volatile boolean streamingCreditSuspended;
    // PageFrame streaming state. streamingPageFrameCursor is the per-query cursor
    // (freed on endStreaming). streamingPageFrameIndex counts frames consumed since
    // the query started - used to key PageFrameAddressCache entries. row/rowHi track
    // the iteration position inside the current frame: row counts the rows already
    // emitted from it, rowHi is its row count; when row == rowHi we advance to the
    // next frame or finish. A forward scan emits a frame's rows from its first row
    // up, a backward scan from its last row down, so row counts from that end.
    // The currently-loaded page frame. Kept around across batch boundaries so
    // callers can emit column-at-a-time over the rows it has left. Cleared on
    // {@link #endStreaming}.
    private PageFrame streamingCurrentPageFrame;
    private RecordCursor streamingCursor;
    private RecordCursorFactory streamingFactory;
    private PageFrameCursor streamingPageFrameCursor;
    private int streamingPageFrameIndex;
    private long streamingPageFrameRow;
    private long streamingPageFrameRowHi;
    private boolean streamingFactoryCacheable;
    /**
     * {@code volatile}: the CANCEL handler compares the current request id
     * against the incoming target; see the note on {@link #streamingActive}.
     */
    private volatile long streamingRequestId;
    /**
     * Total rows emitted for the in-flight query across all batches. Reported to the
     * client in {@code RESULT_END.total_rows} so application code can verify the
     * server's view of the full result matches the row count it observed.
     */
    private long streamingRowsEmitted;
    /**
     * Immutable copy of the SQL text that produced the current streaming factory.
     * Captured at {@code beginStreaming*} time and used on the success path to
     * put the factory back into the compile cache. Must be a stable String (not a
     * reference into a reusable decoder sink) because it lives across
     * {@code PeerIsSlowToReadException} parks where the decoder buffer may be
     * repurposed before the re-entered {@code streamResults} in
     * {@link QwpEgressUpgradeProcessor} reaches the cache-put site.
     */
    private String streamingSqlText;
    private boolean wsHandshakeSent;
    // Native ZSTD_CCtx handle (pointer from Zstd.createCCtx). 0 means not yet
    // allocated. Lives across queries on the same connection because the
    // compression codec + level are fixed at handshake time.
    private long zstdCCtx;
    // Growable native scratch buffer that holds compressed bytes between the
    // call to Zstd.compress and the memcpy back into the rawSocket buffer. The
    // uncompressed payload stays in the rawSocket buffer; only the compressed
    // output lands here. Sized on demand in zstdCompressScratch().
    private long zstdCompressScratchAddr;
    private int zstdCompressScratchCapacity;

    public QwpEgressProcessorState(CairoConfiguration cairoConfiguration) {
        this(cairoConfiguration, cairoConfiguration.getNanosecondClock());
    }

    public QwpEgressProcessorState(CairoConfiguration cairoConfiguration, NanosecondClock nanosecondClock) {
        this.cairoConfiguration = cairoConfiguration;
        this.nanosecondClock = nanosecondClock;
        this.backwardReadAhead = new QwpBackwardReadAhead(cairoConfiguration.getFilesFacade());
        this.bindVariableService = new BindVariableServiceImpl(cairoConfiguration);
        // Pick up any test-only default overrides active at construction time
        // so tests that need tiny soft caps don't have to reach into every
        // per-connection state instance.
        this.maxDictEntriesOverride = defaultMaxDictEntriesOverrideForTest;
        this.maxDictHeapBytesOverride = defaultMaxDictHeapBytesOverrideForTest;
    }

    /**
     * Adds the time one compilation of the current query took. A query that
     * recompiles after a stale plan pays for every compilation.
     */
    public void addQueryCompileNanos(long nanos) {
        queryCompileNanos += nanos;
    }

    /**
     * Adds the given number of bytes to the remaining credit. Called from the
     * CREDIT frame handler. Saturates at {@code Long.MAX_VALUE} to avoid
     * overflow on pathological clients. {@code bytes} must be non-negative;
     * negative inputs are rejected as a no-op rather than silently clamped to
     * {@code Long.MAX_VALUE} (which the bare {@code sum < prev} guard would
     * have done because the comparison can't distinguish signed overflow from
     * a negative addend).
     */
    public void addStreamingCredit(long bytes) {
        if (bytes <= 0L) {
            // Caller (handleCredit) already filters this from the wire path,
            // but the contract is enforced here so any future internal caller
            // can't silently grant infinite credit by passing a negative.
            return;
        }
        // CAS loop so the saturating add stays atomic against a concurrent
        // consumeStreamingCredit from the streamResults path. With bytes > 0,
        // sum < prev fires only on signed overflow.
        while (true) {
            long prev = streamingCreditRemaining.get();
            long sum = prev + bytes;
            long next = sum < prev ? Long.MAX_VALUE : sum;
            if (streamingCreditRemaining.compareAndSet(prev, next)) {
                return;
            }
        }
    }

    /**
     * Advances to a page frame that has rows available. Returns the current
     * frame if it still has unconsumed rows, or pulls the next frame from the
     * cursor and returns it. Returns {@code null} when the cursor is drained.
     * <p>
     * After a non-null return, callers may read {@link #getStreamingPageFrameRow}
     * (rows emitted from the frame so far) and {@link #getStreamingPageFrameRowHi}
     * (its row count) and call {@link #consumePageFrameRows} after emitting rows.
     * The unconsumed rows are {@code [row, rowHi)} of the frame on a forward scan
     * and {@code [0, rowHi - row)} on a backward one, see
     * {@link #isStreamingPageFrameBackward}.
     * <p>
     * Used by the columnar emit path in
     * {@link io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer#appendPageFrame}.
     */
    public PageFrame advanceToPageFrame() {
        // Skip zero-row frames (iteratively, to keep the stack bounded).
        while (streamingPageFrameRow >= streamingPageFrameRowHi) {
            if (streamingPageFrameIndex > 0) {
                // Every row of the frames returned so far sits in a batch, which copied it,
                // and the stream never goes back to them, so the cursor may free their
                // memory before it builds the next frame.
                streamingPageFrameCursor.releaseConsumedFrames();
            }
            PageFrame frame = streamingPageFrameCursor.next();
            if (frame == null) {
                streamingCurrentPageFrame = null;
                return null;
            }
            pageFrameAddressCache.add(streamingPageFrameIndex, frame);
            // Stream the decoded rows: an inexact frame holds fewer rows than its declared span.
            streamingPageFrameRowHi = pageFrameMemoryPool.navigateToAndCount(streamingPageFrameIndex, pageFrameMemoryRecord);
            streamingCurrentPageFrame = frame;
            streamingPageFrameRow = 0;
            streamingPageFrameIndex++;
            if (isStreamingPageFrameBackward) {
                backwardReadAhead.ofFrame(frame, streamingPageFrameRowHi);
            }
        }
        return streamingCurrentPageFrame;
    }

    /**
     * Clears the connection-scoped caches indicated by {@code resetMask}
     * (currently only {@link QwpEgressMsgKind#RESET_MASK_DICT}). Caller must
     * have emitted a {@code CACHE_RESET} frame carrying the same mask before
     * calling this, so the client's view of the caches stays in lockstep with
     * the server's.
     * <p>
     * The dict bit also clears every per-column scratch's native-key to
     * conn-id cache via {@link QwpResultBatchBuffer#clearConnKeyMaps()} --
     * without that, a cached key would resolve to an id the reset dict has
     * already dropped, and the next batch's row payload would reference an id
     * the client was never taught.
     */
    public void applyCacheReset(byte resetMask) {
        if ((resetMask & QwpEgressMsgKind.RESET_MASK_DICT) != 0) {
            connSymbolDict.clear();
            batchBuffer.clearConnKeyMaps();
        }
    }

    /**
     * Starts the per-query details of a newly accepted {@code QUERY_REQUEST}:
     * starts its execution clock and drops the previous query's flags, row
     * window, statistics and row count. Must not run for a request that is
     * rejected while another query streams: that query still needs its own.
     */
    public void beginQuery() {
        clearQueryDetails();
        queryStartNanos = nanosecondClock.getTicks();
    }

    public void beginSqlExecutionOwner(
            CharSequence query,
            SqlExecutionContext executionContext,
            short compiledQueryType
    ) {
        sqlExecutionOwner.begin(query, executionContext, compiledQueryType);
    }

    public void beginStreaming(
            long requestId,
            RecordCursorFactory factory,
            RecordCursor cursor,
            int columnCount,
            long initialCredit,
            CharSequence sqlText,
            short compiledQueryType,
            boolean queryCacheable
    ) {
        // Defence in depth: if a caller forgets to check isStreamingActive(), free the
        // previous factory/cursor before overwriting. The primary gate lives in
        // QwpEgressUpgradeProcessor.handleQueryRequest, but this second line prevents
        // a native-resource leak if the gate is ever bypassed.
        if (streamingActive) {
            endStreaming();
        }
        this.streamingRequestId = requestId;
        this.streamingFactory = factory;
        this.streamingCursor = cursor;
        this.streamingColumnCount = columnCount;
        this.streamingBatchSeq = 0;
        this.streamingBatchSeqCommitted = false;
        this.streamingCancelRequested = false;
        this.streamingCreditInitial = initialCredit;
        this.streamingCreditRemaining.set(initialCredit);
        this.streamingCreditSuspended = false;
        this.streamingRowsEmitted = 0;
        this.streamingFactoryCacheable = compiledQueryType == CompiledQuery.SELECT && queryCacheable;
        this.isStreamingPseudoSelect = compiledQueryType == CompiledQuery.PSEUDO_SELECT;
        this.streamingSqlText = sqlText != null ? Chars.toString(sqlText) : null;
        this.streamingActive = true;
        // Native symbol keys are per-cursor: clear the per-column native-key -> conn-id
        // caches so a stale mapping from the previous query can't resurface as a
        // wrong conn-id being emitted on the wire.
        batchBuffer.resetForNewQuery();
    }

    /**
     * Starts a streaming query whose row iteration will run through a
     * {@link PageFrameCursor}. Lazily allocates the per-connection page-frame
     * scaffolding ({@link PageFrameAddressCache}, {@link PageFrameMemoryPool},
     * {@link PageFrameMemoryRecord}) on first call and rebinds them to the new
     * query. The cursor is owned by the state from this point on and is freed by
     * {@link #endStreaming}.
     * <p>
     * The factory's page frames must carry their column data, see
     * {@link RecordCursorFactory#producesMaterializedPageFrames()}: the columnar emit
     * path reads the frames' page addresses directly.
     * <p>
     * {@code isBackward} tells the state that {@code pageFrameCursor} scans
     * backward: it hands out frames newest first, and the stream must emit each
     * frame's rows from its last row down.
     */
    public void beginStreamingPageFrame(
            long requestId,
            RecordCursorFactory factory,
            PageFrameCursor pageFrameCursor,
            boolean isBackward,
            @Nullable MemoryTracker memoryTracker,
            int columnCount,
            long initialCredit,
            CharSequence sqlText,
            short compiledQueryType,
            boolean queryCacheable
    ) {
        assert factory.producesMaterializedPageFrames() : "page-frame streaming over metadata-only page frames";
        if (streamingActive) {
            endStreaming();
        }
        if (pageFrameAddressCache == null) {
            pageFrameAddressCache = new PageFrameAddressCache();
            pageFrameMemoryPool = new PageFrameMemoryPool(cairoConfiguration, 0L);
            pageFrameMemoryRecord = new PageFrameMemoryRecord();
        }
        pageFrameAddressCache.of(factory.getMetadata(), pageFrameCursor);
        pageFrameMemoryPool.setMemoryTracker(memoryTracker);
        pageFrameMemoryPool.of(pageFrameAddressCache);
        pageFrameMemoryRecord.of(pageFrameCursor);
        this.streamingRequestId = requestId;
        this.streamingFactory = factory;
        this.streamingPageFrameCursor = pageFrameCursor;
        this.streamingColumnCount = columnCount;
        this.streamingBatchSeq = 0;
        this.streamingBatchSeqCommitted = false;
        this.streamingCancelRequested = false;
        this.streamingCreditInitial = initialCredit;
        this.streamingCreditRemaining.set(initialCredit);
        this.streamingCreditSuspended = false;
        this.streamingRowsEmitted = 0;
        this.streamingFactoryCacheable = compiledQueryType == CompiledQuery.SELECT && queryCacheable;
        this.streamingPageFrameIndex = 0;
        this.streamingPageFrameRow = 0;
        this.streamingPageFrameRowHi = 0;
        this.isStreamingPageFrameBackward = isBackward;
        if (isBackward) {
            backwardReadAhead.of(factory.getMetadata());
        } else {
            backwardReadAhead.clear();
        }
        this.streamingSqlText = sqlText != null ? Chars.toString(sqlText) : null;
        this.streamingActive = true;
        batchBuffer.resetForNewQuery();
    }

    /**
     * Returns (or extends+returns) a column-definition slot. The pool grows to at
     * least {@code requiredSize}; caller re-populates each slot via {@link QwpEgressColumnDef#of}.
     */
    public ObjList<QwpEgressColumnDef> borrowColumnDefs(int requiredSize) {
        int currentPos = columnDefsPool.size();
        if (requiredSize > currentPos) {
            columnDefsPool.setPos(requiredSize);
            for (int i = currentPos; i < requiredSize; i++) {
                if (columnDefsPool.getQuick(i) == null) {
                    columnDefsPool.setQuick(i, new QwpEgressColumnDef());
                }
            }
        } else {
            columnDefsPool.setPos(requiredSize);
        }
        return columnDefsPool;
    }

    public void clear() {
        endStreaming();
        recvBufferLen = 0;
        recvBufferPos = 0;
        wsHandshakeSent = false;
        handshakeFlushPending = false;
        hasQueryTimeout = false;
        pendingCacheResetMask = 0;
        pendingDisconnectAfterFlush = false;
        pendingHandshakeBytes = 0;
        fd = -1;
        securityContext = null;
        openingServiceAccount.clear();
        sessionResourceGroup = null;
        negotiatedVersion = QwpConstants.VERSION;
        maxBatchRows = 0;  // reset to "unset"; will be set per-connection in onHeadersReady
        batchBuffer.reset();
        bindVariableService.clear();
        clearQueryDetails();
        // Connection dropped/reset -- client cannot reuse the delta dict on a
        // new connection so we discard it too. On a clean close() this is idempotent.
        connSymbolDict.clear();
        // Compression is renegotiated on every handshake, so drop the CCtx
        // now even if the next connection happens to pick the same level.
        compressionCodec = QwpConstants.COMPRESSION_NONE;
        compressionLevel = 0;
        if (zstdCCtx != 0) {
            Zstd.freeCCtx(zstdCCtx);
            zstdCCtx = 0;
        }
    }

    public void clearStreamingCreditSuspended() {
        streamingCreditSuspended = false;
    }

    @Override
    public void close() {
        clear();
        Misc.free(batchBuffer);
        Misc.free(connSymbolDict);
        pageFrameMemoryRecord = Misc.free(pageFrameMemoryRecord);
        pageFrameMemoryPool = Misc.free(pageFrameMemoryPool);
        pageFrameAddressCache = Misc.free(pageFrameAddressCache);
        if (zstdCompressScratchAddr != 0) {
            Unsafe.free(zstdCompressScratchAddr, zstdCompressScratchCapacity, MemoryTag.NATIVE_DEFAULT);
            zstdCompressScratchAddr = 0;
            zstdCompressScratchCapacity = 0;
        }
    }

    /**
     * Returns which connection-scoped caches have outgrown their soft caps and
     * should be flushed via a {@code CACHE_RESET} frame. Currently only
     * {@link QwpEgressMsgKind#RESET_MASK_DICT}, set when the SYMBOL dict exceeds
     * {@link QwpConstants#DEFAULT_MAX_EGRESS_DICT_ENTRIES} or
     * {@link QwpConstants#DEFAULT_MAX_EGRESS_DICT_HEAP_BYTES}. Zero means no
     * cache is over cap.
     * <p>
     * Bounds apply per connection. The caller -- typically {@code
     * QwpEgressUpgradeProcessor} at a query boundary -- decides when it is
     * safe to emit the frame; this method has no side effects.
     */
    public byte computeCacheResetMask() {
        return computeCacheResetMask(false);
    }

    /**
     * As {@link #computeCacheResetMask()}, plus a forced SYMBOL dict reset when
     * {@code forceDictReset} is set and the dict is non-empty (an empty dict
     * needs no {@code CACHE_RESET} frame).
     */
    public byte computeCacheResetMask(boolean forceDictReset) {
        byte mask = 0;
        int dictEntriesCap = maxDictEntriesOverride >= 0
                ? maxDictEntriesOverride : QwpConstants.DEFAULT_MAX_EGRESS_DICT_ENTRIES;
        int dictHeapCap = maxDictHeapBytesOverride >= 0
                ? maxDictHeapBytesOverride : QwpConstants.DEFAULT_MAX_EGRESS_DICT_HEAP_BYTES;
        boolean capExceeded = connSymbolDict.size() >= dictEntriesCap || connSymbolDict.heapBytes() >= dictHeapCap;
        if (capExceeded || (forceDictReset && connSymbolDict.size() > 0)) {
            mask |= QwpEgressMsgKind.RESET_MASK_DICT;
        }
        return mask;
    }

    /**
     * Counts the rows of the whole result set for
     * {@link QwpEgressMsgKind#QUERY_FLAG_COUNT_ROWS} once the stream has taken
     * its last row from the cursor. A drained cursor yielded every row, so the
     * count is what was skipped plus what was streamed, and nothing is left to
     * count: the count time stays 0, as on /exec. A row window that ended first
     * leaves rows in the cursor, and this times their count: the cursor's size
     * when it knows it, otherwise what was skipped and streamed plus the rows
     * {@code calculateSize} counts from the current position. The row window is
     * only open on the {@link RecordCursor} path, see
     * {@code QwpEgressUpgradeProcessor.handleQueryRequest}.
     */
    public void computeQueryRowCount(boolean isCursorDrained, SqlExecutionCircuitBreaker circuitBreaker) {
        if (isCursorDrained) {
            queryRowCount = rowWindowSkipped + rowWindowAppended;
            return;
        }
        final long startNanos = nanosecondClock.getTicks();
        final RecordCursor cursor = streamingCursor;
        assert cursor != null : "row window ended on the page-frame path";
        final long size = cursor.size();
        if (size > -1) {
            queryRowCount = size;
        } else {
            rowCounter.clear();
            cursor.calculateSize(circuitBreaker, rowCounter);
            queryRowCount = rowWindowSkipped + rowWindowAppended + rowCounter.get();
        }
        queryCountNanos = nanosecondClock.getTicks() - startNanos;
    }

    /**
     * Consumes the seq-commit flag set by {@link #onStreamingBatchSent}, asserting
     * the ordering invariant: a batch send never reaches the response sink without
     * having first bumped the seq + row counters. Call at the top of
     * {@code sendResultBatch}.
     */
    public void consumeBatchSeqCommit() {
        if (!streamingBatchSeqCommitted) {
            throw HttpException.instance("sendResultBatch reached without a preceding onStreamingBatchSent [seq=")
                    .put(streamingBatchSeq)
                    .put(']');
        }
        streamingBatchSeqCommitted = false;
    }

    /**
     * Called by the columnar emit path after it processes a slice of the
     * current page frame. Advances the in-frame row cursor; the next call to
     * {@link #advanceToPageFrame} returns the same frame if rows remain, or
     * pulls the next frame when the cursor is exhausted.
     */
    public void consumePageFrameRows(int rows) {
        streamingPageFrameRow += rows;
    }

    /**
     * Subtracts the bytes actually sent in the just-completed batch from
     * {@code creditRemaining}. No-op when the stream is not credit-limited.
     */
    public void consumeStreamingCredit(long bytes) {
        if (streamingCreditInitial > 0) {
            streamingCreditRemaining.addAndGet(-bytes);
        }
    }

    /**
     * Releases the in-flight cursor + factory and marks streaming inactive.
     * A page-frame query may have transferred opaque decode resources (for
     * example, an enterprise cold-storage chunk lease) into the memory pool's
     * final cached frame. Abandon the record and current-frame aliases first,
     * then release the pool-local decoders and clear the address cache while
     * their cursor-owned metadata mappings are still valid. Only after that is
     * it safe to close the page-frame cursor. The wrapper objects themselves
     * remain connection-scoped and are rebound by the next query.
     * <p>
     * Idempotent -- safe to call from completion, error, or disconnect paths.
     */
    public void endSqlExecutionOwner() {
        sqlExecutionOwner.end();
    }

    public void endStreaming() {
        endStreaming(null);
    }

    /**
     * Ends streaming like {@link #endStreaming()}, but puts a cacheable streaming factory into
     * {@code selectCache}, keyed by the query's SQL text, instead of freeing it. The factory goes
     * there only after the cursor is closed and the execution owner has ended: ending the owner
     * releases the execution's resources, which include state of the factory's functions, and
     * another connection can take the factory from the shared cache as soon as it is there.
     * <p>
     * The caller passes its own cache on every call rather than the state keeping one: a
     * connection can outlive the processor that started its query (a fiber-limit reload closes
     * processors while connections are parked), and a factory put into a closed cache leaks.
     * A null {@code selectCache} frees the factory.
     */
    public void endStreaming(@Nullable AssociativeCache<RecordCursorFactory> selectCache) {
        streamingActive = false;
        streamingCurrentPageFrame = null;
        backwardReadAhead.clear();
        final RecordCursor streamingCursor = this.streamingCursor;
        this.streamingCursor = null;
        final PageFrameCursor streamingPageFrameCursor = this.streamingPageFrameCursor;
        this.streamingPageFrameCursor = null;
        final RecordCursorFactory streamingFactory = this.streamingFactory;
        this.streamingFactory = null;
        final AssociativeCache<RecordCursorFactory> streamingFactoryCache =
                streamingFactoryCacheable && streamingFactory != null ? selectCache : null;
        final String streamingSqlText = this.streamingSqlText;

        Throwable cleanupFailure = null;
        if (pageFrameMemoryRecord != null) {
            try {
                // of(null) also drops the record's borrowed SymbolTableSource; clear()
                // alone only abandons its page-address aliases.
                pageFrameMemoryRecord.of(null);
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
        }
        if (pageFrameMemoryPool != null) {
            try {
                pageFrameMemoryPool.releaseQueryResources();
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
        }
        if (pageFrameAddressCache != null) {
            try {
                pageFrameAddressCache.clear();
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingCursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingPageFrameCursor);
        if (streamingFactoryCache == null) {
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingFactory);
        }

        streamingColumnCount = 0;
        streamingBatchSeq = 0;
        streamingBatchSeqCommitted = false;
        streamingCancelRequested = false;
        streamingCreditInitial = 0;
        streamingCreditRemaining.set(0);
        streamingCreditSuspended = false;
        streamingFactoryCacheable = false;
        isStreamingPseudoSelect = false;
        streamingPageFrameIndex = 0;
        streamingPageFrameRow = 0;
        streamingPageFrameRowHi = 0;
        isStreamingPageFrameBackward = false;
        this.streamingSqlText = null;
        boolean isOwnerEnded = false;
        try {
            endSqlExecutionOwner();
            isOwnerEnded = true;
        } catch (Throwable th) {
            cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
        }
        if (streamingFactoryCache != null) {
            // Only after the owner has ended: see endStreaming(AssociativeCache).
            if (isOwnerEnded && streamingSqlText != null) {
                try {
                    streamingFactoryCache.put(streamingSqlText, streamingFactory);
                } catch (Throwable th) {
                    cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
                }
            } else {
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingFactory);
            }
        }
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * The read-ahead of a backward page-frame stream, bound to the frame
     * {@link #advanceToPageFrame} returned last.
     */
    public QwpBackwardReadAhead getBackwardReadAhead() {
        return backwardReadAhead;
    }

    public QwpResultBatchBuffer getBatchBuffer() {
        return batchBuffer;
    }

    public BindVariableServiceImpl getBindVariableService() {
        return bindVariableService;
    }

    public QwpEgressCancelProbe getCancelProbe() {
        return cancelProbe;
    }

    public byte getCompressionCodec() {
        return compressionCodec;
    }

    public byte getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * Returns the connection-scoped SYMBOL dictionary. {@link QwpResultBatchBuffer}
     * appends new entries to it directly from its SYMBOL appendRow branch and
     * emits the per-batch slice from {@code emitDeltaSection}.
     */
    public QwpEgressConnSymbolDict getConnSymbolDict() {
        return connSymbolDict;
    }

    public QwpEgressRequestDecoder getDecoder() {
        return decoder;
    }

    /**
     * Returns the reusable consumer sequence fed to {@code CompiledQuery.execute}
     * for async ALTER / DDL waits. One instance per connection is fine -- calls
     * to {@code fut.await()} subscribe it, release it on completion.
     */
    public SCSequence getEventSubSequence() {
        return eventSubSequence;
    }

    public long getFd() {
        return fd;
    }

    /**
     * Effective per-batch row cap for this connection, already clamped to the
     * server's hard maximum. Read by {@link QwpEgressUpgradeProcessor}'s
     * {@code streamResults} loop to size each batch.
     */
    public int getMaxBatchRows() {
        return maxBatchRows;
    }

    public byte getNegotiatedVersion() {
        return negotiatedVersion;
    }

    /**
     * The service account the connection opened as: the one the
     * {@code qdbServiceAccount} cookie of its WebSocket upgrade assumed, empty
     * when it opened as its principal. A request that names no account under
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT} runs as it. Valid
     * between {@link #of} and {@link #clear()}.
     */
    public CharSequence getOpeningServiceAccount() {
        return openingServiceAccount;
    }

    public byte getPendingCacheResetMask() {
        return pendingCacheResetMask;
    }

    public int getPendingHandshakeBytes() {
        return pendingHandshakeBytes;
    }

    public long getQueryClientWaitNanos() {
        return queryClientWaitNanos;
    }

    public long getQueryCompileNanos() {
        return queryCompileNanos;
    }

    public long getQueryCountNanos() {
        return queryCountNanos;
    }

    /**
     * Index of the designated timestamp column of the current query's result,
     * set by {@link #setQueryDesignatedTimestamp};
     * {@link QwpEgressMsgKind#NO_DESIGNATED_TIMESTAMP} until then, and for a
     * result without one.
     */
    public int getQueryDesignatedTimestamp() {
        return queryDesignatedTimestamp;
    }

    /**
     * Time since {@link #beginQuery()} accepted the current request.
     */
    public long getQueryElapsedNanos() {
        return nanosecondClock.getTicks() - queryStartNanos;
    }

    /**
     * Rows in the whole result set, counted by {@link #computeQueryRowCount};
     * -1 until then.
     */
    public long getQueryRowCount() {
        return queryRowCount;
    }

    /**
     * The service account the current request runs as, which the trailer of
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT} reports; null or empty
     * for the principal. It is the one {@link #recordQueryServiceAccount} took
     * last, and until the request records one, the one the connection runs as.
     * Valid between {@link #of} and {@link #clear()}.
     */
    public @Nullable CharSequence getQueryServiceAccount() {
        return isQueryServiceAccountRecorded ? queryServiceAccount : securityContext.getAssumedServiceAccount();
    }

    public int getRecvBufferLen() {
        return recvBufferLen;
    }

    public int getRecvBufferPos() {
        return recvBufferPos;
    }

    /**
     * Rows the stream may still take from the cursor before the row window ends.
     */
    public long getRowWindowRemaining() {
        return rowWindowRemaining;
    }

    public SecurityContext getSecurityContext() {
        return securityContext;
    }

    public @Nullable CharSequence getSessionResourceGroup() {
        return sessionResourceGroup;
    }

    public long getStreamingBatchSeq() {
        return streamingBatchSeq;
    }

    public int getStreamingColumnCount() {
        return streamingColumnCount;
    }

    public long getStreamingCreditRemaining() {
        return streamingCreditRemaining.get();
    }

    public RecordCursor getStreamingCursor() {
        return streamingCursor;
    }

    /**
     * {@link PageFrameMemoryRecord} bound to the current page frame. Useful
     * for the per-column fallback inside the columnar emit when a column type
     * doesn't have a bulk-append fast path.
     */
    public PageFrameMemoryRecord getStreamingPageFrameMemoryRecord() {
        return pageFrameMemoryRecord;
    }

    public long getStreamingPageFrameRow() {
        return streamingPageFrameRow;
    }

    public long getStreamingPageFrameRowHi() {
        return streamingPageFrameRowHi;
    }

    public long getStreamingRequestId() {
        return streamingRequestId;
    }

    public long getStreamingRowsEmitted() {
        return streamingRowsEmitted;
    }

    /**
     * Returns the stable SQL text string captured when the current streaming
     * query started, or {@code null} if streaming isn't active. Callers use
     * this as the cache key when putting the factory back for reuse.
     */
    public String getStreamingSqlText() {
        return streamingSqlText;
    }

    /**
     * Returns the symbol-table source matching the active streaming mode so
     * {@link QwpResultBatchBuffer#beginBatch} can hook up the SYMBOL fast path
     * without the processor having to know which path is in use.
     */
    public SymbolTableSource getStreamingSymbolTableSource() {
        return streamingPageFrameCursor != null ? streamingPageFrameCursor : streamingCursor;
    }

    public boolean hasQueryTimeout() {
        return hasQueryTimeout;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_OMIT_BINARY_VALUES}.
     */
    public boolean isBinaryValueOmissionRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES) != 0;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_DESIGNATED_TIMESTAMP}.
     */
    public boolean isDesignatedTimestampRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP) != 0;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION}.
     */
    public boolean isErrorPositionRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION) != 0;
    }

    public boolean isHandshakeFlushPending() {
        return handshakeFlushPending;
    }

    /**
     * True between a CLOSE-frame send that parked on
     * {@code PeerIsSlowToReadException} and the {@code resumeSend} that
     * finishes flushing the residual bytes. {@code resumeSend} consumes the
     * flag and triggers {@code gracefulCloseAndDisconnect} once the deferred
     * flush completes.
     */
    public boolean isPendingDisconnectAfterFlush() {
        return pendingDisconnectAfterFlush;
    }

    public boolean isQueryJitCompiled() {
        return isQueryJitCompiled;
    }

    /**
     * True when the current request asked for the row count and the stream has
     * not counted it yet.
     */
    public boolean isRowCountPending() {
        return isRowCountRequested() && queryRowCount < 0;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_COUNT_ROWS}.
     */
    public boolean isRowCountRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS) != 0;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}.
     */
    public boolean isServiceAccountRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_STATS}.
     */
    public boolean isStatsRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_STATS) != 0;
    }

    public boolean isStreamingActive() {
        return streamingActive;
    }

    public boolean isSqlExecutionOwnerStarted() {
        return sqlExecutionOwner.isStarted();
    }

    /**
     * True if a CANCEL frame has been observed for this query since it started
     * streaming.
     */
    public boolean isStreamingCancelRequested() {
        return streamingCancelRequested;
    }

    /**
     * True when the client advertised a non-zero {@code initial_credit} for this
     * query. Credit-limited streams honour {@code creditRemaining} and park on
     * exhaustion; uncapped streams ignore credit entirely (Phase-1 default).
     */
    public boolean isStreamingCreditLimited() {
        return streamingCreditInitial > 0;
    }

    /**
     * True when {@code streamResults} exited early because {@code creditRemaining}
     * hit zero. An inbound CREDIT frame replenishes and un-suspends.
     */
    public boolean isStreamingCreditSuspended() {
        return streamingCreditSuspended;
    }

    public boolean isStreamingFactoryCacheable() {
        return streamingFactoryCacheable;
    }

    /**
     * True if the active streaming query is iterating via a {@link PageFrameCursor};
     * false if it's using a {@link RecordCursor}. Undefined when streaming is inactive.
     */
    public boolean isStreamingPageFrame() {
        return streamingPageFrameCursor != null;
    }

    /**
     * True if the active page-frame stream scans backward, see
     * {@link #beginStreamingPageFrame}. False for a forward or record-cursor stream.
     */
    public boolean isStreamingPageFrameBackward() {
        return isStreamingPageFrameBackward;
    }

    /**
     * True if the active stream carries the answer of a pseudo-SELECT, such as
     * {@code COPY}: one row that says what the statement did. The statement has
     * taken effect once its cursor is open, so nothing may replace that row. A
     * client that reads a cancellation or a timeout instead takes the statement for
     * one that did not run.
     */
    public boolean isStreamingPseudoSelect() {
        return isStreamingPseudoSelect;
    }

    /**
     * True when the current request set {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}:
     * its {@code QUERY_ERROR} ends with the {@code error_source} trailer.
     */
    public boolean isVariablesRequested() {
        return (queryFlags & QwpEgressMsgKind.QUERY_FLAG_VARIABLES) != 0;
    }

    public boolean isWsHandshakeSent() {
        return wsHandshakeSent;
    }

    /**
     * Records that a CANCEL frame was received for the current streaming query.
     * Idempotent -- multiple CANCELs coalesce into a single abort path.
     */
    public void markStreamingCancelRequested() {
        streamingCancelRequested = true;
    }

    /**
     * Marks the streaming loop as credit-suspended. {@code streamResults} returns
     * early; the next CREDIT frame (or cancel) re-enters it.
     */
    public void markStreamingCreditSuspended() {
        streamingCreditSuspended = true;
    }

    /**
     * OR-merges {@code additionalBits} into the staged {@code CACHE_RESET}
     * mask. Used by the egress processor when a soft cap trips and a fresh
     * mask must accumulate on top of any bits already staged by an earlier
     * query whose {@code emitPendingCacheReset} never ran (non-SELECT path
     * via {@code executeNonSelect}, or a SELECT that failed before
     * {@code emitPendingCacheReset} ran).
     * Plain assignment would silently drop the prior bits and let the client
     * fall out of sync with the server's already-cleared caches.
     */
    public void mergePendingCacheResetMask(byte additionalBits) {
        pendingCacheResetMask |= additionalBits;
    }

    public void of(long fd, SecurityContext securityContext) {
        this.fd = fd;
        this.securityContext = securityContext;
        openingServiceAccount.clear();
        // the upgrade has run its qdbServiceAccount cookie, if any, by now
        openingServiceAccount.put(securityContext.getAssumedServiceAccount());
    }

    public void onDisconnected() {
        clear();
    }

    /**
     * Records rows the stream took from the cursor into the batch buffer, and
     * narrows the row window by as many.
     */
    public void onRowWindowRowsAppended(int rows) {
        rowWindowAppended += rows;
        rowWindowRemaining -= rows;
    }

    /**
     * Records how many rows the cursor skipped at the start of the result set.
     */
    public void onRowWindowRowsSkipped(long rows) {
        rowWindowSkipped = rows;
    }

    /**
     * Marks the current batch's seq as incremented and its rows as counted.
     * Must be called exactly once per batch, BEFORE the network send commits
     * bytes to the response sink -- so that if the send parks mid-flight, the
     * resumed stream starts the NEXT batch with {@code streamingBatchSeq + 1}
     * rather than re-emitting seq = N with different rows.
     */
    public void onStreamingBatchSent(int rowsEmittedInBatch) {
        if (streamingBatchSeqCommitted) {
            throw HttpException.instance("onStreamingBatchSent called twice without an intervening sendResultBatch [seq=")
                    .put(streamingBatchSeq)
                    .put(']');
        }
        streamingBatchSeq++;
        streamingRowsEmitted += rowsEmittedInBatch;
        streamingBatchSeqCommitted = true;
    }

    public void parkSqlExecutionOwner() {
        // The query now waits for the client: to read the parked bytes or to
        // grant credit. QUERY_FLAG_STATS reports that time as client_wait_ns.
        if (queryClientWaitStartNanos == -1) {
            queryClientWaitStartNanos = nanosecondClock.getTicks();
        }
        try {
            suspendStreamingTimer();
        } finally {
            sqlExecutionOwner.unmount();
        }
        // Any worker can resume the stream: a backward one compares the major
        // faults of this thread before it leaves, see QwpBackwardReadAhead.park().
        backwardReadAhead.park();
    }

    public void publishSqlExecutionOwner(CharSequence query, boolean containsSecret) {
        sqlExecutionOwner.publish(query, containsSecret);
    }

    /**
     * Records the service account the security context runs as now as the one
     * the current request runs as, see {@link #getQueryServiceAccount}. The
     * processor records it once the request's
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT} has run, and again
     * once its statement, such as {@code ASSUME SERVICE ACCOUNT}, may have
     * changed it. A security context can drop the account by itself while the
     * query runs, as QuestDB Enterprise's does when the node switches role: the
     * trailer still reports the account the query ran as, so the client keeps
     * naming it, and the next query assumes it again.
     */
    public void recordQueryServiceAccount() {
        recordQueryServiceAccount(securityContext.getAssumedServiceAccount());
    }

    /**
     * Records {@code serviceAccount}, null or empty for the principal, as the one
     * the current request runs as, see {@link #getQueryServiceAccount}. The
     * processor records the account a request is to run as before the security
     * context switches to it, so an error reports that one when the context could
     * not tell whether the principal may run as it.
     */
    public void recordQueryServiceAccount(@Nullable CharSequence serviceAccount) {
        queryServiceAccount.clear();
        queryServiceAccount.put(serviceAccount);
        isQueryServiceAccountRecorded = true;
    }

    public void resumeSqlExecutionOwner() {
        if (queryClientWaitStartNanos != -1) {
            queryClientWaitNanos += nanosecondClock.getTicks() - queryClientWaitStartNanos;
            queryClientWaitStartNanos = -1;
        }
        resumeStreamingTimer();
        sqlExecutionOwner.mount();
        // before the stream reads a row on this thread, see QwpBackwardReadAhead.resume()
        backwardReadAhead.resume();
    }

    /**
     * Forwards a consumer-resume notification to the retained streaming cursor.
     * Deferred QWP sends flush before callers invoke this method, so query progress
     * excludes only completed client/network wait intervals from active time.
     */
    public void resumeStreamingTimer() {
        if (streamingCursor != null) {
            streamingCursor.resumeTimer();
        }
        if (streamingPageFrameCursor != null) {
            streamingPageFrameCursor.resumeTimer();
        }
    }

    /**
     * Test-only: override the egress CACHE_RESET soft caps so tests can trip
     * resets at low entry counts without stuffing the connection with millions
     * of rows. Any argument set to {@code -1} restores the corresponding
     * production default ({@link QwpConstants#DEFAULT_MAX_EGRESS_DICT_ENTRIES},
     * {@link QwpConstants#DEFAULT_MAX_EGRESS_DICT_HEAP_BYTES}).
     */
    @TestOnly
    public void setCacheResetCapsForTest(int maxDictEntries, int maxDictHeapBytes) {
        this.maxDictEntriesOverride = maxDictEntries;
        this.maxDictHeapBytesOverride = maxDictHeapBytes;
    }

    /**
     * Records the compression codec + level chosen at handshake time. Called once
     * per connection from {@code onHeadersReady}; the CCtx is allocated lazily on
     * the first batch that actually needs to compress.
     */
    public void setCompression(byte codec, byte level) {
        this.compressionCodec = codec;
        this.compressionLevel = level;
    }

    public void setHandshakeFlushPending(boolean pending) {
        this.handshakeFlushPending = pending;
    }

    public void setHasQueryTimeout(boolean hasQueryTimeout) {
        this.hasQueryTimeout = hasQueryTimeout;
    }

    public void setPendingCacheResetMask(byte mask) {
        this.pendingCacheResetMask = mask;
    }

    public void setPendingDisconnectAfterFlush(boolean pending) {
        this.pendingDisconnectAfterFlush = pending;
    }

    /**
     * Called from {@code onHeadersReady} with the client's parsed
     * {@code X-QWP-Max-Batch-Rows} or browser URL preference, already clamped
     * to the server's hard cap. See {@link #getMaxBatchRows}.
     */
    public void setMaxBatchRows(int rows) {
        this.maxBatchRows = rows;
    }

    public void setNegotiatedVersion(byte negotiatedVersion) {
        this.negotiatedVersion = negotiatedVersion;
    }

    public void setPendingHandshakeBytes(int bytes) {
        this.pendingHandshakeBytes = bytes;
    }

    /**
     * Takes the index of the designated timestamp column of the result the
     * current query streams, as its {@code RecordMetadata.getTimestampIndex()}
     * reports it.
     */
    public void setQueryDesignatedTimestamp(int columnIndex) {
        this.queryDesignatedTimestamp = columnIndex;
    }

    /**
     * Takes the {@code query_flags} and the row-window limit of the decoded
     * request. Until this runs, {@link #beginQuery()} leaves the flags at 0, so
     * a request that fails to decode is answered with the baseline frames.
     */
    public void setQueryDetails(long queryFlags, long maxRows) {
        this.queryFlags = queryFlags;
        this.rowWindowRemaining = maxRows;
    }

    public void setQueryJitCompiled(boolean isJitCompiled) {
        this.isQueryJitCompiled = isJitCompiled;
    }

    public void setRecvBufferLen(int recvBufferLen) {
        this.recvBufferLen = recvBufferLen;
    }

    public void setRecvBufferPos(int recvBufferPos) {
        this.recvBufferPos = recvBufferPos;
    }

    // Keeps a copy: the execution context reuses the sequence that holds its group.
    public void setSessionResourceGroup(@Nullable CharSequence sessionResourceGroup) {
        this.sessionResourceGroup = Chars.toString(sessionResourceGroup);
    }

    public void setWsHandshakeSent(boolean wsHandshakeSent) {
        this.wsHandshakeSent = wsHandshakeSent;
    }

    /**
     * Forwards a consumer-suspension notification to the retained streaming cursor.
     * Both cursor kinds are retained by this state across credit and socket parks.
     */
    public void suspendStreamingTimer() {
        if (streamingCursor != null) {
            streamingCursor.suspendTimer();
        }
        if (streamingPageFrameCursor != null) {
            streamingPageFrameCursor.suspendTimer();
        }
    }

    /**
     * Returns the native {@code ZSTD_CCtx} pointer, allocating it on first use.
     * Caller must already know compression is active (codec != COMPRESSION_NONE)
     * -- no null check is performed. Returns 0 if native allocation fails, which
     * {@code sendResultBatch} treats as "fall back to raw this batch".
     * The 0 return is also logged once per occurrence so an operator notices
     * silent compression downgrades caused by allocator pressure.
     */
    public long zstdCCtx() {
        if (zstdCCtx == 0) {
            zstdCCtx = Zstd.createCCtx(compressionLevel);
            if (zstdCCtx == 0) {
                LOG.error().$("zstd createCCtx returned 0 [level=").$(compressionLevel)
                        .$("]; batches will ship raw until the next allocation attempt succeeds").$();
            }
        }
        return zstdCCtx;
    }

    /**
     * Grows (or allocates) the compression scratch buffer to at least
     * {@code minCapacity} bytes and returns its native address. The buffer is
     * owned by this state and freed in {@link #clear()} / {@link #close()}.
     * <p>
     * Growth is geometric (at least 2x previous) so a connection whose batch
     * size drifts up over time amortises the realloc cost; without this, a
     * monotonically growing batch size would re-malloc on every batch.
     * {@link Unsafe#realloc} is used in place of {@code free + malloc} so the
     * allocator can extend the existing mapping in place when possible.
     */
    public long zstdCompressScratch(int minCapacity) {
        if (zstdCompressScratchCapacity < minCapacity) {
            // Round up to next 4 KiB so small growths don't thrash when batch
            // sizes drift slightly between queries; combine with a 2x geometric
            // term so larger growths amortise.
            long doubled = (long) zstdCompressScratchCapacity * 2L;
            long target = Math.max(doubled, minCapacity);
            target = (target + 4095L) & ~4095L;
            // Stay within int range; minCapacity is int so a 2x overflow is
            // bounded by 2 * Integer.MAX_VALUE which still fits in long.
            int cap = (int) Math.min(target, Integer.MAX_VALUE);
            zstdCompressScratchAddr = Unsafe.realloc(
                    zstdCompressScratchAddr, zstdCompressScratchCapacity, cap, MemoryTag.NATIVE_DEFAULT);
            zstdCompressScratchCapacity = cap;
        }
        return zstdCompressScratchAddr;
    }

    private void clearQueryDetails() {
        queryFlags = 0;
        queryStartNanos = 0;
        queryCompileNanos = 0;
        queryCountNanos = 0;
        queryDesignatedTimestamp = QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP;
        queryClientWaitNanos = 0;
        queryClientWaitStartNanos = -1;
        isQueryJitCompiled = false;
        isQueryServiceAccountRecorded = false;
        queryServiceAccount.clear();
        queryRowCount = -1;
        rowWindowAppended = 0;
        rowWindowRemaining = Long.MAX_VALUE;
        rowWindowSkipped = 0;
    }
}
