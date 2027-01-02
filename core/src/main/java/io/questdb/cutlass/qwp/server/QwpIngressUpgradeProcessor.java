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

package io.questdb.cutlass.qwp.server;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpRequestProcessor;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpMessageHeader;
import io.questdb.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.cutlass.qwp.websocket.WebSocketFrameParser;
import io.questdb.cutlass.qwp.websocket.WebSocketFrameWriter;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.Net;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.ServerDisconnectException;
import io.questdb.network.Socket;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;

import java.nio.charset.StandardCharsets;

import static io.questdb.cutlass.qwp.protocol.QwpConstants.*;

/**
 * HTTP request processor that handles WebSocket upgrade for QWP v1.
 * <p>
 * This processor:
 * 1. Validates the WebSocket handshake
 * 2. Sends the 101 Switching Protocols response
 * 3. Switches to WebSocket protocol for subsequent communication
 * 4. Parses WebSocket frames and processes QWP v1 messages
 * <p>
 * Per-connection state is stored in {@link QwpIngressProcessorState} via {@link LocalValue},
 * so a single processor instance can safely be shared across connections on the same worker.
 */
public class QwpIngressUpgradeProcessor implements HttpRequestProcessor {
    /**
     * Per-dispatch read budget for the close-echo discard loop
     * ({@link #discardInboundBytes}). On exhaustion the drain yields the worker
     * rather than spinning: leftover readiness re-fires the dispatcher, so the
     * drain resumes next dispatch with a fresh budget and the echo grace
     * deadline is re-polled at every re-entry.
     */
    public static final int CLOSE_ECHO_DISCARD_READ_BUDGET = 8;
    /**
     * Per-dispatch byte budget for the close-echo discard loop. The read count
     * alone scales with the configured recv buffer (8 reads x 2 MiB default =
     * 16 MiB per worker turn); capping each recv at
     * {@code min(recvBufferSize, remainingByteBudget)} makes the per-dispatch
     * cost configuration-independent.
     */
    public static final int CLOSE_ECHO_DISCARD_BYTE_BUDGET = 256 * 1024;
    /**
     * Maximum bytes one close-echo worker turn may read, and the sole cap on
     * that read. The echo is queued behind whatever the client pipelined ahead
     * of it, so this trades echo latency against worker fairness at the same
     * per-dispatch cost as the sibling drains. {@link #resumeRecv} explains why
     * the bound is enforced on the receive and not the parse loop.
     */
    public static final int CLOSE_ECHO_FRAME_BYTE_BUDGET = 256 * 1024;
    /**
     * Read budget for the best-effort inbound drain before a graceful teardown
     * ({@link #gracefulCloseAndDisconnect}). The drain lowers the chance of an
     * abortive close (RST destroys the peer's unread tail) but is best-effort:
     * a still-streaming peer must not pin the worker on a path whose purpose is
     * prompt teardown.
     */
    public static final int GRACEFUL_CLOSE_DRAIN_READ_BUDGET = 8;
    /**
     * Byte companion to {@link #GRACEFUL_CLOSE_DRAIN_READ_BUDGET}; each recv is
     * capped at {@code min(recvBufferSize, remainingBudget)} so the drain cost
     * does not scale with the configured recv buffer.
     */
    public static final int GRACEFUL_CLOSE_DRAIN_BYTE_BUDGET = 256 * 1024;
    // Cumulative ACK batch size
    private static final int ACK_BATCH_SIZE = 64;
    // Per-dispatch BYTE budget for the post-CLOSE drain in resumeRecv. The recv-
    // count guard also bounds syscalls, but its byte cost scales with the configured
    // HTTP recv buffer. Capping each recv to the remainder limits a worker turn to
    // 256 KiB regardless of configuration.
    private static final int CLOSE_DRAIN_BYTE_BUDGET = 256 * 1024;
    // Upper bound on socket.recv() calls per resumeRecv dispatch while draining a
    // post-CLOSE connection. The count guard complements CLOSE_DRAIN_BYTE_BUDGET
    // by bounding syscall work when a peer supplies tiny fragments. On hitting
    // either cap we yield via PeerIsSlowToWriteException so the worker can service
    // other connections before the dispatcher resumes the drain.
    private static final int CLOSE_DRAIN_MAX_RECV_PER_DISPATCH = 32;
    // HTTP response templates
    private static final byte[] BAD_REQUEST_PREFIX =
            "HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain\r\nContent-Length: ".getBytes(StandardCharsets.US_ASCII);
    // HTTP_HEADER_END is declared out of alphabetical order on purpose: the
    // BAD_REQUEST_RESPONSE_* initializers below read it via
    // precomputeBadRequestResponse, and Java initializes static fields in
    // textual order. Moving HTTP_HEADER_END below the BAD_REQUEST_RESPONSE_*
    // block would leave it null at the time the precomputation runs.
    private static final byte[] HTTP_HEADER_END = "\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    // Precomputed full 400 Bad Request responses for each handshake validation
    // error and for a malformed X-QWP-Owned-By. validateHandshake returns one of
    // the ERROR_ singletons by reference, negotiateOwnedBy passes
    // ERROR_INVALID_OWNED_BY, and the reject path memcpys the matching response
    // directly into the send buffer. Replaces a per-reject triple-allocation
    // (reason.getBytes + Integer.toString + contentLength.getBytes) with a zero-GC
    // lookup so probe / attack traffic does not produce GC pressure on the
    // connect path.
    private static final byte[] BAD_REQUEST_RESPONSE_CONNECTION_MUST_CONTAIN_UPGRADE =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_CONNECTION_MUST_CONTAIN_UPGRADE);
    private static final byte[] BAD_REQUEST_RESPONSE_CROSS_ORIGIN_NOT_ALLOWED =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_CROSS_ORIGIN_NOT_ALLOWED);
    private static final byte[] BAD_REQUEST_RESPONSE_INVALID_OWNED_BY =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_INVALID_OWNED_BY);
    private static final byte[] BAD_REQUEST_RESPONSE_INVALID_SEC_WEBSOCKET_KEY =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_INVALID_SEC_WEBSOCKET_KEY);
    private static final byte[] BAD_REQUEST_RESPONSE_INVALID_UPGRADE_HEADER_VALUE =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_INVALID_UPGRADE_HEADER_VALUE);
    private static final byte[] BAD_REQUEST_RESPONSE_MISSING_CONNECTION_HEADER =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_MISSING_CONNECTION_HEADER);
    private static final byte[] BAD_REQUEST_RESPONSE_MISSING_SEC_WEBSOCKET_KEY_HEADER =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_MISSING_SEC_WEBSOCKET_KEY_HEADER);
    private static final byte[] BAD_REQUEST_RESPONSE_MISSING_UPGRADE_HEADER =
            precomputeBadRequestResponse(QwpIngressHttpProcessor.ERROR_MISSING_UPGRADE_HEADER);
    // Browser-only ingress SERVER_INFO frame: status byte, u32 effective batch
    // cap, capability mask. Named so onHeadersReady's send-buffer reservation
    // and writeBrowserServerInfoFrame cannot drift apart -- an under-reservation
    // is an out-of-bounds write on the raw send buffer.
    private static final int BROWSER_SERVER_INFO_PAYLOAD_BYTES = 6;
    private static final int BROWSER_SERVER_INFO_WS_FRAME_BYTES =
            WebSocketFrameWriter.headerSize(BROWSER_SERVER_INFO_PAYLOAD_BYTES, false)
                    + BROWSER_SERVER_INFO_PAYLOAD_BYTES;
    private static final String ERROR_DURABLE_ACK_POLL_NOT_NEGOTIATED = "durable ACK poll was not negotiated";
    private static final byte[] FORBIDDEN_PREFIX =
            "HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: ".getBytes(StandardCharsets.US_ASCII);
    // Tests swap this logger via reflection through LogFactory.enableGuaranteedLogging().
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(QwpIngressUpgradeProcessor.class);
    private static final LocalValue<QwpIngressProcessorState> LV = new LocalValue<>();
    private static final byte[] MANAGED_FORMAT_MC1_BYTES =
            QwpManagedUpgradeValidator.FORMAT_MC1.getBytes(StandardCharsets.US_ASCII);
    // Worst-case WebSocket frame header size (2-byte base + 8-byte 64-bit
    // extended length + 4-byte mask for client->server frames). Subtracted
    // from the recv buffer when computing the effective batch cap so the
    // advertised value still leaves room for the frame header on the wire.
    private static final int MAX_WS_FRAME_HEADER_BYTES = 14;
    // Carries the byte count of a 4xx upgrade rejection staged in the raw
    // response buffer by onHeadersReady, to be flushed by onRequestComplete
    // (which is allowed to propagate PeerIsSlowToReadException to the
    // framework's park-on-write path). Sized for the rare case of a
    // malformed or role-misrouted upgrade -- successful upgrades use the
    // handshake flush flags on QwpProcessorState instead and never touch
    // this LocalValue.
    private static final LocalValue<RejectFlushTracker> REJECT_FLUSH = new LocalValue<>();
    private static final byte[] UPGRADE_REQUIRED_RESPONSE =
            ("""
                    HTTP/1.1 426 Upgrade Required\r
                    Upgrade: websocket\r
                    Connection: Upgrade\r
                    Sec-WebSocket-Version: 13\r
                    Content-Length: 0\r
                    \r
                    """).getBytes(StandardCharsets.US_ASCII);
    // Dependencies for ILP processing (safe as instance fields — config only)
    // Same clock QwpIngressProcessorState stamps lastDataPassEndMicros with.
    private final MicrosecondClock clock;
    // Effective ingest payload cap in bytes: the recv buffer minus the
    // worst-case WebSocket frame header, floored at the QWP protocol ceiling.
    // Zero when the recv buffer cannot fit a frame header at all, which
    // suppresses both carriers below.
    private final int effectiveMaxBatchSize;
    // Precomputed X-QWP-Max-Batch-Size header bytes, cached because the
    // effective cap is derived from recvBufferSize (config-fixed for the
    // lifetime of this processor) and would otherwise allocate a String and
    // a byte[] on every handshake. Null when the cap collapses to zero,
    // which omits the header entirely.
    private final byte[] effectiveMaxBatchSizeBytes;
    private final CairoEngine engine;
    // Frames handleWebSocketFrame's discard gate dropped during the current
    // processWebSocketFrames call. Scratch, exactly like frameParser: the
    // parse loop resets it on entry and logs the total once on the way out,
    // instead of paying a LOG.debug() call per discarded frame -- one capped
    // echo-wait read admits up to CLOSE_ECHO_FRAME_BYTE_BUDGET / 6 = 43_690
    // of them, enough to swamp the log ring of an operator who enabled DEBUG
    // to watch a demote.
    private int closeEchoDiscardedFrames;
    private final int forceRecvFragmentationChunkSize;
    // WebSocket frame parser (scratchpad — fully reset within each processWebSocketFrames call)
    private final WebSocketFrameParser frameParser = new WebSocketFrameParser();
    private final HttpFullFatServerConfiguration httpConfiguration;
    // qwp.min.idle.ms.before.writer.release in micros; 0 disables the release.
    private final long idleWriterReleaseMicros;
    private final boolean isBrowserTlsTerminationEnabled;
    private final int maxResponseContentLength;
    // Scratch of negotiateOwnedBy(): the X-QWP-Owned-By echo of the 101 response, the owner, and the owner
    // as UTF-8.
    private final Utf8StringSink ownedByEchoSink = new Utf8StringSink();
    private final StringSink ownedBySink = new StringSink();
    private final Utf8StringSink ownedByUtf8Sink = new Utf8StringSink();
    private final int recvBufferSize;

    public QwpIngressUpgradeProcessor(CairoEngine engine, HttpFullFatServerConfiguration httpConfiguration) {
        this.engine = engine;
        this.forceRecvFragmentationChunkSize = httpConfiguration.getHttpContextConfiguration()
                .getForceRecvFragmentationChunkSize();
        this.httpConfiguration = httpConfiguration;
        final LineHttpProcessorConfiguration lineConfiguration = httpConfiguration.getLineHttpProcessorConfiguration();
        this.clock = lineConfiguration.getMicrosecondClock();
        this.idleWriterReleaseMicros = lineConfiguration.getQwpMinIdleMsBeforeWriterRelease() * 1000L;
        this.isBrowserTlsTerminationEnabled = httpConfiguration.isBrowserTlsTerminationEnabled();
        this.recvBufferSize = httpConfiguration.getRecvBufferSize();
        // Advertise the effective batch cap, not the QWP protocol ceiling. The
        // HTTP recv buffer is the actual binding constraint on inbound
        // WebSocket frame size, and it is checked before the QWP parser ever
        // sees the payload -- a frame larger than recv-buffer minus the
        // worst-case WebSocket frame header gets closed with code 1009 long
        // before STATUS_PARSE_ERROR can fire.
        this.effectiveMaxBatchSize = Math.clamp(
                recvBufferSize - MAX_WS_FRAME_HEADER_BYTES, 0, QwpConstants.DEFAULT_MAX_BATCH_SIZE);
        this.effectiveMaxBatchSizeBytes = effectiveMaxBatchSize > 0
                ? Integer.toString(effectiveMaxBatchSize).getBytes(StandardCharsets.US_ASCII)
                : null;
        this.maxResponseContentLength = httpConfiguration.getSendBufferSize();
    }

    /**
     * Writes a 400 Bad Request response.
     *
     * @param buffer     the buffer to write to
     * @param bufferSize the size of the buffer
     * @param reason     the reason for the bad request
     * @return the number of bytes written, or -1 if buffer too small
     */
    public static int writeBadRequestResponse(long buffer, int bufferSize, String reason) {
        // Fast path: validateHandshake returns one of the ERROR_ singletons, so
        // the connect path always hits this lookup and avoids any allocation.
        byte[] precomputed = precomputedBadRequestResponse(reason);
        if (precomputed != null) {
            if (precomputed.length > bufferSize) {
                return -1;
            }
            Unsafe.copyMemory(precomputed, Unsafe.BYTE_OFFSET, null, buffer, precomputed.length);
            return precomputed.length;
        }

        // Slow path: arbitrary reason text (tests, future callers). Builds the
        // response with the customary getBytes / Integer.toString allocations.
        byte[] reasonBytes = reason.getBytes(StandardCharsets.UTF_8);
        if (badRequestResponseSize(reasonBytes.length) > bufferSize) {
            return -1;
        }
        return writeTextResponse(buffer, BAD_REQUEST_PREFIX, reasonBytes);
    }

    /**
     * Writes the browser-only ingress SERVER_INFO WebSocket frame into the
     * space left after the 101 response.
     * <p>
     * Takes {@code bufferSize} and answers {@code -1} when the frame does not
     * fit, matching {@link QwpIngressHttpProcessor#writeMisdirectedRequestWithRole}
     * and {@link io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor#writeServerInfoFrame}.
     * The caller's {@code requiredHandshakeSize} reservation already covers
     * these bytes, so this check is unreachable today -- it exists so the
     * reservation cannot be dropped or mis-sized into an out-of-bounds write
     * on the raw send buffer, which is the one failure mode this helper could
     * not otherwise report.
     *
     * @return total bytes written, or -1 if {@code bufferSize} is too small
     */
    public static int writeBrowserServerInfoFrame(
            long bufferAddress,
            int bufferSize,
            int maxBatchSizeBytes,
            boolean durableAckEnabled
    ) {
        if (BROWSER_SERVER_INFO_WS_FRAME_BYTES > bufferSize) {
            return -1;
        }
        int headerSize = WebSocketFrameWriter.writeBinaryFrameHeader(bufferAddress, BROWSER_SERVER_INFO_PAYLOAD_BYTES);
        long payloadAddress = bufferAddress + headerSize;
        Unsafe.putByte(payloadAddress, QwpConstants.STATUS_SERVER_INFO);
        Unsafe.putInt(payloadAddress + 1, maxBatchSizeBytes);
        Unsafe.putByte(payloadAddress + 5, durableAckEnabled ? QwpConstants.SERVER_INFO_CAP_DURABLE_ACK : (byte) 0);
        return headerSize + BROWSER_SERVER_INFO_PAYLOAD_BYTES;
    }

    /**
     * Writes a WebSocket handshake response to the buffer.
     *
     * @param buffer     the buffer to write to
     * @param bufferSize the size of the buffer
     * @param key        the WebSocket key from the client
     * @return the number of bytes written, or -1 if buffer too small
     */
    public static int writeHandshakeResponse(long buffer, int bufferSize, Utf8Sequence key, int qwpVersion) {
        byte[] acceptKey = QwpIngressHttpProcessor.computeAcceptKey(key);
        int requiredSize = QwpIngressHttpProcessor.responseSize(acceptKey, qwpVersion);

        if (requiredSize > bufferSize) {
            return -1;
        }

        return QwpIngressHttpProcessor.writeResponse(buffer, acceptKey, qwpVersion);
    }

    /**
     * Writes a 426 Upgrade Required response.
     *
     * @param buffer     the buffer to write to
     * @param bufferSize the size of the buffer
     * @return the number of bytes written, or -1 if buffer too small
     */
    public static int writeUpgradeRequiredResponse(long buffer, int bufferSize) {
        if (UPGRADE_REQUIRED_RESPONSE.length > bufferSize) {
            return -1;
        }

        for (int i = 0; i < UPGRADE_REQUIRED_RESPONSE.length; i++) {
            Unsafe.putByte(buffer + i, UPGRADE_REQUIRED_RESPONSE[i]);
        }

        return UPGRADE_REQUIRED_RESPONSE.length;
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
        LOG.info().$("WebSocket connection closed [fd=").$(context.getFd()).I$();
        QwpIngressProcessorState state = LV.get(context);
        if (state == null) {
            return;
        }
        // Best effort: flush any blocked outbound response first, then ACK
        // already-committed data before dropping the connection state.
        try {
            drainPendingResponse(context, state);
            flushPendingAck(context, state);
        } catch (PeerDisconnectedException | PeerIsSlowToReadException e) {
            // Connection is closing anyway, ignore
        } finally {
            // Leave the state instance in the LocalValueMap slot. onDisconnected
            // resets the per-connection scoreboard (recv buffer length, sequence
            // counters, ACK / durable maps, send state, symbol cache) so the
            // next connection that lands on this context starts clean; the
            // connection-scoped native scaffolding (bufferAddress and the
            // pre-allocated decoder / appender / tudCache sub-objects) is sized
            // to the HttpConnectionContext and gets reused without paying the
            // re-allocation cost on every reconnect. LocalValueMap.close()
            // invokes state.close() at HTTP context teardown.
            state.onDisconnected();
        }
    }

    @Override
    public void onHeadersReady(HttpConnectionContext context) throws PeerDisconnectedException {
        // Validate the WebSocket handshake (version, key, etc.) before allocating
        // any per-connection state. getProcessor() returns unconditionally (needed for
        // protocol-switched resume), so we validate here before sending the 101.
        // Rejecting early avoids allocating native buffers for malformed requests.
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        String validationError = QwpIngressHttpProcessor.validateHandshake(
                context.getRequestHeader(),
                isSecureConnection(context),
                httpConfiguration.getQwpBrowserAllowedOrigins()
        );
        if (validationError != null) {
            LOG.error().$("WebSocket handshake validation failed [fd=").$(context.getFd())
                    .$(", error=").$safe(validationError).I$();
            final boolean versionError = QwpIngressHttpProcessor.isVersionValidationError(validationError);
            final int requiredSize = versionError ? UPGRADE_REQUIRED_RESPONSE.length : badRequestResponseSize(validationError);
            final CharSequence responseType = versionError ? "426 upgrade response" : "400 bad request response";
            if (requiredSize > bufferSize) {
                throw responseDoesNotFitSendBuffer(context.getFd(), responseType, bufferSize, requiredSize);
            }

            final int bytesWritten = versionError
                    ? writeUpgradeRequiredResponse(bufferAddr, bufferSize)
                    : writeBadRequestResponse(bufferAddr, bufferSize, validationError);
            if (bytesWritten <= 0) {
                throw responseDoesNotFitSendBuffer(context.getFd(), responseType, bufferSize, requiredSize);
            }
            // Defer rawSocket.send to onRequestComplete for the same reason
            // the 101 success path defers: onHeadersReady is forbidden from
            // throwing PeerIsSlowToReadException, so a small send-fragmentation
            // cap that splits the reject body across two sends would otherwise
            // discard the residual fragment and disconnect the client before
            // it could see the full 400 / 426 response.
            stageReject(context, bytesWritten);
            // PeerDisconnectedException propagates to handleClientRecv → disconnectHttp()
            return;
        }

        // Authentication may rotate qdb_session before the upgrade processor
        // runs. Preserve that cookie even when this node rejects ingress due
        // to its role, otherwise the client keeps using the expiring id while
        // following the 421 redirect/retry path.
        byte[] sessionCookieValueBytes = QwpIngressHttpProcessor.getSessionCookieValueBytes(context);
        HttpRequestHeader requestHeader = context.getRequestHeader();
        QwpManagedUpgradeValidator managedValidator = engine.getQwpManagedUpgradeValidator();

        byte role = 0;
        byte[] roleBytes = null;
        if (managedValidator == null) {
            role = engine.getQwpServerInfoProvider().role();
            roleBytes = QwpEgressMsgKind.roleNameBytes(role);
            if (role == QwpEgressMsgKind.ROLE_REPLICA || role == QwpEgressMsgKind.ROLE_PRIMARY_CATCHUP) {
                stageRoleReject(context, bufferAddr, bufferSize, role, sessionCookieValueBytes);
                return;
            }
        }

        QwpManagedUpgradeValidator.ManagedQwpSession managedSession = null;
        byte[] managedFormatBytes = null;
        byte[] managedBindingBytes = null;
        boolean sessionAttached = false;
        try {
            if (managedValidator != null) {
                final int requestHeaderBufferSize = httpConfiguration.getHttpContextConfiguration().getRequestHeaderBufferSize();
                if (requestHeaderBufferSize < QwpManagedUpgradeValidator.MIN_HTTP_HEADER_CAPACITY_BYTES
                        || bufferSize < QwpManagedUpgradeValidator.MIN_HTTP_HEADER_CAPACITY_BYTES) {
                    LOG.error().$("managed QWP upgrade refused: HTTP header buffer capacity below 16 KiB minimum [fd=")
                            .$(context.getFd())
                            .$(", requestHeaderBufferSize=").$(requestHeaderBufferSize)
                            .$(", sendBufferSize=").$(bufferSize).I$();
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            503,
                            "unsupported_configuration",
                            "managed QWP requires HTTP header buffer capacity >= 16384 bytes",
                            sessionCookieValueBytes
                    );
                    return;
                }
                if (requestHeader.hasDuplicateHeader(QwpIngressHttpProcessor.HEADER_X_QWP_MANAGED_FORMAT)
                        || requestHeader.hasDuplicateHeader(QwpIngressHttpProcessor.HEADER_X_QWP_MANAGED_BINDING)
                        || requestHeader.hasDuplicateHeader(QwpIngressHttpProcessor.HEADER_X_QWP_REQUEST_DURABLE_ACK)) {
                    LOG.error().$("managed QWP upgrade refused: duplicate managed or durable-ack header [fd=")
                            .$(context.getFd()).I$();
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            400,
                            "invalid_message",
                            "duplicate managed QWP upgrade header",
                            sessionCookieValueBytes
                    );
                    return;
                }
                Utf8Sequence managedDurableHdr = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_REQUEST_DURABLE_ACK);
                if (managedDurableHdr == null || !Utf8s.equalsAscii("true", managedDurableHdr)) {
                    LOG.error().$("managed QWP upgrade refused: X-QWP-Request-Durable-Ack must be exact 'true' [fd=")
                            .$(context.getFd()).I$();
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            400,
                            "invalid_message",
                            "managed QWP requires X-QWP-Request-Durable-Ack: true",
                            sessionCookieValueBytes
                    );
                    return;
                }
                try {
                    managedSession = managedValidator.validateUpgrade(requestHeader, context.getSecurityContext());
                } catch (QwpManagedUpgradeValidator.HandshakeRefusedException e) {
                    final int httpStatus = e.httpStatus();
                    final String errorCode = e.errorCode();
                    final String message = e.getMessage() != null ? e.getMessage() : errorCode;
                    LOG.info().$("managed QWP upgrade refused [fd=").$(context.getFd())
                            .$(", status=").$(httpStatus)
                            .$(", code=").$safe(errorCode)
                            .$(", reason=").$safe(message).I$();
                    stageManagedReject(context, bufferAddr, bufferSize, httpStatus, errorCode, message, sessionCookieValueBytes);
                    return;
                }
                String canonicalFormat = managedSession.canonicalFormatHeader();
                String canonicalBinding = managedSession.canonicalBindingHeader();
                if (!QwpManagedUpgradeValidator.FORMAT_MC1.equals(canonicalFormat)
                        || canonicalBinding == null
                        || canonicalBinding.isEmpty()
                        || canonicalBinding.length() > QwpManagedUpgradeValidator.MAX_BINDING_HEADER_BYTES) {
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            500,
                            "unsupported_configuration",
                            "managed validator returned invalid canonical echo headers",
                            sessionCookieValueBytes
                    );
                    return;
                }
                managedFormatBytes = MANAGED_FORMAT_MC1_BYTES;
                managedBindingBytes = canonicalBinding.getBytes(StandardCharsets.US_ASCII);

                role = engine.getQwpServerInfoProvider().role();
                roleBytes = QwpEgressMsgKind.roleNameBytes(role);
                if (role == QwpEgressMsgKind.ROLE_REPLICA
                        || role == QwpEgressMsgKind.ROLE_PRIMARY_CATCHUP
                        || !managedSession.isWriteAdmitted()) {
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            409,
                            "superseded",
                            "node role is not writable primary",
                            sessionCookieValueBytes
                    );
                    return;
                }
            }

            // Before sizing the 101 response, which echoes the owner. A client that
            // asked for an owner and got no echo landed on a server that ignored the
            // request, so it must not count on its tables getting that owner.
            if (!negotiateOwnedBy(context, requestHeader, bufferAddr, bufferSize, sessionCookieValueBytes, managedSession != null)) {
                return;
            }
            final Utf8Sequence ownedByEcho = ownedByEchoSink.size() > 0 ? ownedByEchoSink : null;

            Utf8Sequence wsKey = QwpIngressHttpProcessor.getWebSocketKey(requestHeader);

            // Read QWP version negotiation headers
            int negotiatedVersion = negotiateQwpVersion(requestHeader, context.getFd());

            byte[] acceptKey = QwpIngressHttpProcessor.computeAcceptKey(wsKey);

            // Resolve durable-ack tier negotiation before sizing the 101 response,
            // since the X-QWP-Durable-Ack confirmation header affects the response
            // size. An opted-in client whose requested tier set this server cannot
            // grant in full (registry disabled, or a tier the registry does not
            // offer) receives a 101 without the confirmation header, so it can fail
            // at once instead of waiting for durable-ack frames that never arrive.
            Utf8Sequence durableAckHeader = requestHeader.getHeader(
                    QwpIngressHttpProcessor.HEADER_X_QWP_REQUEST_DURABLE_ACK);
            Utf8Sequence selectedWebSocketProtocol = selectBrowserWebSocketProtocol(
                    requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_SEC_WEBSOCKET_PROTOCOL));
            boolean durableAckWebSocketProtocolRequested =
                    selectedWebSocketProtocol == QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_DURABLE_ACK;
            boolean isQwpV1WebSocketProtocolSelected = selectedWebSocketProtocol == QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_V1;
            int requestedTiers = DurabilityTier.fromHeaderValue(durableAckHeader);
            if (durableAckWebSocketProtocolRequested) {
                // The browser subprotocol token carries no tier parameter, so it
                // requests what the legacy "true" header requests: REPLICATED,
                // confirmed with the "enabled" token. A browser cannot ask for the
                // "local" tier. When both carriers arrive, the requested sets combine.
                requestedTiers |= DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE;
            }
            DurableAckRegistry ackRegistry = engine.getDurableAckRegistry();
            int grantedTiers;
            if (managedSession != null) {
                // Managed QWP requires replicated STATUS_DURABLE_ACK without silent legacy downgrade.
                // A managed session may supply Raft-committed watermarks directly via durableUploadedTxn(),
                // or delegate to an enabled replicated DurableAckRegistry.
                boolean hasSessionWatermark = managedSession.suppliesDurableWatermarks();
                boolean hasReplicatedRegistry = ackRegistry.isEnabled()
                        && ackRegistry.isTierSetAvailable(DurabilityTier.REPLICATED);
                if (!hasSessionWatermark && !hasReplicatedRegistry) {
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            503,
                            "authority_unavailable",
                            "managed QWP requires replicated STATUS_DURABLE_ACK support",
                            sessionCookieValueBytes
                    );
                    return;
                }
                grantedTiers = DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE;
            } else if (requestedTiers == DurabilityTier.NONE || !ackRegistry.isEnabled()) {
                grantedTiers = DurabilityTier.NONE;
            } else {
                // All or nothing: grant the full requested set or nothing, so a
                // client that asked for "replicated" is never downgraded to a
                // local-only guarantee. The legacy "true" request means REPLICATED,
                // so an OSS server denies it, as released servers do.
                grantedTiers = ackRegistry.isTierSetAvailable(requestedTiers & DurabilityTier.TIERS_MASK)
                        ? requestedTiers
                        : DurabilityTier.NONE;
            }
            boolean durableAckEnabled = grantedTiers != DurabilityTier.NONE;
            // Echo the granted set ("local", "replicated" or "local,replicated");
            // a legacy "true" grant echoes "enabled", the token released clients
            // expect. Omit the header when nothing is granted.
            Utf8Sequence durableAckConfirmToken = DurabilityTier.responseToken(grantedTiers);
            Utf8Sequence schemaHeader = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_REQUEST_SCHEMA);
            boolean schemaEnabled = schemaHeader != null
                    && Utf8s.equalsIgnoreCaseAscii(schemaHeader, QwpIngressHttpProcessor.HEADER_VALUE_SCHEMA_ENABLED);
            // Echo the subprotocol whenever it was offered, enabled or not. The
            // token confirms the browser negotiation dialect, NOT the capability:
            // a browser fails the whole connection when it offered a subprotocol
            // and the 101 names none, so gating the echo on durableAckEnabled
            // would destroy the connection the client needs in order to be told
            // that durable ACK is unavailable. The verdict rides the SERVER_INFO
            // frame below as SERVER_INFO_CAP_DURABLE_ACK instead. RFC 6455 is
            // satisfied either way -- we still never name a token the client did
            // not offer.
            Utf8Sequence browserHandshake = requestHeader.getUrlParam(
                    QwpIngressHttpProcessor.URL_PARAM_QWP_BROWSER_HANDSHAKE);
            // Either browser carrier pulls the frame: a client that only wants
            // durable ACK must not also have to pass qwp_browser_handshake=v1 to
            // learn whether it got it.
            boolean browserServerInfoRequested = effectiveMaxBatchSize > 0
                    && ((browserHandshake != null && Utf8s.equalsAscii("v1", browserHandshake))
                    || durableAckWebSocketProtocolRequested);
            if (durableAckWebSocketProtocolRequested && !durableAckEnabled) {
                LOG.info().$("QWP durable ACK requested over the browser subprotocol but the registry is disabled [fd=")
                        .$(context.getFd()).I$();
            }
            int requiredHandshakeSize = QwpIngressHttpProcessor.responseSize(
                    acceptKey, negotiatedVersion, null, durableAckConfirmToken, roleBytes,
                    effectiveMaxBatchSizeBytes, sessionCookieValueBytes,
                    durableAckWebSocketProtocolRequested, isQwpV1WebSocketProtocolSelected, schemaEnabled, ownedByEcho,
                    managedFormatBytes, managedBindingBytes);
            if (browserServerInfoRequested) {
                requiredHandshakeSize += BROWSER_SERVER_INFO_WS_FRAME_BYTES;
            }
            if (requiredHandshakeSize > bufferSize) {
                throw responseDoesNotFitSendBuffer(context.getFd(), "101 handshake response", bufferSize, requiredHandshakeSize);
            }

            // Initialize or get the ILP processor state for this connection only after
            // confirming the 101 response fits in the raw HTTP send buffer.
            QwpIngressProcessorState state = LV.get(context);
            if (state == null) {
                state = new QwpIngressProcessorState(
                        recvBufferSize,
                        maxResponseContentLength,
                        engine,
                        httpConfiguration.getLineHttpProcessorConfiguration()
                );
                LV.set(context, state);
            } else {
                state.clear();
            }
            state.of(context.getFd(), context.getSecurityContext());
            state.setNegotiatedVersion((byte) negotiatedVersion);
            state.setDurableAckEnabled(durableAckEnabled);
            state.setDurableAckTiers(grantedTiers);
            state.setSchemaEnabled(schemaEnabled);

            // Write the 101 Switching Protocols response (reuse the pre-computed accept key)
            int bytesWritten = QwpIngressHttpProcessor.writeResponse(
                    bufferAddr, acceptKey, negotiatedVersion, null, durableAckConfirmToken, roleBytes,
                    effectiveMaxBatchSizeBytes, sessionCookieValueBytes,
                    durableAckWebSocketProtocolRequested, isQwpV1WebSocketProtocolSelected, schemaEnabled, ownedByEcho,
                    managedFormatBytes, managedBindingBytes);
            if (bytesWritten <= 0) {
                throw responseDoesNotFitSendBuffer(context.getFd(), "101 handshake response", bufferSize, requiredHandshakeSize);
            }
            if (browserServerInfoRequested) {
                int serverInfoBytes = writeBrowserServerInfoFrame(
                        bufferAddr + bytesWritten,
                        bufferSize - bytesWritten,
                        effectiveMaxBatchSize,
                        durableAckEnabled
                );
                if (serverInfoBytes < 0) {
                    throw responseDoesNotFitSendBuffer(context.getFd(), "101 handshake response", bufferSize, requiredHandshakeSize);
                }
                bytesWritten += serverInfoBytes;
            }
            state.setManagedSession(managedSession);
            sessionAttached = true;
            // The HttpRequestProcessor contract forbids PeerIsSlowToReadException
            // from onHeadersReady, so we defer the raw-socket send to
            // onRequestComplete where PISR propagates cleanly into the framework's
            // park-on-write path. State carries the byte count across the two
            // calls (the framework invokes them back-to-back in handleClientRecv).
            // Without this deferral a small send-fragmentation cap (e.g.
            // DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE=125 with a ~220-byte
            // response) would partial-send and silently drop the rest, leaving
            // the client waiting on a handshake that never completes.
            state.setPendingHandshakeBytes(bytesWritten);
            state.setHandshakeFlushPending(true);
        } finally {
            if (managedSession != null && !sessionAttached) {
                closeManagedSessionQuietly(context.getFd(), managedSession);
            }
        }
    }

    @Override
    public void onRequestComplete(HttpConnectionContext context)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        RejectFlushTracker rejectTracker = REJECT_FLUSH.get(context);
        if (rejectTracker != null && rejectTracker.pendingBytes > 0) {
            // Flush the deferred 400 / 426 / 421 reject body. PISR propagates
            // into the framework's park-on-write path; resumeSend picks the
            // residual flush back up and disconnects after the last byte.
            // pendingBytes stays non-zero until the send returns normally so
            // resumeSend can recognise that it is still in the reject path.
            HttpRawSocket rawSocket = context.getRawResponseSocket();
            rawSocket.send(rejectTracker.pendingBytes);
            rejectTracker.pendingBytes = 0;
            // Send completed in a single call. Throw HttpException so
            // handleClientRecv tears the connection down after the reject body
            // has fully landed on the wire.
            throw HttpException.instance("WebSocket upgrade rejected");
        }
        QwpIngressProcessorState state = LV.get(context);
        if (state == null || !state.isHandshakeFlushPending()) {
            // Either we're already past the handshake (post-protocol-switch
            // onRequestComplete after a recv cycle) or onHeadersReady
            // short-circuited (validation error / role reject) without
            // setting the deferred flush.
            if (state != null && state.isWsHandshakeSent()) {
                LOG.debug().$("WebSocket handshake complete, ready for frames [fd=").$(context.getFd()).I$();
            }
            return;
        }
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        // rawSocket.send may park us when send fragmentation forces a
        // multi-fragment write. PISR propagates to handleClientRecv which
        // parks the connection for write and schedules resumeSend; resumeSend
        // finalises the protocol switch after the rest of the handshake
        // bytes flush.
        rawSocket.send(state.getPendingHandshakeBytes());
        finalizeHandshake(context, state);
    }

    @Override
    public void parkRequest(HttpConnectionContext context, boolean pausedQuery) {
        // WebSocket connections don't park like normal HTTP requests
    }

    @Override
    public boolean processServiceAccountCookie(HttpConnectionContext context, SecurityContext securityContext) {
        return context.getCookieHandler().processServiceAccountCookie(context, securityContext);
    }

    /**
     * Receives and processes WebSocket frames until the socket would block or the dispatcher turn
     * has used up its time, see {@link HttpConnectionContext#hasRecvTurnTimeLeft()}. It always
     * receives at least once.
     */
    @Override
    public void resumeRecv(HttpConnectionContext context) throws PeerIsSlowToWriteException, ServerDisconnectException, PeerIsSlowToReadException {
        // Ensure state is available
        QwpIngressProcessorState state = LV.get(context);
        if (state == null) {
            LOG.error().$("WebSocket resumeRecv but no state available [fd=").$(context.getFd()).I$();
            throw ServerDisconnectException.INSTANCE;
        }

        // This is called when there's data to read on a protocol-switched connection
        Socket socket = context.getSocket();
        long recvBuffer = context.getRecvBuffer();
        int recvBufferSize = context.getRecvBufferSize();

        // Post-CLOSE read-drain (see gracefulCloseAndDrain): the fatal CLOSE and
        // FIN are out; inbound bytes are frames the client pipelined before it
        // observed them. Consume and discard so the fd close cannot race those
        // in-flight bytes into an RST that destroys the final ACK/durable-ACK +
        // CLOSE still queued unread in the peer's receive buffer. Exit on the
        // peer's close (FIN/RST -- the peer provably consumed or abandoned the
        // goodbye) or on the bounded drain deadline; a fully silent peer is
        // reaped by the transport idle timeout.
        if (state.isCloseDraining()) {
            if (state.isCloseDrainExpired()) {
                LOG.info().$("close drain deadline expired, disconnecting [fd=").$(context.getFd()).I$();
                throw ServerDisconnectException.INSTANCE;
            }
            try {
                int bytesDrained = 0;
                int drained;
                int recvCount = 0;
                while (true) {
                    int cap = Math.min(recvBufferSize, CLOSE_DRAIN_BYTE_BUDGET - bytesDrained);
                    if (cap <= 0) {
                        throw PeerIsSlowToWriteException.INSTANCE;
                    }
                    drained = socket.recv(recvBuffer, cap);
                    if (drained <= 0) {
                        break;
                    }
                    bytesDrained += drained;
                    // A continuously readable peer never leaves this loop, so
                    // poll expiry after every positive recv rather than waiting
                    // for the next dispatcher entry.
                    if (state.isCloseDrainExpired()) {
                        LOG.info().$("close drain deadline expired, disconnecting [fd=").$(context.getFd()).I$();
                        throw ServerDisconnectException.INSTANCE;
                    }
                    if (++recvCount >= CLOSE_DRAIN_MAX_RECV_PER_DISPATCH) {
                        // Per-dispatch syscall quantum exhausted while the socket
                        // remains readable. PISW re-arms the fd for read and lets
                        // the worker service other connections first.
                        throw PeerIsSlowToWriteException.INSTANCE;
                    }
                }
                if (drained < 0) {
                    LOG.debug().$("peer closed during close drain [fd=").$(context.getFd()).I$();
                    throw ServerDisconnectException.INSTANCE;
                }
            } catch (ServerDisconnectException | PeerIsSlowToWriteException e) {
                throw e;
            } catch (Throwable e) {
                throw ServerDisconnectException.INSTANCE;
            }
            // Would-block: keep the drain parked; the caller re-registers for read.
            return;
        }

        try {
            if (state.hasPendingCloseEchoHalfClose() && state.isAwaitingCloseEcho()) {
                // The wait armed while the TLS socket still held ciphertext of
                // the CLOSE record, so FIN would have truncated it. The
                // dispatcher runs tlsIO on a socket it found writable before
                // publishing this operation, so retry now; halfCloseWriteSide
                // defers again if the tail is still there. Both conditions are
                // required so a stale flag cannot half-close a live connection;
                // the deferral flag is read first and is false for every ingest
                // connection, keeping the steady-state cost one field load.
                halfCloseWriteSide(context, state);
            }

            if (state.hasLostCloseEchoSync()) {
                // Frame sync died earlier in the wait (a too-big frame jammed
                // the recv machinery), so the CLOSE echo can never be parsed.
                // The connection now exists only to keep the socket drained --
                // the fd close must not RST the client's unread
                // [durable ack][CLOSE] tail -- and to poll the grace budget on
                // inbound activity. Consuming the bytes also stops the
                // edge-triggered oneshot re-arm from spinning on stale
                // readiness.
                checkCloseEchoWaitExpiry(context, state);
                discardInboundBytes(context, state);
                throw PeerIsSlowToWriteException.INSTANCE;
            }

            // Fairness: keep receiving until time is up for this turn, or we have sent the CLOSE frame
            do {
                int recvBufferLen = state.getRecvBufferLen();
                if (recvBufferLen >= recvBufferSize) {
                    if (state.isAwaitingCloseEcho()) {
                        // Recv buffer jammed mid-wait: the trailing frame can never
                        // complete, so frame sync is unrecoverable. Enter
                        // read-and-discard mode (see the gate above). This must not
                        // fall through to sendFatalClose: returning without
                        // consuming socket bytes leaves the edge-triggered oneshot
                        // re-arm re-firing immediately, busy-looping until expiry.
                        LOG.error().$("WebSocket recv buffer jammed during close echo wait, discarding inbound bytes [fd=")
                                .$(context.getFd()).I$();
                        state.onCloseEchoSyncLost();
                        state.setRecvBufferLen(0);
                        checkCloseEchoWaitExpiry(context, state);
                        discardInboundBytes(context, state);
                        throw PeerIsSlowToWriteException.INSTANCE;
                    }
                    // Buffer is full, but the parser still needs more data — the frame
                    // payload exceeds recv buffer capacity. Notify the client with
                    // a protocol-level CLOSE so it can distinguish "your frame is
                    // too big" from a generic network failure.
                    LOG.error().$("WebSocket frame too large for recv buffer [fd=").$(context.getFd())
                            .$(", bufferSize=").$(recvBufferSize).I$();
                    sendFatalClose(context, state,
                            WebSocketCloseCode.MESSAGE_TOO_BIG,
                            "frame payload exceeds receive buffer capacity");
                    return; // CLOSE sent (echo wait or drain armed) or parked for resume.
                }

                int remaining = recvBufferSize - recvBufferLen;
                int uncappedReadSize = Math.min(forceRecvFragmentationChunkSize, remaining);
                int readSize = uncappedReadSize;
                if (state.isAwaitingCloseEcho()) {
                    // Bound the RECEIVE, not the parse loop that follows. The echo
                    // is queued behind whatever the client pipelined ahead of it,
                    // so this cap bounds how many dispatcher turns the wait spends
                    // before it can see the echo, independent of the configured
                    // recv buffer. Leftover readiness re-fires the dispatcher, so
                    // the drain resumes next turn with a fresh budget.
                    //
                    // Capping the recv is also what keeps the wait re-entrant:
                    // processWebSocketFrames consumes every complete frame the read
                    // admitted, so the remainder is always ONE incomplete frame
                    // that genuinely needs more bytes. Breaking the parse loop early
                    // would instead park complete frames in user space, and both
                    // exits of handleProtocolSwitchedRecv end in an edge-triggered
                    // oneshot registration -- a peer that goes quiet after
                    // pipelining would never have the echo parsed.
                    readSize = Math.min(readSize, CLOSE_ECHO_FRAME_BYTE_BUDGET);
                }
                int read = socket.recv(recvBuffer + recvBufferLen, readSize);
                if (read < 0) {
                    // Connection closed
                    LOG.info().$("WebSocket peer disconnected [fd=").$(context.getFd()).I$();
                    throw ServerDisconnectException.INSTANCE;
                }

                if (read == 0) {
                    // No data available from kernel right now, hand back to dispatcher.
                    throw PeerIsSlowToWriteException.INSTANCE;
                }

                recvBufferLen += read;
                LOG.debug()
                        .$("WebSocket recv [fd=").$(context.getFd())
                        .$(", bytes=").$(read)
                        .$(", total=").$(recvBufferLen)
                        .I$();

                processWebSocketFrames(context, state, recvBuffer, recvBufferLen);

                if (read == readSize && (readSize < uncappedReadSize || read == forceRecvFragmentationChunkSize)) {
                    // The close-echo fairness cap or forced fragmentation cap may
                    // have left bytes in the kernel. Re-arm READ so another worker
                    // turn can continue after other connections receive service.
                    throw PeerIsSlowToWriteException.INSTANCE;
                }
            } while (context.hasRecvTurnTimeLeft() && !state.hasSentClose());

        } catch (ServerDisconnectException | PeerIsSlowToWriteException | PeerIsSlowToReadException e) {
            throw e;
        } catch (PeerDisconnectedException e) {
            LOG.info().$("WebSocket peer disconnected [fd=").$(context.getFd()).I$();
            throw ServerDisconnectException.INSTANCE;
        } catch (Throwable e) {
            LOG.error().$("WebSocket error [fd=").$(context.getFd()).$(", error=").$(e).I$();
            throw ServerDisconnectException.INSTANCE;
        }
    }

    @Override
    public void resumeSend(HttpConnectionContext context) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        try {
            resumeSend0(context);
        } catch (PeerDisconnectedException | PeerIsSlowToReadException | ServerDisconnectException e) {
            throw e;
        } catch (Throwable e) {
            // As in resumeRecv: an unexpected error disconnects, and onConnectionClosed frees the connection's
            // writers. Escaping, it would leave them checked out. The send path reaches the frame loop through
            // drainBufferedFrames, so a failed batch commit can throw here.
            LOG.error().$("WebSocket send error [fd=").$(context.getFd()).$(", error=").$(e).I$();
            throw ServerDisconnectException.INSTANCE;
        }
    }

    private void resumeSend0(HttpConnectionContext context) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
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

        QwpIngressProcessorState state = LV.get(context);
        if (state == null) {
            throw ServerDisconnectException.INSTANCE;
        }

        // If the 101 handshake response was parked mid-write (small send
        // fragmentation cap), flush the residual bytes first and finalise
        // the protocol switch. The connection is still in HTTP mode at this
        // point; finalizeHandshake() flips to WebSocket so the next recv
        // parses frames rather than HTTP.
        if (state.isHandshakeFlushPending()) {
            context.resumeResponseSend();
            finalizeHandshake(context, state);
            return;
        }

        boolean wasAwaitingCloseEcho = state.isAwaitingCloseEcho();
        // The continuations below finish only what the send buffer holds.
        finishStagedFrame(context, state);
        switch (state.getSendState()) {
            case QwpIngressProcessorState.SEND_STATE_READY -> {
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
                LOG.debug().$("Resumed ACK sent successfully [fd=").$(context.getFd())
                        .$(", upTo=").$(state.getLastAckedSequence()).I$();
                if (state.hasPendingAck()) {
                    trySendAck(context, state);
                }
                if (state.isDurableAckEnabled()) {
                    trySendDurableAck(context, state);
                }
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
                LOG.debug().$("Resumed durable ACK sent successfully [fd=").$(context.getFd()).I$();
                trySendDurableAck(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ERROR -> {
                context.resumeResponseSend();
                LOG.debug().$("Resumed error response sent successfully [fd=").$(context.getFd()).I$();
                state.onResumeErrorComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_ERROR -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
                LOG.debug().$("Resumed ACK sent successfully [fd=").$(context.getFd())
                        .$(", upTo=").$(state.getLastAckedSequence()).I$();
                sendDeferredErrorResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
                LOG.debug().$("Resumed durable ACK sent successfully [fd=").$(context.getFd()).I$();
                sendDeferredErrorResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_CLOSE -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
                LOG.debug().$("Resumed ACK sent before fatal close [fd=").$(context.getFd())
                        .$(", upTo=").$(state.getLastAckedSequence()).I$();
                finishDeferredFatalClose(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
                LOG.debug().$("Resumed durable ACK sent before fatal close [fd=").$(context.getFd()).I$();
                finishDeferredFatalClose(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DRAIN_THEN_CLOSE -> {
                context.resumeResponseSend();
                state.onResumeDrainComplete();
                LOG.debug().$("Resumed parked response drained before fatal close [fd=").$(context.getFd()).I$();
                finishDeferredFatalClose(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_CLOSE -> {
                context.resumeResponseSend();
                // Return the send machine to READY before arming the echo
                // wait. Every other entry into the wait leaves READY behind;
                // the central causal-boundary check below then observes the
                // transition and discards bytes buffered before this CLOSE.
                state.onResumeCloseComplete();
                LOG.debug().$("Resumed CLOSE frame sent [fd=").$(context.getFd()).I$();
                finishServerFatalClose(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_CLOSE_RESPONSE -> {
                context.resumeResponseSend();
                LOG.debug().$("Resumed close response sent [fd=").$(context.getFd()).I$();
                // Close response to a client-initiated CLOSE: the client's
                // CLOSE is already consumed, so the RFC 6455 handshake is
                // complete the moment the response tail lands. No echo can
                // ever arrive; tear down immediately (RFC 6455 s5.5.1: the
                // server closes the TCP connection first).
                gracefulCloseAndDisconnect(context);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
                LOG.debug().$("Resumed ACK sent before client close response [fd=").$(context.getFd())
                        .$(", upTo=").$(state.getLastAckedSequence()).I$();
                finishClientCloseResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
                LOG.debug().$("Resumed durable ACK sent before client close response [fd=").$(context.getFd()).I$();
                finishClientCloseResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_PONG -> {
                context.resumeResponseSend();
                state.onResumePongComplete();
                LOG.debug().$("Resumed pong frame sent [fd=").$(context.getFd()).I$();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_SCHEMA -> {
                context.resumeResponseSend();
                state.onResumeSchemaComplete();
                assert !state.isRoleChangeCloseDeferred();
                if (engine.isReadOnlyMode() && !engine.getConfiguration().isReadOnlyInstance()) {
                    roleChangeCloseWithUploadGrace(context, state, CairoException.READ_ONLY_ACCESS_MESSAGE);
                    break;
                }
                if (state.hasPendingAck()) {
                    trySendAck(context, state);
                }
                if (state.isDurableAckEnabled()) {
                    trySendDurableAck(context, state);
                }
            }
            default -> {
                LOG.critical().$("Invalid WebSocket send state [fd=").$(context.getFd())
                        .$(", state=").$(state.getSendState()).I$();
                throw ServerDisconnectException.INSTANCE;
            }
        }
        if (!wasAwaitingCloseEcho && state.isAwaitingCloseEcho()) {
            // Any buffered bytes came from the recv that initiated the send
            // continuation and therefore predate the server CLOSE. They cannot
            // contain its echo. Drop them before drainBufferedFrames to avoid
            // unbounded parsing and a false handshake completion on a
            // pre-CLOSE client frame. This covers every continuation that can
            // synchronously send CLOSE, not only RESUME_CLOSE.
            state.setRecvBufferLen(0);
        }
        drainBufferedFrames(context, state);
    }

    private static int badRequestResponseSize(String reason) {
        byte[] precomputed = precomputedBadRequestResponse(reason);
        if (precomputed != null) {
            return precomputed.length;
        }
        return badRequestResponseSize(reason.getBytes(StandardCharsets.UTF_8).length);
    }

    private static int badRequestResponseSize(int reasonByteCount) {
        return textResponseSize(BAD_REQUEST_PREFIX, reasonByteCount);
    }

    private static void closeManagedSessionQuietly(long fd, QwpManagedUpgradeValidator.ManagedQwpSession session) {
        try {
            session.close();
        } catch (Throwable th) {
            LOG.error().$("failed to close managed QWP session [fd=").$(fd).$(", error=").$(th).I$();
        }
    }

    private static void finalizeHandshake(HttpConnectionContext context, QwpIngressProcessorState state) {
        state.setWsHandshakeSent(true);
        state.setHandshakeFlushPending(false);
        state.setPendingHandshakeBytes(0);
        LOG.info().$("WebSocket handshake sent [fd=").$(context.getFd()).I$();
        // Switch to WebSocket protocol -- the framework now routes recvs to
        // resumeRecv (frame parser) instead of HTTP request parsing.
        context.switchProtocol();
    }

    /**
     * Finishes a staged frame whose send blocked: first the part the send buffer holds, then
     * the staged rest. Must run before anything else goes out, so that nothing interleaves
     * with the frame.
     */
    private static void finishStagedFrame(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (state.hasStagedFrame()) {
            context.resumeResponseSend();
            sendStagedFrame(context, state);
        }
    }

    /**
     * Returns the address to write a server frame of {@code frameSize} bytes to: the send
     * buffer, or, when the frame does not fit it, the connection's staging memory. An ack
     * names every table it covers, so it can outgrow a lowered {@code http.send.buffer.size}.
     */
    private static long reserveFrame(HttpConnectionContext context, QwpIngressProcessorState state, int frameSize)
            throws PeerDisconnectedException {
        final HttpRawSocket rawSocket = context.getRawResponseSocket();
        if (frameSize <= rawSocket.getBufferSize()) {
            return rawSocket.getBufferAddress();
        }
        try {
            return state.stageFrame(frameSize);
        } catch (CairoException e) {
            LOG.critical().$("cannot stage response frame larger than send buffer [fd=").$(context.getFd())
                    .$(", frameSize=").$(frameSize)
                    .$(", bufferSize=").$(rawSocket.getBufferSize())
                    .$(", error=").$((Throwable) e).I$();
            throw PeerDisconnectedException.INSTANCE;
        }
    }

    /**
     * False for a frame that can never join a commit batch. See the commit batch
     * fields of {@link QwpIngressProcessorState} for how batching works.
     */
    private static boolean isCommitBatchCandidate(long payload, int length) {
        return length >= QwpConstants.HEADER_SIZE
                && !QwpMessageHeader.isDeferCommit(payload, length)
                && !QwpMessageHeader.isDurableAckPoll(payload, length);
    }

    private static void logCommitBatchFailed(HttpConnectionContext context, long firstSeq, long seq, CharSequence errorMessage) {
        LOG.error().$("WebSocket commit batch failed [fd=").$(context.getFd())
                .$(", firstSeq=").$(firstSeq)
                .$(", seq=").$(seq)
                .$(", error=").$safe(errorMessage).I$();
    }

    private static String managedStatusPhrase(int status) {
        return switch (status) {
            case 400 -> "Bad Request";
            case 401 -> "Unauthorized";
            case 403 -> "Forbidden";
            case 409 -> "Conflict";
            case 413 -> "Payload Too Large";
            case 421 -> "Misdirected Request";
            case 422 -> "Unprocessable Entity";
            case 429 -> "Too Many Requests";
            case 500 -> "Internal Server Error";
            case 503 -> "Service Unavailable";
            default -> "Error";
        };
    }

    private static byte[] precomputeBadRequestResponse(String reason) {
        byte[] reasonBytes = reason.getBytes(StandardCharsets.US_ASCII);
        byte[] contentLengthBytes = Integer.toString(reasonBytes.length).getBytes(StandardCharsets.US_ASCII);
        byte[] result = new byte[BAD_REQUEST_PREFIX.length + contentLengthBytes.length
                + HTTP_HEADER_END.length + reasonBytes.length];
        int offset = 0;
        System.arraycopy(BAD_REQUEST_PREFIX, 0, result, offset, BAD_REQUEST_PREFIX.length);
        offset += BAD_REQUEST_PREFIX.length;
        System.arraycopy(contentLengthBytes, 0, result, offset, contentLengthBytes.length);
        offset += contentLengthBytes.length;
        System.arraycopy(HTTP_HEADER_END, 0, result, offset, HTTP_HEADER_END.length);
        offset += HTTP_HEADER_END.length;
        System.arraycopy(reasonBytes, 0, result, offset, reasonBytes.length);
        return result;
    }

    /**
     * Whether a complete binary frame's payload is a QWP schema control message:
     * it carries the QWP magic and the control flag. Reads through
     * {@code maskKey} (0 for an unmasked payload), so the receive loop can
     * classify a frame before unmasking it.
     * <p>
     * The magic check keeps non-QWP payloads on the data path: an ILP line such
     * as "cpu,host=..." has 'o' (0x6f) at the flags offset, which sets the
     * control bit. The data path answers it with a parse NACK instead of closing
     * the connection. The check does not demand a whole header, so a control
     * frame truncated to its first six bytes still reaches handleSchemaControl(),
     * which rejects it as malformed instead of the data path acking it.
     */
    private static boolean isSchemaControlFrame(long payload, int length, int maskKey) {
        if (length < Integer.BYTES) {
            return false;
        }
        final int magic = (unmaskedByte(payload, 0, maskKey) & 0xFF)
                | (unmaskedByte(payload, 1, maskKey) & 0xFF) << 8
                | (unmaskedByte(payload, 2, maskKey) & 0xFF) << 16
                | (unmaskedByte(payload, 3, maskKey) & 0xFF) << 24;
        return magic == QwpConstants.MAGIC_MESSAGE
                && length > QwpConstants.HEADER_OFFSET_FLAGS
                && (unmaskedByte(payload, QwpConstants.HEADER_OFFSET_FLAGS, maskKey) & QwpConstants.FLAG_CONTROL) != 0;
    }

    // The mask key is big-endian: its most significant byte masks payload byte 0.
    private static byte unmaskedByte(long payload, int index, int maskKey) {
        return (byte) (Unsafe.getByte(payload + index) ^ (maskKey >>> ((3 - (index & 3)) << 3)));
    }

    /**
     * Largest payload a response frame may carry in a send buffer of the given
     * size, leaving room for the frame header that payload size implies.
     */
    private static int maxWebSocketPayload(int bufferSize) {
        if (bufferSize >= 0x10000 + WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE) {
            return Math.min(QwpSchemaControl.MAX_MESSAGE_SIZE, bufferSize - WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE);
        }
        if (bufferSize >= 126 + 4) {
            return Math.min(0xffff, bufferSize - 4);
        }
        return Math.min(125, Math.max(0, bufferSize - 2));
    }

    // Returns the pre-built 400 response for an ERROR_ constant that
    // QwpIngressHttpProcessor.validateHandshake returns, or for
    // ERROR_INVALID_OWNED_BY of negotiateOwnedBy, and null for any other text.
    // The switch matches by String equality, not by reference. The returned
    // byte[] is shared and read-only -- copy bytes into the response buffer,
    // do not mutate.
    private static byte[] precomputedBadRequestResponse(String validationError) {
        if (validationError == null) {
            return null;
        }
        return switch (validationError) {
            case QwpIngressHttpProcessor.ERROR_CONNECTION_MUST_CONTAIN_UPGRADE ->
                    BAD_REQUEST_RESPONSE_CONNECTION_MUST_CONTAIN_UPGRADE;
            case QwpIngressHttpProcessor.ERROR_CROSS_ORIGIN_NOT_ALLOWED ->
                    BAD_REQUEST_RESPONSE_CROSS_ORIGIN_NOT_ALLOWED;
            case QwpIngressHttpProcessor.ERROR_INVALID_OWNED_BY -> BAD_REQUEST_RESPONSE_INVALID_OWNED_BY;
            case QwpIngressHttpProcessor.ERROR_INVALID_SEC_WEBSOCKET_KEY ->
                    BAD_REQUEST_RESPONSE_INVALID_SEC_WEBSOCKET_KEY;
            case QwpIngressHttpProcessor.ERROR_INVALID_UPGRADE_HEADER_VALUE ->
                    BAD_REQUEST_RESPONSE_INVALID_UPGRADE_HEADER_VALUE;
            case QwpIngressHttpProcessor.ERROR_MISSING_CONNECTION_HEADER ->
                    BAD_REQUEST_RESPONSE_MISSING_CONNECTION_HEADER;
            case QwpIngressHttpProcessor.ERROR_MISSING_SEC_WEBSOCKET_KEY_HEADER ->
                    BAD_REQUEST_RESPONSE_MISSING_SEC_WEBSOCKET_KEY_HEADER;
            case QwpIngressHttpProcessor.ERROR_MISSING_UPGRADE_HEADER -> BAD_REQUEST_RESPONSE_MISSING_UPGRADE_HEADER;
            default -> null;
        };
    }

    private static HttpException responseDoesNotFitSendBuffer(long fd, CharSequence responseType, int bufferSize, int requiredSize) {
        LOG.error().$("WebSocket ").$safe(responseType).$(" does not fit send buffer [fd=").$(fd)
                .$(", required=").$(requiredSize)
                .$(", available=").$(bufferSize).I$();
        return HttpException.instance("WebSocket ").put(responseType)
                .put(" does not fit send buffer [required=").put(requiredSize)
                .put(", available=").put(bufferSize)
                .put(']');
    }

    private static byte responseStatusOf(QwpIngressProcessorState state) {
        return switch (state.getStatus()) {
            case PARSE_ERROR -> STATUS_PARSE_ERROR;
            case SCHEMA_MISMATCH -> STATUS_SCHEMA_MISMATCH;
            case SECURITY_ERROR -> STATUS_SECURITY_ERROR;
            case INTERNAL_ERROR -> STATUS_INTERNAL_ERROR;
            case DICTIONARY_GAP -> STATUS_DICTIONARY_GAP;
            default -> STATUS_WRITE_ERROR;
        };
    }

    /**
     * Returns the subprotocol the 101 response names for a browser offer:
     * durable ACK when offered, otherwise questdb.qwp.v1 when offered, otherwise
     * null. The credential gate accepts exactly the offers this selects.
     */
    private static Utf8Sequence selectBrowserWebSocketProtocol(Utf8Sequence offeredProtocols) {
        if (QwpIngressHttpProcessor.containsWebSocketProtocol(
                offeredProtocols, QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_DURABLE_ACK)) {
            return QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_DURABLE_ACK;
        }
        if (QwpIngressHttpProcessor.containsWebSocketProtocol(
                offeredProtocols, QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_V1)) {
            return QwpIngressHttpProcessor.WEBSOCKET_PROTOCOL_QWP_V1;
        }
        return null;
    }

    /**
     * Sends the frame of {@code frameSize} bytes written to the address {@link #reserveFrame}
     * returned: whole from the send buffer, or in pieces when reserveFrame staged it.
     */
    private static void sendFrame(HttpConnectionContext context, QwpIngressProcessorState state, int frameSize)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (state.hasStagedFrame()) {
            sendStagedFrame(context, state);
        } else {
            context.getRawResponseSocket().send(frameSize);
        }
    }

    /**
     * Copies the staged frame to the send buffer and sends it, one buffer at a time. When a
     * send blocks, the send buffer keeps the unsent part of its piece, the rest stays staged,
     * and the caller parks the send state; {@link #finishStagedFrame} resumes from there.
     */
    private static void sendStagedFrame(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpRawSocket rawSocket = context.getRawResponseSocket();
        while (state.hasStagedFrame()) {
            final int count = Math.min(rawSocket.getBufferSize(), state.getStagedFrameRemaining());
            Vect.memcpy(rawSocket.getBufferAddress(), state.getStagedFrameCopyAddress(), count);
            state.onStagedFrameCopied(count);
            rawSocket.send(count);
        }
    }

    // Stages a 403 Forbidden upgrade rejection with reason as its body. Allocates, which only a rejected upgrade
    // pays for.
    private static void stageForbiddenReject(HttpConnectionContext context, long bufferAddr, int bufferSize, String reason) {
        final byte[] reasonBytes = reason.getBytes(StandardCharsets.UTF_8);
        final int requiredSize = textResponseSize(FORBIDDEN_PREFIX, reasonBytes.length);
        if (requiredSize > bufferSize) {
            throw responseDoesNotFitSendBuffer(context.getFd(), "403 forbidden response", bufferSize, requiredSize);
        }
        stageReject(context, writeTextResponse(bufferAddr, FORBIDDEN_PREFIX, reasonBytes));
    }

    private static void stageManagedReject(
            HttpConnectionContext context,
            long bufferAddr,
            int bufferSize,
            int httpStatus,
            String errorCode,
            String reason,
            byte[] sessionCookieValueBytes
    ) {
        final String safeCode = errorCode != null && !errorCode.isEmpty() ? errorCode : "invalid_message";
        final String safeReason = reason != null ? reason : safeCode;
        final byte[] reasonBytes = safeReason.getBytes(StandardCharsets.UTF_8);
        final StringBuilder headerBuilder = new StringBuilder(192);
        headerBuilder.append("HTTP/1.1 ").append(httpStatus).append(' ').append(managedStatusPhrase(httpStatus)).append("\r\n")
                .append("Connection: close\r\n")
                .append("Cache-Control: no-store\r\n")
                .append("Content-Type: text/plain\r\n")
                .append(QwpManagedUpgradeValidator.HEADER_ERROR_CODE).append(": ").append(safeCode).append("\r\n");
        if (sessionCookieValueBytes != null) {
            headerBuilder.append("Set-Cookie: ").append(HttpConstants.SESSION_COOKIE_NAME).append('=');
            for (byte b : sessionCookieValueBytes) {
                headerBuilder.append((char) (b & 0xFF));
            }
            headerBuilder.append("\r\n");
        }
        headerBuilder.append("Content-Length: ").append(reasonBytes.length).append("\r\n\r\n");
        final byte[] headerBytes = headerBuilder.toString().getBytes(StandardCharsets.US_ASCII);
        final int requiredSize = headerBytes.length + reasonBytes.length;
        if (requiredSize > bufferSize) {
            throw responseDoesNotFitSendBuffer(context.getFd(), "managed upgrade reject response", bufferSize, requiredSize);
        }
        Unsafe.copyMemory(headerBytes, Unsafe.BYTE_OFFSET, null, bufferAddr, headerBytes.length);
        Unsafe.copyMemory(reasonBytes, Unsafe.BYTE_OFFSET, null, bufferAddr + headerBytes.length, reasonBytes.length);
        stageReject(context, requiredSize);
    }

    private static void stageReject(HttpConnectionContext context, int bytesWritten) {
        RejectFlushTracker tracker = REJECT_FLUSH.get(context);
        if (tracker == null) {
            tracker = new RejectFlushTracker();
            REJECT_FLUSH.set(context, tracker);
        }
        tracker.pendingBytes = bytesWritten;
    }

    // Stages a 421 Misdirected Request upgrade rejection that names the node's role in X-QuestDB-Role, which a
    // client takes for a node that does not accept writes for now: it walks on to the next endpoint and retries.
    private static void stageRoleReject(
            HttpConnectionContext context,
            long bufferAddr,
            int bufferSize,
            byte role,
            byte[] sessionCookieValueBytes
    ) {
        final byte[] roleBytes = QwpEgressMsgKind.roleNameBytes(role);
        final int rejectSize = QwpIngressHttpProcessor.misdirectedRequestWithRoleSize(roleBytes, sessionCookieValueBytes);
        if (rejectSize > bufferSize) {
            throw responseDoesNotFitSendBuffer(context.getFd(), "421 ingress role-reject response", bufferSize, rejectSize);
        }
        final int rejectBytes = QwpIngressHttpProcessor.writeMisdirectedRequestWithRole(
                bufferAddr,
                bufferSize,
                roleBytes,
                sessionCookieValueBytes
        );
        if (rejectBytes <= 0) {
            throw responseDoesNotFitSendBuffer(context.getFd(), "421 ingress role-reject response", bufferSize, rejectSize);
        }
        // Same deferral rationale as the 400 / 426 paths: a small
        // send-fragmentation cap would otherwise drop the second-fragment
        // send of the 421 body and disconnect the client before it could
        // see the X-QuestDB-Role header that tells it where to retry.
        stageReject(context, rejectBytes);
        LOG.info().$("ingress upgrade rejected by role [fd=").$(context.getFd())
                .$(", role=").$safe(QwpEgressMsgKind.roleName(role)).I$();
    }

    private static int textResponseSize(byte[] prefix, int reasonByteCount) {
        return prefix.length
                + Integer.toString(reasonByteCount).length()
                + HTTP_HEADER_END.length
                + reasonByteCount;
    }

    // Writes prefix, a status line and headers ending with an open Content-Length header, then the length
    // and the body. The caller checks that the response fits, see textResponseSize().
    private static int writeTextResponse(long buffer, byte[] prefix, byte[] reasonBytes) {
        int offset = 0;
        for (byte b : prefix) {
            Unsafe.putByte(buffer + offset++, b);
        }
        for (byte b : Integer.toString(reasonBytes.length).getBytes(StandardCharsets.US_ASCII)) {
            Unsafe.putByte(buffer + offset++, b);
        }
        for (byte b : HTTP_HEADER_END) {
            Unsafe.putByte(buffer + offset++, b);
        }
        for (byte b : reasonBytes) {
            Unsafe.putByte(buffer + offset++, b);
        }
        return offset;
    }

    /**
     * Enters the RFC 6455 close handshake wait after a role-change CLOSE has
     * been fully sent, when that CLOSE carried the exactly-once contract:
     * durable-ack mode, a role-change close initiated, and a final durable ack
     * (flushed immediately before the CLOSE) covering every committed seqTxn.
     * <p>
     * Closing the fd immediately races the client's receive path: in-flight
     * client frames the server never reads make the close abortive (RST), and
     * the RST discards the client's unread [durable ack][CLOSE] tail. Its
     * replay watermark then never advances and it replays its whole corpus to
     * the promoted replica -- duplicates on tables without DEDUP UPSERT KEYS.
     * Holding the fd open until the echo (or FIN) arrives proves the client
     * consumed the stream up to our CLOSE, final durable ack included
     * (RFC 6455 s5.5.1 echoes before dispatching the close to its handler).
     * <p>
     * Grace-expired closes (un-acked durable work; the duplicate alarm has
     * already fired) and non-durable-ack connections keep the immediate
     * teardown: there is no delivery guarantee left to protect.
     * <p>
     * Arming half-closes the write side like the sibling teardowns do, except
     * behind a pending TLS write ({@link #halfCloseWriteSide}). FIN matters
     * more here than elsewhere: the grace budget
     * ({@link QwpIngressProcessorState#CLOSE_ECHO_WAIT_GRACE_MICROS}) is polled
     * only on inbound recv re-entry, so a peer that reads our CLOSE and falls
     * silent generates no further event and would pin the fd, dispatcher slot,
     * buffers and checked-out WAL writers until the transport idle reaper fires
     * -- for every connection at once at a mass demote. The half-close turns
     * that silence into an event: the peer reads EOF, closes, and its FIN
     * completes the wait on the next dispatch.
     *
     * @return true when the echo wait was entered and the caller must NOT
     * disconnect; false when the caller should proceed with the immediate
     * teardown
     */
    private boolean beginCloseEchoWaitIfEligible(HttpConnectionContext context, QwpIngressProcessorState state) {
        // Decided from local pending state, NOT a fresh registry read.
        // sendFatalClose flushed the final durable ack (T1) immediately before
        // this call, so empty pending maps mean that ack leaves no replay
        // window. Re-querying the registry would instead see a watermark the
        // concurrent demote drain may have advanced in (T1, now]: on the
        // grace-expired path that late advance would arm the wait with pending
        // work still in the maps, stranding a durable-ack frame behind our
        // CLOSE (RFC 6455 permits nothing after it) and holding a 5s wait open
        // on the path that must tear down immediately.
        if (state.isDurableAckEnabled()
                && state.isRoleChangeCloseInitiated()
                && !state.hasPendingDurableWork()) {
            // Half-close behind the CLOSE frame (see javadoc). RFC 6455 s5.5.1
            // permits no frame after our CLOSE, so nothing is lost by giving up
            // the write side, and the FIN prompts a conformant peer to close
            // promptly. Only an RST discards a receive queue, so the peer still
            // parses the buffered CLOSE before it can observe EOF.
            halfCloseWriteSide(context, state);
            state.beginCloseEchoWait();
            LOG.info().$("role-change CLOSE sent, awaiting client close echo [fd=").$(context.getFd()).I$();
            return true;
        }
        return false;
    }

    /**
     * Poll point for the close-echo wait: tears the connection down when the
     * grace budget is exhausted (availability over the duplicate guard, the
     * same trade the upload-grace expiry makes). A conformant client echoes
     * within one round trip, so expiry means a wedged peer. The deadline is
     * polled only on inbound events, so it bounds a peer that keeps talking
     * without echoing. A peer that answers neither the CLOSE nor the FIN
     * generates no event to poll on and remains the transport reaper's to
     * collect -- the same policy the post-CLOSE drain and upload grace follow.
     */
    private void checkCloseEchoWaitExpiry(HttpConnectionContext context, QwpIngressProcessorState state)
            throws ServerDisconnectException {
        if (state.isCloseEchoWaitExpired()) {
            LOG.error().$("close echo wait expired; closing without delivery confirmation, client replay may duplicate [fd=")
                    .$(context.getFd()).I$();
            gracefulCloseAndDisconnect(context);
        }
    }

    /**
     * Read-and-discard loop for the sync-lost phase of the close-echo wait
     * ({@link QwpIngressProcessorState#hasLostCloseEchoSync()}): consumes the
     * kernel-buffered bytes using the recv buffer as scratch and throws them
     * away -- they are mid-frame garbage that can never be parsed. Draining
     * keeps the eventual fd close from turning abortive (RST) and stops the
     * edge-triggered oneshot re-arm from spinning on stale readiness.
     * <p>
     * Bounded per dispatch ({@link #CLOSE_ECHO_DISCARD_READ_BUDGET}) and
     * re-polls the grace deadline after every read: a peer that keeps the
     * kernel buffer non-empty keeps {@code recv() > 0}, so an unbounded loop
     * with a loop-external poll would pin this worker AND hold the wait open
     * past its budget. On exhaustion the caller re-arms for read and progress
     * continues dispatch-by-dispatch.
     * <p>
     * A negative read is the peer's FIN or a transport error; during the wait
     * the FIN is delivery confirmation, so that teardown is the success path.
     */
    private void discardInboundBytes(HttpConnectionContext context, QwpIngressProcessorState state)
            throws ServerDisconnectException {
        Socket socket = context.getSocket();
        long recvBuffer = context.getRecvBuffer();
        int recvBufferSize = context.getRecvBufferSize();
        int read;
        int reads = 0;
        int bytesDrained = 0;
        while (true) {
            // Both guards are per-dispatch: the read-count budget bounds
            // syscalls, the byte budget bounds copy work independently of
            // the configured recv buffer size (a count-only budget permits
            // reads x bufferSize bytes -- 16 MiB per dispatch at the 2 MiB
            // default). Cap each recv at the remaining byte budget.
            int cap = Math.min(recvBufferSize, CLOSE_ECHO_DISCARD_BYTE_BUDGET - bytesDrained);
            if (cap <= 0) {
                LOG.debug().$("WebSocket close-echo discard byte budget exhausted, yielding worker [fd=")
                        .$(context.getFd()).I$();
                return;
            }
            read = socket.recv(recvBuffer, cap);
            if (read <= 0) {
                break;
            }
            bytesDrained += read;
            LOG.debug().$("WebSocket bytes discarded awaiting close echo [fd=").$(context.getFd())
                    .$(", bytes=").$(read).I$();
            // The poll must live INSIDE the loop: only here does a
            // continuously readable socket ever observe the deadline.
            checkCloseEchoWaitExpiry(context, state);
            if (++reads >= CLOSE_ECHO_DISCARD_READ_BUDGET) {
                LOG.debug().$("WebSocket close-echo discard budget exhausted, yielding worker [fd=")
                        .$(context.getFd()).I$();
                return;
            }
        }
        if (read < 0) {
            LOG.info().$("WebSocket peer disconnected during close echo wait [fd=").$(context.getFd()).I$();
            throw ServerDisconnectException.INSTANCE;
        }
    }

    private void drainBufferedFrames(HttpConnectionContext context, QwpIngressProcessorState state)
            throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        // isCloseDraining: a resume-path fatal close (finishDeferredFatalClose)
        // leaves the send state READY after the CLOSE flush; buffered frames are
        // pipelined pre-CLOSE input and must be discarded by the read-drain, not
        // processed against the engine.
        if (!state.isCloseDraining() && state.isSendReady() && state.getRecvBufferLen() > 0) {
            processWebSocketFrames(context, state, context.getRecvBuffer(), state.getRecvBufferLen());
        }
    }

    private void drainPendingResponse(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        // The branches below finish only what the send buffer holds.
        finishStagedFrame(context, state);
        switch (state.getSendState()) {
            case QwpIngressProcessorState.SEND_STATE_READY -> {
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ERROR -> {
                context.resumeResponseSend();
                state.onResumeErrorComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_ERROR -> {
                context.resumeResponseSend();
                state.onResumeAckComplete();
                sendDeferredErrorResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
                sendDeferredErrorResponse(context, state);
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE -> {
                // Teardown while a client-close continuation is parked: drain
                // the parked ack (the client's LAST cumulative ack) so a peer
                // that is still reading gets its watermark; the close
                // response is pointless mid-teardown and is skipped.
                context.resumeResponseSend();
                state.onResumeAckComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE -> {
                context.resumeResponseSend();
                state.onResumeDurableAckComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_ACK_THEN_CLOSE,
                 QwpIngressProcessorState.SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE,
                 QwpIngressProcessorState.SEND_STATE_RESUME_DRAIN_THEN_CLOSE,
                 QwpIngressProcessorState.SEND_STATE_RESUME_CLOSE,
                 QwpIngressProcessorState.SEND_STATE_RESUME_CLOSE_RESPONSE -> // The peer is voluntarily closing, but we have a fatal CLOSE
                // queued. The pending response will be torn down anyway, so
                // there is no value in attempting to flush the deferred CLOSE
                // frame on top of an in-flight ACK. Let the caller proceed.
                    LOG.debug().$("Pending fatal close superseded by peer close [fd=").$(context.getFd())
                            .$(", state=").$(state.getSendState()).I$();
            case QwpIngressProcessorState.SEND_STATE_RESUME_PONG -> {
                context.resumeResponseSend();
                state.onResumePongComplete();
            }
            case QwpIngressProcessorState.SEND_STATE_RESUME_SCHEMA -> {
                context.resumeResponseSend();
                state.onResumeSchemaComplete();
            }
            default -> {
                LOG.critical().$("Invalid WebSocket send state during close [fd=").$(context.getFd())
                        .$(", state=").$(state.getSendState()).I$();
                throw PeerDisconnectedException.INSTANCE;
            }
        }
    }

    /**
     * Resume-path completion of a deferred fatal CLOSE: flushes pending
     * cumulative/durable ack progress first, then emits the CLOSE frame — the
     * same ordering {@link #sendFatalClose} guarantees on the happy path.
     * <p>
     * This ordering carries the role-change close deferral's invariant
     * ({@link #roleChangeCloseWithUploadGrace}): the final durable ack must
     * precede the CLOSE frame, because a durable-ack store-and-forward client
     * advances its replay/trim watermark only on STATUS_DURABLE_ACK frames.
     * Emitting the CLOSE without it leaves the watermark stale, and on
     * reconnect the client replays batches this server (or the promoted
     * replica, via replication) already owns — duplicates on tables without
     * DEDUP UPSERT KEYS, precisely under send backpressure at demote time.
     * The pre-fix resume branches called {@link #sendDeferredFatalClose}
     * directly, so any CLOSE that was ever deferred behind a blocked send
     * skipped the final durable ack entirely.
     * <p>
     * If the flush blocks again, the CLOSE is re-parked behind the newly
     * blocked ack frame and the dispatcher resumes us; every resume drains
     * one parked frame, so the sequence terminates.
     */
    private void finishDeferredFatalClose(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        try {
            flushPendingAck(context, state);
        } catch (PeerIsSlowToReadException e) {
            state.reArmDeferredFatalClose();
            LOG.debug().$("Pre-close ack flush blocked, re-deferring fatal CLOSE [fd=").$(context.getFd()).I$();
            throw e;
        }
        sendDeferredFatalClose(context, state);
    }

    /**
     * Resume-path completion of a client-initiated CLOSE whose pre-response ack
     * flush blocked: flushes remaining ack progress, emits the close response
     * with the code parked by
     * {@link QwpIngressProcessorState#onClientCloseBlockedBehindAck(int)}, then
     * disconnects -- the same ack-before-close ordering {@link #handleClose}
     * guarantees on the happy path. If the flush blocks again the continuation
     * is re-parked behind the newly blocked frame; every resume drains one
     * parked frame, so the sequence terminates.
     */
    private void finishClientCloseResponse(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        try {
            flushPendingAck(context, state);
        } catch (PeerIsSlowToReadException e) {
            state.reArmClientCloseResponse();
            LOG.debug().$("Pre-close-response ack flush blocked, re-parking close response [fd=")
                    .$(context.getFd()).I$();
            throw e;
        }
        sendCloseResponse(context, state, state.getPendingCloseResponseCode());
        // The client's CLOSE is already consumed and our response is fully
        // flushed: the RFC 6455 handshake is complete, no echo can ever
        // arrive. Tear down immediately (s5.5.1: the server closes the TCP
        // connection first).
        gracefulCloseAndDisconnect(context);
    }

    /**
     * Teardown after a server-initiated fatal CLOSE frame has been fully sent.
     * Either enters the role-change close-echo handshake, or hands the
     * connection to the post-CLOSE read-drain.
     * <p>
     * A role-change close that is NOT echo-eligible (no durable acks, or the
     * upload grace expired with work un-acked) takes the SAME drain as every
     * other fatal close; it must not short-circuit to
     * {@link #gracefulCloseAndDisconnect}, which is for peers that already sent
     * their own CLOSE. A demoted primary's producer is by definition still
     * streaming, so its in-flight frames sit unread and the fd close turns
     * abortive (RST), destroying the client's unread [ack][CLOSE] tail -- the
     * grace-expired close still carries a partial durable ack, and the
     * non-durable-ack close carries the client's only trim signal. The drain
     * costs no availability: it is dispatcher-parked, bounded by
     * {@link QwpIngressProcessorState#CLOSE_DRAIN_TIMEOUT_MICROS}, and ends as
     * soon as the client closes.
     */
    private void finishServerFatalClose(HttpConnectionContext context, QwpIngressProcessorState state)
            throws ServerDisconnectException {
        if (beginCloseEchoWaitIfEligible(context, state)) {
            return;
        }
        gracefulCloseAndDrain(context, state);
    }

    private void flushPendingAck(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        flushPendingAck(context, state, true, false);
    }

    private void flushPendingAck(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            boolean isDurableAckPollAllowed
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        flushPendingAck(context, state, isDurableAckPollAllowed, false);
    }

    private void flushPendingAck(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            boolean isDurableAckPollAllowed,
            boolean isDurableProgressCollected
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (state.hasSentClose()) {
            // A server CLOSE is already on the wire and RFC 6455 forbids any
            // frame following it. The final ACKs went out before the CLOSE;
            // this gate keeps "no ack after CLOSE" structural for both the
            // role-change echo wait and the general fatal-close read-drain.
            // It blocks the trailing frame-loop flush and onConnectionClosed's
            // best-effort teardown flush. Direct trySendDurableAck calls in
            // resumeSend cannot run here: both modes start from READY and no
            // send state begins after either mode arms.
            return;
        }
        if (state.hasPendingAck()) {
            trySendAck(context, state);
        }
        if (state.isDurableAckEnabled() && state.isSendReady()) {
            if (isDurableProgressCollected) {
                trySendCollectedDurableAck(context, state);
            } else if (isDurableAckPollAllowed) {
                trySendDurableAck(context, state);
            }
        }
    }

    /**
     * Half-closes the write side so the kernel emits FIN instead of an abortive
     * RST, performs a bounded best-effort inbound drain
     * ({@link #GRACEFUL_CLOSE_DRAIN_READ_BUDGET},
     * {@link #GRACEFUL_CLOSE_DRAIN_BYTE_BUDGET}), then signals teardown. This
     * prompt path is reserved for connections that can have nothing further in
     * flight: a completed client-initiated close handshake, a close-echo wait
     * the peer's CLOSE ended, and an expired close-echo wait. A
     * server-initiated fatal close against a still-streaming peer must use
     * {@link #gracefulCloseAndDrain} -- see {@link #finishServerFatalClose}.
     * <p>
     * The shutdown is unconditional. On the echo-wait cases
     * {@link #beginCloseEchoWaitIfEligible} usually half-closed already, making
     * it a no-op syscall on a cold path; the unconditional call also covers the
     * client-initiated paths (write side still open) and an echo wait whose
     * half-close was deferred behind a pending TLS write. On that last case it
     * performs exactly the truncation {@link #halfCloseWriteSide} declines, but
     * every caller here tears the connection down on return, so the fd close
     * would discard that ciphertext regardless -- FIN is strictly better than
     * the RST those paths emitted before the half-close existed.
     */
    private void gracefulCloseAndDisconnect(HttpConnectionContext context)
            throws ServerDisconnectException {
        try {
            Socket socket = context.getSocket();
            if (socket != null) {
                socket.shutdown(Net.SHUT_WR);
                long recvBuffer = context.getRecvBuffer();
                int recvBufferSize = context.getRecvBufferSize();
                int drained = 0;
                for (int i = 0; i < GRACEFUL_CLOSE_DRAIN_READ_BUDGET; i++) {
                    int cap = Math.min(recvBufferSize, GRACEFUL_CLOSE_DRAIN_BYTE_BUDGET - drained);
                    if (cap <= 0) {
                        break;
                    }
                    int n = socket.recv(recvBuffer, cap);
                    if (n <= 0) {
                        break;
                    }
                    drained += n;
                }
            }
        } catch (Throwable ignored) {
        }
        throw ServerDisconnectException.INSTANCE;
    }

    /**
     * Orderly teardown of a server-initiated fatal close that does not enter
     * the role-change CLOSE-echo handshake. Half-closes the write side so the
     * kernel emits FIN behind the CLOSE frame and its preceding ACKs, then
     * parks the connection in a bounded read-drain
     * ({@link QwpIngressProcessorState#beginCloseDrain}). Subsequent inbound
     * events land in {@code resumeRecv}'s drain branch and get discarded.
     * <p>
     * Closing the fd while a streaming client still has frames in flight can
     * force an RST and destroy the CLOSE or preceding ACKs in the peer's unread
     * receive queue. The drain exits when the peer closes, when
     * {@link QwpIngressProcessorState#CLOSE_DRAIN_TIMEOUT_MICROS} expires, or
     * when the transport idle timeout reaps a silent peer. A failed half-close
     * means the peer is already gone and triggers immediate cleanup.
     */
    private void gracefulCloseAndDrain(HttpConnectionContext context, QwpIngressProcessorState state)
            throws ServerDisconnectException {
        Socket socket = context.getSocket();
        if (socket == null || socket.shutdown(Net.SHUT_WR) != 0) {
            throw ServerDisconnectException.INSTANCE;
        }
        state.beginCloseDrain();
        LOG.debug().$("fatal CLOSE sent, draining until peer close [fd=").$(context.getFd()).I$();
    }

    /**
     * Puts FIN behind the role-change CLOSE frame of the close-echo wait, or
     * defers it when the socket still owes the peer TLS ciphertext.
     * <p>
     * An encrypted {@link Socket} reports a complete {@code send} while the tail
     * of the record is still buffered; only a later {@link Socket#tlsIO(int)} on
     * a writable socket flushes it, which is why the dispatchers OR EPOLLOUT in
     * on {@link Socket#wantsTlsWrite()}. Half-closing WRITE under a pending tail
     * makes that flush fail with EPIPE and the peer reads a truncated TLS stream
     * instead of the CLOSE. So this defers instead and every recv-driven
     * re-entry of {@link #resumeRecv} retries. A plain socket never reports a
     * pending TLS write, so it always takes the immediate half-close.
     * <p>
     * Residual: a peer that stays silent forever with our ciphertext undrained
     * never gets FIN, because nothing re-enters the processor to retry -- the
     * same transport-reaper exposure as a peer that ignores the FIN outright.
     * <p>
     * The shutdown result is deliberately NOT checked: shutdown fails only on an
     * already-dead socket, which epoll reports as readable, so the next dispatch
     * reads the error and tears the connection down anyway.
     */
    private void halfCloseWriteSide(HttpConnectionContext context, QwpIngressProcessorState state) {
        Socket socket = context.getSocket();
        if (socket == null) {
            return;
        }
        if (socket.wantsTlsWrite()) {
            state.onCloseEchoHalfCloseDeferred();
            return;
        }
        socket.shutdown(Net.SHUT_WR);
        state.onCloseEchoHalfClosed();
    }

    private void handleSchemaControl(HttpConnectionContext context, QwpIngressProcessorState state, long payload, int length)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        if (!state.isSchemaEnabled()) {
            sendFatalClose(context, state, WebSocketCloseCode.PROTOCOL_ERROR, "schema control was not negotiated");
            return;
        }
        if (state.isRoleChangeCloseDeferred()) {
            roleChangeCloseWithUploadGrace(context, state, state.getRoleChangeCloseReason());
            return;
        }
        if (engine.isReadOnlyMode() && !engine.getConfiguration().isReadOnlyInstance()) {
            roleChangeCloseWithUploadGrace(context, state, CairoException.READ_ONLY_ACCESS_MESSAGE);
            return;
        }
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();
        // The reply length is unknown until it is encoded, so reserve the
        // largest frame header and move the reply down if a shorter one fits.
        int responseLimit = Math.min(QwpSchemaControl.MAX_MESSAGE_SIZE, bufferSize - WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE);
        if (responseLimit < QwpConstants.HEADER_SIZE + QwpSchemaControl.RESULT_PAYLOAD_SIZE) {
            LOG.critical().$("Buffer too small for schema response [fd=").$(context.getFd())
                    .$(", bufferSize=").$(bufferSize).I$();
            throw PeerDisconnectedException.INSTANCE;
        }
        long responseAddr = bufferAddr + WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE;
        int responseLen = QwpSchemaControl.describe(
                engine,
                context.getSecurityContext(),
                payload,
                length,
                state.getSchemaControlTableName(),
                responseAddr,
                responseLimit
        );
        if (responseLen < 0) {
            sendFatalClose(context, state, WebSocketCloseCode.PROTOCOL_ERROR, "malformed schema control message");
            return;
        }
        int headerSize = WebSocketFrameWriter.headerSize(responseLen, false);
        if (headerSize < WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE) {
            Vect.memmove(bufferAddr + headerSize, responseAddr, responseLen);
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(bufferAddr, responseLen);
        try {
            rawSocket.send(headerSize + responseLen);
        } catch (PeerIsSlowToReadException e) {
            state.onSchemaBlocked();
            throw e;
        }
        if (state.hasPendingAck()) {
            trySendAck(context, state);
        }
        if (state.isDurableAckEnabled()) {
            trySendDurableAck(context, state);
        }
    }

    private void handleBinaryMessage(HttpConnectionContext context, QwpIngressProcessorState state, long payload, int length)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        long seq = state.nextMessageSequence();
        LOG.debug().$("WebSocket binary message [fd=").$(context.getFd())
                .$(", len=").$(length)
                .$(", seq=").$(seq).I$();

        // A frame that cannot join the commit batch -- deferred (its rows must
        // not share a commit with the batch) or a durable-ack poll (it may move
        // the watermark) -- commits the batch first.
        if (state.isCommitBatchPending() && !isCommitBatchCandidate(payload, length) && !commitPendingBatch(context, state)) {
            state.markSequenceUnresolved(seq);
            return;
        }

        // INVARIANT B enforcement: while a role-change close deferral is armed,
        // the connection exists ONLY to deliver the final durable ack before
        // the CLOSE frame. Data frames arriving in this window must not touch
        // the engine: the demote can revert within the grace period (in-place
        // re-promote), and a frame that slipped past the live read-only gate
        // would commit and advance the cumulative-ack watermark PAST the
        // silently refused frame that armed the deferral -- the client would
        // trim that frame's store-and-forward slot and its rows would be lost.
        // Treat every data frame in this window exactly like the refused frame
        // that armed the deferral: consume its sequence (the client replays it
        // after the reconnect-eligible close), record it as unresolved for the
        // ack clamp, and re-poll the deferral for coverage/expiry.
        if (state.isRoleChangeCloseDeferred()) {
            LOG.debug().$("WebSocket data frame refused, role-change close deferral armed [fd=").$(context.getFd())
                    .$(", seq=").$(seq).I$();
            state.markSequenceUnresolved(seq);
            roleChangeCloseWithUploadGrace(context, state, state.getRoleChangeCloseReason());
            return;
        }

        // A prior error broke the ordered pipeline: committing a later pipelined
        // frame would advance committed data past the gap the acked watermark
        // stopped at. Consume the sequence without touching the engine; the
        // client replays it from its acked watermark on a fresh connection.
        if (state.hasUnresolvedSequence()) {
            LOG.debug().$("WebSocket frame refused, connection pipeline broken by a prior error [fd=").$(context.getFd())
                    .$(", seq=").$(seq).I$();
            state.markSequenceUnresolved(seq);
            if (state.isManagedWriteRevoked()) {
                roleChangeCloseWithUploadGrace(context, state, "managed execution gate revoked");
            }
            return;
        }

        if (QwpMessageHeader.isDurableAckPoll(payload, length)) {
            if (!state.isDurableAckEnabled()) {
                // Before any flush that may defer, so a blocked error frame still
                // clamps the watermark and refuses the pipelined tail.
                state.markSequenceUnresolved(seq);
                state.releaseManagedResourcesForBrokenPipeline();
                // Same ordering as the error arm at the tail of this method, and
                // for the same reason: up to ACK_BATCH_SIZE - 1 frames can sit
                // committed but unacked when this fires. Letting the error reach
                // the client first lets a sender that treats it as terminal tear
                // the connection down before reading the ack that covers them,
                // and replay duplicates those rows on reconnect.
                if (state.hasPendingAck()) {
                    try {
                        trySendAck(context, state);
                    } catch (PeerIsSlowToReadException e) {
                        state.onErrorBlocked(STATUS_PARSE_ERROR, seq, ERROR_DURABLE_ACK_POLL_NOT_NEGOTIATED);
                        throw e;
                    }
                }
                sendErrorResponse(
                        context,
                        state,
                        seq,
                        STATUS_PARSE_ERROR,
                        ERROR_DURABLE_ACK_POLL_NOT_NEGOTIATED
                );
                return;
            }
            if (state.isManagedWriteRevoked()) {
                state.markSequenceUnresolved(seq);
                roleChangeCloseWithUploadGrace(context, state, "managed execution gate revoked");
                return;
            }
            // A poll must never close an in-progress FLAG_DEFER_COMMIT group.
            // Withhold its cumulative OK ACK until a later real commit covers
            // both the deferred rows and this sequence. Durable progress for
            // earlier committed work can still be flushed immediately.
            if (!state.hasUncommittedDeferredRows()) {
                state.setHighestProcessedSequence(seq);
            }
            // The receive-loop tail performs the normal ACK/durable-ACK flush
            // once for this event, just as it does for a regular binary frame.
            return;
        }

        if (!state.isOk()) {
            LOG.debug().$("WebSocket ignoring message, state is in error [fd=").$(context.getFd()).I$();
            sendErrorResponse(context, state, seq, STATUS_INTERNAL_ERROR, "Previous message failed");
            return;
        }

        byte responseStatus = STATUS_OK;
        String errorMessage = null;
        boolean roleChangeClose = false;
        // The sequence an error response names: this frame, except when the batch itself
        // fails and the client must replay it from an earlier frame.
        long responseSeq = seq;

        boolean deferCommit = false;
        boolean closesDeferredGroup = false;
        boolean deferredFrameFullyCommitted = false;
        // True when this frame's rows joined or opened the commit batch: no ack
        // until the batch commits.
        boolean isBatched = false;
        // Deferred frames and durable-ack polls committed the batch at the top of
        // this method, so a batch pending here can only meet a plain frame.
        final boolean isBatchPending = state.isCommitBatchPending();
        // Everything inside this try only decides: it updates the watermark, the
        // unresolved sequence and the batch, and records the response. Frames go out
        // after the finally. The catch below turns any throwable into INTERNAL_ERROR,
        // so a send that blocked in here would replace this frame's own status.
        try {
            // Add the binary data to the state buffer
            state.addData(payload, payload + length);

            deferCommit = state.isDeferCommit();
            assert !isBatchPending || !deferCommit;

            state.prepareMessage();

            boolean isNormalPath = true;
            if (isBatchPending) {
                if (state.joinCommitBatch(seq)) {
                    isNormalPath = false;
                    isBatched = true;
                } else {
                    // The frame failed or cannot join, and joinCommitBatch rewound its rows.
                    final boolean isFrameFailed = !state.isOk();
                    final byte frameStatus = responseStatusOf(state);
                    // Read only for a failed frame: a frame that only cannot join has no error.
                    final String frameError = isFrameFailed ? state.getErrorText() : null;
                    final boolean isFrameRoleChangeClose = state.isRoleChangeClosePending();
                    if (!state.isCommitBatchIntact()) {
                        // The frame's failure or its rewind left the writers in doubt, so the
                        // batch cannot commit. NACK this frame, retriably: the watermark stays
                        // below the batch, the client replays it, and a failure that recurs
                        // strikes this frame in the client's poison detector, not the batch's
                        // first frame.
                        assert isFrameFailed : "a frame that left the table cache distressed has not failed";
                        isNormalPath = false;
                        LOG.error().$("WebSocket commit batch lost with a failed frame [fd=").$(context.getFd())
                                .$(", firstSeq=").$(state.getFirstCommitBatchSequence())
                                .$(", failedSeq=").$(seq)
                                .$(", error=").$safe(frameError).I$();
                        roleChangeClose = isFrameRoleChangeClose;
                        errorMessage = frameError;
                        responseStatus = STATUS_INTERNAL_ERROR;
                        state.abandonCommitBatch();
                    } else {
                        // A boundary: commit the batch before this frame goes on, so that the
                        // frame is answered as it would be without a batch. If the commit
                        // fails, the frame is not processed: the finally's clear() discards
                        // it and the client replays it behind the batch's failed frame.
                        if (isFrameFailed) {
                            state.clearFrameErrorForBatchCommit();
                        }
                        if (!state.commitBatch()) {
                            isNormalPath = false;
                            roleChangeClose = state.isRoleChangeClosePending();
                            errorMessage = state.getErrorText();
                            responseStatus = responseStatusOf(state);
                            responseSeq = state.getCommitBatchFailureSequence();
                            logCommitBatchFailed(context, state.getFirstCommitBatchSequence(), seq, errorMessage);
                            state.abandonCommitBatch();
                        } else if (isFrameFailed) {
                            // The watermark is past the batch; this frame gets its own answer.
                            isNormalPath = false;
                            roleChangeClose = isFrameRoleChangeClose;
                            errorMessage = frameError;
                            responseStatus = frameStatus;
                        }
                    }
                }
            }

            if (isNormalPath && state.isOk() && !deferCommit && state.joinCommitBatch(seq)) {
                // No batch was pending: this frame opened one.
                isNormalPath = false;
                isBatched = true;
            }

            if (isNormalPath) {
                state.processPreparedMessage();

                if (state.isOk() && !deferCommit) {
                    // Capture BEFORE commit(): a successful commitAll() clears the
                    // uncommitted-deferred-rows flag, and this frame's ack must then
                    // flush eagerly -- the group's deferred frames were never
                    // individually acked, so the client's store-and-forward slots
                    // (and, in durable-ack mode, seqTxn tracking) all hinge on the
                    // ack that covers this group-closing sequence. A rowless
                    // deferred frame also opens a group that this frame closes; such
                    // a frame commits through commit(), which clears the rowless
                    // marker, and never opens a commit batch.
                    closesDeferredGroup = state.hasUncommittedDeferredRows() || state.hasWithheldRowlessDeferredFrame();
                    state.commit();
                }
                if (state.isOk() && deferCommit) {
                    // Capture BEFORE the refresh below, for the same reason the
                    // non-deferred arm captures before commit(): if earlier deferred
                    // frames are still withheld, an ack that finally covers them
                    // must flush eagerly rather than wait for unrelated traffic.
                    closesDeferredGroup = state.hasUncommittedDeferredRows();
                    state.commitIfMaxUncommittedRowsReached();
                    if (state.isOk()) {
                        // The force-commit above fires per-table at the
                        // max-uncommitted-rows cap, so it may have covered
                        // everything, something, or nothing. Ask what is actually
                        // uncommitted instead of assuming the worst -- and require
                        // that THIS frame's own rows are what became durable. Both
                        // terms are load-bearing; see refreshDeferredAckCoverage.
                        deferredFrameFullyCommitted = state.refreshDeferredAckCoverage();
                    }
                }
                // Read AFTER the commit calls: the live read-only gate AND the
                // commit path's authorization-refusal containment (rejectCairoError)
                // can both flag the role-change close; reading before commit() would
                // miss the latter and send a client-visible error status instead of
                // the graceful reconnect-eligible close.
                roleChangeClose = state.isRoleChangeClosePending();
                if (state.isOk()) {
                    if (deferCommit) {
                        LOG.debug().$("WebSocket deferred commit [fd=").$(context.getFd())
                                .$(", seq=").$(seq).I$();
                    } else {
                        LOG.debug().$("WebSocket message committed [fd=").$(context.getFd())
                                .$(", seq=").$(seq).I$();
                    }
                } else {
                    errorMessage = state.getErrorText();
                    LOG.error().$("WebSocket message processing failed [fd=").$(context.getFd())
                            .$(", error=").$safe(errorMessage).I$();
                    responseStatus = responseStatusOf(state);
                }
            }
        } catch (Throwable e) {
            LOG.error().$("WebSocket ILP processing error [fd=").$(context.getFd())
                    .$(", seq=").$(seq)
                    .$(", error=").$(e).I$();

            responseStatus = STATUS_INTERNAL_ERROR;
            errorMessage = e.getMessage();
            roleChangeClose = false;
            isBatched = false;
            if (state.isCommitBatchPending()) {
                // Nothing of the batch can be vouched for: refuse it from its first frame.
                responseSeq = state.getFirstCommitBatchSequence();
                state.abandonCommitBatch();
            }
        } finally {
            // A batched frame's rows are not committed yet: like a deferred frame's,
            // its schema feedback waits for the commit, see commitBatch().
            state.finishMessageSchemaFeedback(
                    responseStatus == STATUS_OK && state.isOk(),
                    responseStatus == STATUS_OK && state.isOk() && !isBatched
                            && (!deferCommit || deferredFrameFullyCommitted)
            );
            if ((deferCommit || isBatched) && state.isOk()) {
                // Preserve WAL state for the next message in the deferred group or
                // the commit batch.
                state.clearMessageState();
            } else {
                // Reset state for next message (but preserve connectionSymbolDict for
                // delta encoding). Rolls back whatever is uncommitted, including a
                // commit batch abandoned above.
                state.clear();
            }
        }

        // INVARIANT B: an in-place PRIMARY->REPLICA demote is TRANSIENT. Close the
        // connection with a reconnect-eligible code instead of sending a
        // SECURITY_ERROR that a store-and-forward client treats as a terminal HALT.
        // For durable-ack connections the close is deferred (bounded) until the
        // durable-upload registry covers this connection's committed work, so the
        // final durable ack is delivered BEFORE the CLOSE frame and the client's
        // replay window is empty -- see roleChangeCloseWithUploadGrace.
        if (roleChangeClose) {
            // No error response goes out for this frame -- the refusal is
            // transient and the client replays from its acked watermark after
            // the reconnect-eligible close. Until that close, no cumulative
            // OK ack may cover this sequence.
            state.markSequenceUnresolved(seq);
            roleChangeCloseWithUploadGrace(context, state, errorMessage);
            return;
        }

        // Send response using cumulative ACK strategy
        if (responseStatus == STATUS_OK && isBatched) {
            // The ack waits for the batch commit.
            return;
        }
        if (responseStatus == STATUS_OK) {
            if (deferCommit && !deferredFrameFullyCommitted) {
                // Deferred frame with rows still uncommitted. NO watermark
                // advance and NO ack -- a cumulative OK ack at this sequence
                // would let the store-and-forward client trim slots whose rows
                // the server rolls back on any error, demote, or disconnect.
                // Coverage for this frame arrives with the ack of the
                // group-closing commit frame (cumulative semantics), which also
                // carries the group's real per-table seqTxns for durable-ack
                // tracking. Until then the frame stays replayable client-side,
                // exactly as #7144's error-handling contract requires.
                //
                // Withholding this frame's own ack is not enough when it
                // appended no rows: the ack is CUMULATIVE, so a later deferred
                // frame whose own rows have become durable would jump the
                // watermark straight over this one. Such a frame carries only
                // symbol-dictionary state that later frames reference, so mark
                // its sequence uncoverable until the group commits.
                state.withholdDeferredFrame(seq);
                LOG.debug().$("WebSocket deferred frame ack withheld until group commit [fd=").$(context.getFd())
                        .$(", seq=").$(seq).I$();
            } else {
                // Either a commit frame, or a deferred frame whose rows are all
                // committed anyway -- the per-table force-commit at the
                // max-uncommitted-rows cap can cover a whole group mid-flight.
                // Both leave this connection holding nothing the server could
                // still roll back, which is exactly what an OK ack promises, so
                // the watermark advances over the frame. For the deferred case
                // that is the point of the derivation: a mid-group reconnect
                // then replays only what is genuinely uncommitted, instead of
                // re-sending rows that are already durable and duplicating them.
                //
                // A frame that closes a run of withheld deferred frames flushes
                // eagerly (hasPendingAck) instead of waiting for the
                // ACK_BATCH_SIZE threshold: those frames were never
                // individually acked, and the client's transaction
                // confirmation should not wait for unrelated follow-up traffic.
                state.setHighestProcessedSequence(seq);
                if (closesDeferredGroup ? state.hasPendingAck() : state.shouldSendAck(ACK_BATCH_SIZE)) {
                    trySendAck(context, state);
                }
            }
        } else {
            rejectFrame(context, state, responseSeq, responseStatus, errorMessage);
        }
    }

    /**
     * Commits the pending commit batch outside {@link #handleBinaryMessage}'s frame
     * processing (see the commit batch fields of {@link QwpIngressProcessorState} for
     * where) and sends the failure response itself. On success the watermark is past
     * the batch. On failure the tables that did not commit are rolled back, the
     * watermark is pinned below the failed table's first frame, and the failure goes out
     * against that frame (the frame the client replays first, so a deterministic
     * failure keeps striking it), or as the role-change close; returns false.
     * <p>
     * A failed batch may leave prepared WAL writers (WalWriter.prepareCommit). None of
     * its exits frees them under the role-switch lock, and every exit frees them: a
     * failure return abandons the batch here, which distresses the table cache, and the
     * clear() below discards every writer. An unexpected throw out of commitBatch()
     * unwinds processWebSocketFrames, whose finally abandons the batch, and reaches the
     * catch-all of resumeRecv or resumeSend, which disconnects; onConnectionClosed then
     * clears the state. handleBinaryMessage's boundary commit abandons in its catch and
     * clears in its finally.
     */
    private boolean commitPendingBatch(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        final long firstSeq = state.getFirstCommitBatchSequence();
        if (state.commitBatch()) {
            return true;
        }
        final long failedSeq = state.getCommitBatchFailureSequence();
        final boolean isRoleChangeClose = state.isRoleChangeClosePending();
        final String errorMessage = state.getErrorText();
        final byte status = responseStatusOf(state);
        logCommitBatchFailed(context, firstSeq, failedSeq, errorMessage);
        state.abandonCommitBatch();
        // Rolls back the tables the batch did not commit and frees the distressed cache.
        state.clear();
        if (isRoleChangeClose) {
            roleChangeCloseWithUploadGrace(context, state, errorMessage);
        } else {
            rejectFrame(context, state, failedSeq, status, errorMessage);
        }
        return false;
    }

    private void rejectFrame(HttpConnectionContext context, QwpIngressProcessorState state, long seq, byte status, String errorMessage)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        // Before any flush that may defer, so a blocked error frame still
        // clamps the watermark and refuses the pipelined tail.
        state.markSequenceUnresolved(seq);
        state.releaseManagedResourcesForBrokenPipeline();
        // Error - first ACK all successful messages (if in READY state), then send error
        if (state.hasPendingAck()) {
            try {
                trySendAck(context, state);
            } catch (PeerIsSlowToReadException e) {
                state.onErrorBlocked(status, seq, errorMessage);
                throw e;
            }
        }
        sendErrorResponse(context, state, seq, status, errorMessage);
    }

    private void handleClose(HttpConnectionContext context, QwpIngressProcessorState state, long payload, int length)
            throws PeerIsSlowToReadException {
        int closeCode = -1;
        if (length >= 2) {
            int high = Unsafe.getByte(payload) & 0xFF;
            int low = Unsafe.getByte(payload + 1) & 0xFF;
            closeCode = (high << 8) | low;
        }
        // While the close-echo wait is armed, our role-change CLOSE is already
        // on the wire and any inbound CLOSE completes the handshake. The client
        // sends nothing after its own CLOSE, so in-order TCP delivery proves it
        // consumed everything we sent before it -- the final durable ack
        // included; its replay window is trimmed and the reconnect cannot
        // duplicate.
        //
        // The role-change CLOSE carries NORMAL_CLOSURE, so a genuine echo is
        // indistinguishable from a voluntary client CLOSE that crossed ours on
        // the wire. Both are treated as completion; the crossed case leaves
        // delivery unproven but needs the producer to close in the same instant
        // as the demote, and the distinction would cost a private-use close code
        // that deployed fleets classify as a poison strike (see the role-change
        // close section of design/qwp-nack-policy-v2.md).
        //
        // Either way skip the close response (a second CLOSE would violate the
        // protocol) and tear down through gracefulCloseAndDisconnect, whose
        // bounded drain keeps the fd close from emitting an RST that would
        // destroy our unread tail.
        if (state.isAwaitingCloseEcho()) {
            LOG.info().$("close echo received, role-change close handshake complete [fd=")
                    .$(context.getFd()).$(", code=").$(closeCode).I$();
            return;
        }
        LOG.info().$("WebSocket close [fd=").$(context.getFd()).$(", code=").$(closeCode).I$();

        // Normalize close code for the response per RFC 6455 Section 7.4:
        // - 1004 is reserved and has no defined meaning
        // - 1005, 1006, 1015 must not appear on the wire
        // - 2000-2999 are reserved for extensions (none negotiated)
        // - codes outside the valid 1000-4999 range (including -1 for
        //   no-payload frames) are replaced with 1000 (normal closure)
        // Computed BEFORE the ack flush so a blocked flush can park the code
        // with the ack-then-close-response continuation.
        int responseCode;
        if (closeCode == 1004 || (closeCode >= 2000 && closeCode <= 2999)) {
            responseCode = WebSocketCloseCode.PROTOCOL_ERROR;
        } else if (closeCode < 1000 || closeCode > 4999
                || closeCode == 1005 || closeCode == 1006 || closeCode == 1015) {
            responseCode = WebSocketCloseCode.NORMAL_CLOSURE;
        } else {
            responseCode = closeCode;
        }

        // Flush any pending ACKs for already-committed data before closing.
        // The client may have sent [BINARY₁, ..., BINARYₙ, CLOSE] in the same
        // TCP segment — those messages are committed but not yet ACKed. Without
        // this flush the client would never learn that its data was persisted.
        try {
            flushPendingAck(context, state);
        } catch (PeerDisconnectedException e) {
            // Peer is gone; the response send below observes the same and the
            // CLOSE dispatch tears the connection down.
        } catch (PeerIsSlowToReadException e) {
            // ACK backpressure during the client's CLOSE. The parked frame
            // carries the client's LAST cumulative/durable ack: swallowing here
            // let the CLOSE dispatch throw with the ack still parked, and
            // onConnectionClosed's single teardown flush gives up under the same
            // backpressure -- committed-but-unacknowledged work then replays
            // after reconnect. Park an ack-then-close-response continuation and
            // propagate the backpressure instead.
            state.onClientCloseBlockedBehindAck(responseCode);
            throw e;
        }

        try {
            sendCloseResponse(context, state, responseCode);
        } catch (PeerDisconnectedException e) {
            // Peer is gone, nothing more to do.
        }
    }

    /**
     * Writes and sends the close response to a client-initiated CLOSE.
     * {@code responseCode} must already be normalized per RFC 6455 s7.4.
     * On partial write the residual bytes are parked in
     * {@code SEND_STATE_RESUME_CLOSE_RESPONSE} (flush-then-disconnect, no
     * close-echo wait -- the client's CLOSE is already consumed) and the
     * backpressure propagates so the framework parks for write.
     */
    private void sendCloseResponse(HttpConnectionContext context, QwpIngressProcessorState state, int responseCode)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        // Send close response only if buffer is clear
        if (!state.isSendReady()) {
            LOG.debug().$("Skipping close response, buffer busy [fd=").$(context.getFd()).I$();
            return;
        }

        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        int written = WebSocketFrameWriter.writeCloseFrame(bufferAddr, bufferSize, responseCode, null);
        if (written > 0) {
            try {
                rawSocket.send(written);
            } catch (PeerIsSlowToReadException e) {
                // CLOSE frame partially written under a small send
                // fragmentation cap; resumeSend's
                // SEND_STATE_RESUME_CLOSE_RESPONSE branch finishes the flush and
                // disconnects. NOT onFatalCloseSendBlocked: this is the response
                // to a client-initiated CLOSE, so routing it through RESUME_CLOSE
                // would arm a close-echo wait for an echo that can never arrive.
                // Swallowing PISR would tear down mid-frame, so the client sees
                // EOF instead of the close code we promised.
                state.onCloseResponseSendBlocked();
                throw e;
            }
        }
    }

    private void handlePing(HttpConnectionContext context, QwpIngressProcessorState state, long payload, int length)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        // A client keepalive PING on a connection that has sent no data for a
        // while is the cue to return its idle WAL writers to the pool, so a quiet
        // but open connection does not pin them (and block WAL purge) until it
        // closes. Runs first because flushPendingAck below can throw.
        if (idleWriterReleaseMicros > 0
                && !state.hasProcessedDataInRecvPass()
                && clock.getTicks() - state.getLastDataPassEndMicros() >= idleWriterReleaseMicros) {
            state.releaseIdleWriters();
        }

        // Check managed write revocation BEFORE flushPendingAck so send
        // backpressure on a parked ACK cannot skip revocation/writer release;
        // roleChangeCloseWithUploadGrace flushes pending ACKs and handles
        // backpressure via deferRoleChangeClose / onFatalCloseBlocked.
        if (!state.isRoleChangeCloseDeferred() && state.isManagedWriteRevoked()) {
            roleChangeCloseWithUploadGrace(context, state, "managed execution gate revoked");
            return;
        }

        // PING is a documented flush point for pending ACK/durable-ACK frames.
        // A client may send PING specifically to prod the server into emitting
        // acks for commits whose uploads have completed since the last message.
        // flushPendingAck either drains everything or transitions the send
        // state machine to RESUME_ACK and rethrows PISR; the latter must
        // propagate so the framework parks the connection for write. Without
        // that, the parked ACK bytes would sit unsent in the response sink
        // until the next unrelated write.
        flushPendingAck(context, state);

        // A deferred role-change close completes here: the client's durable-ack
        // keepalive PING is the recv-driven poll that observes upload completion
        // (durable acks are only ever flushed on inbound events). The flush above
        // already delivered any newly-covered durable ack; once coverage is full
        // (or the grace budget is exhausted) the close is routed through
        // roleChangeCloseWithUploadGrace -- the same exit the gate-refused
        // data-frame re-entry takes -- so close behaviour and diagnostics
        // cannot drift between the two polls (a grace-expired close observed
        // by PING used to proceed silently, skipping the un-acked-durable-work
        // alarm). While the deferral holds, fall through to the pong keepalive.
        if (state.isRoleChangeCloseDeferred()) {
            boolean isGraceExpired = state.isRoleChangeCloseGraceExpired();
            // When the send side is READY, flushPendingAck above produced both
            // the progress frame and its full-coverage result in one registry
            // traversal. A pre-existing parked send prevents that flush; use
            // the coverage-only traversal in that case because an in-flight
            // durable ACK may still own durableProgressSnapshot.
            boolean isDurableProgressFlushed = state.isSendReady();
            boolean isDurableWorkFullyUploaded = isDurableProgressFlushed
                    ? state.isDurableProgressSnapshotFullyUploaded()
                    : state.isDurableWorkFullyCovered(engine.getDurableAckRegistry());
            if (isDurableWorkFullyUploaded || isGraceExpired) {
                roleChangeCloseWithUploadGrace(
                        context,
                        state,
                        state.getRoleChangeCloseReason(),
                        isDurableWorkFullyUploaded,
                        isGraceExpired,
                        isDurableProgressFlushed,
                        false
                );
                return;
            }
        }

        // Can only send pong when the response sink is clear. If a prior ACK
        // is still draining we skip the pong rather than interleave bytes;
        // the client either retries the ping or relies on the next ACK send
        // cycle to flush.
        if (!state.isSendReady()) {
            LOG.debug().$("Skipping pong, buffer busy [fd=").$(context.getFd()).I$();
            return;
        }

        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        int frameSize = WebSocketFrameWriter.headerSize(length, false) + length;
        if (frameSize > bufferSize) {
            // Pong larger than the response sink buffer: drop quietly, same
            // as the previous behaviour. PING payloads are capped at 125
            // bytes by the RFC, so a real client cannot trigger this.
            LOG.error().$("Pong frame exceeds response buffer [fd=").$(context.getFd())
                    .$(", frameSize=").$(frameSize)
                    .$(", bufferSize=").$(bufferSize).I$();
            return;
        }
        int written = WebSocketFrameWriter.writePongFrame(bufferAddr, payload, length);
        try {
            rawSocket.send(written);
            LOG.debug().$("WebSocket pong sent [fd=").$(context.getFd()).I$();
        } catch (PeerIsSlowToReadException e) {
            // The send-fragmentation path can park mid-write when the chunk
            // cap is smaller than the pong frame. Transition into
            // RESUME_PONG and let the exception propagate so the framework
            // schedules a write and resumeSend can drain the residual bytes
            // via context.resumeResponseSend(). Swallowing the exception
            // here would leak the parked tail and the client would never
            // see the pong.
            state.onPongBlocked();
            LOG.debug().$("Pong send blocked, deferring to resume [fd=").$(context.getFd()).I$();
            throw e;
        }
    }

    /**
     * INVARIANT B role-change close with an exactly-once guard for durable-ack
     * connections.
     * <p>
     * The demote cascade flips the engine read-only FIRST and completes pending
     * WAL uploads AFTERWARDS, so at the instant the read-only gate rejects a
     * frame the durable-ack watermark can lag this connection's committed work
     * by the in-flight upload latency. Closing inside that lag loses the final
     * durable ack forever -- durable acks are recv-driven, so there is no
     * delivery opportunity after the CLOSE frame -- while the demote drain
     * still publishes those commits to the object store. A store-and-forward
     * client (whose replay watermark advances ONLY on durable acks) would then
     * replay a batch the promoted replica already converged to via replication,
     * landing it twice on tables without DEDUP UPSERT KEYS.
     * <p>
     * So: while committed work remains un-uploaded, DEFER the close (bounded by
     * {@link QwpIngressProcessorState#ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS})
     * and keep flushing ack progress. Re-entry points during the deferral are
     * further data frames (refused by the deferral gate at the top of
     * {@code handleBinaryMessage} BEFORE they can touch the engine -- the live
     * read-only gate alone is not sufficient, because an in-place re-promote
     * within the grace window would let a frame commit and advance the
     * cumulative ack past the silently refused frame that armed the deferral)
     * and the client's durable-ack keepalive PINGs ({@link #handlePing}). Once the registry
     * covers the connection's pending seqTxns, sendFatalClose flushes the final
     * durable ack, emits the role-change close code, and then -- rather than closing the fd
     * and racing the client's receive path -- holds the connection open in the
     * RFC 6455 close-handshake wait ({@link #beginCloseEchoWaitIfEligible})
     * until the client's CLOSE echo (or FIN) confirms the ack was consumed:
     * only then is the replay window provably empty and every in-flight batch
     * lands exactly once. If uploads stall past the grace budget the close
     * proceeds anyway -- availability over the duplicate guard, matching the
     * pre-deferral behaviour.
     * <p>
     * Non-durable-ack connections close immediately: their cumulative OK ack is
     * flushed synchronously by sendFatalClose and carries no upload lag.
     */
    private void roleChangeCloseWithUploadGrace(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            CharSequence reason
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        boolean isGraceExpired = state.isRoleChangeCloseGraceExpired();
        boolean isDurableProgressCollected = false;
        boolean isDurableProgressFlushed = false;
        boolean isDurableWorkFullyUploaded;
        if (!state.isDurableAckEnabled() || !state.hasPendingDurableWork()) {
            // Nothing committed awaits a durable ack (or durable acks are
            // disabled): trivially covered, no registry pass needed.
            isDurableWorkFullyUploaded = true;
        } else if (state.isSendReady()) {
            if (!isGraceExpired && state.isRoleChangeCloseDeferred()) {
                // Deferral re-entry with a clear send side may flush before the
                // decision because the close is already armed. One fused pass
                // both sends progress and returns poll-fresh coverage.
                flushPendingAck(context, state);
                isDurableProgressFlushed = true;
            } else {
                // First entry must mark/arm the close before any throwing send,
                // and an expired close must not acquire a one-poll delay if its
                // send blocks. Collect without sending; the overload below
                // consumes this snapshot only after recording the close state.
                state.collectDurableProgress(engine.getDurableAckRegistry());
                isDurableProgressCollected = true;
            }
            isDurableWorkFullyUploaded = state.isDurableProgressSnapshotFullyUploaded();
        } else {
            // The durable progress snapshot may belong to a parked durable ACK,
            // so preserve it for onDurableAckSent and use the coverage-only
            // traversal. The continuation performs a fresh fused pass after
            // the genuine blocked-send interval when pending work remains.
            isDurableWorkFullyUploaded = state.isDurableWorkFullyCovered(engine.getDurableAckRegistry());
        }
        roleChangeCloseWithUploadGrace(
                context,
                state,
                reason,
                isDurableWorkFullyUploaded,
                isGraceExpired,
                isDurableProgressFlushed,
                isDurableProgressCollected
        );
    }

    private void roleChangeCloseWithUploadGrace(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            CharSequence reason,
            boolean isDurableWorkFullyUploaded,
            boolean isGraceExpired,
            boolean isDurableProgressFlushed,
            boolean isDurableProgressCollected
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        if (state.isAwaitingCloseEcho()) {
            // CLOSE already sent; the deferral has completed. Just poll the
            // echo grace budget.
            checkCloseEchoWaitExpiry(context, state);
            return;
        }
        if (state.isDurableAckEnabled() && !isDurableWorkFullyUploaded && !isGraceExpired) {
            boolean firstDeferral = !state.isRoleChangeCloseDeferred();
            state.deferRoleChangeClose(reason);
            if (firstDeferral) {
                LOG.info().$("deferring role-change close until committed work is durably uploaded [fd=")
                        .$(context.getFd()).I$();
                // Push whatever cumulative/durable progress exists right now;
                // the final durable ack goes out with the close itself once
                // coverage is confirmed. Reuse a snapshot collected before
                // the close state was armed, or skip the poll when this
                // dispatch already flushed the fused result.
                flushPendingAck(
                        context,
                        state,
                        !isDurableProgressFlushed && !isDurableProgressCollected,
                        isDurableProgressCollected
                );
            }
            return;
        }
        if (isGraceExpired && !isDurableWorkFullyUploaded) {
            // Grace expired with genuinely un-acked durable work according to
            // the fused completion snapshot: the one close the operator must
            // see. Do not repeat the registry traversal just for diagnostics.

            LOG.error().$("role-change close upload grace expired; closing with un-acked durable work, client replay may duplicate [fd=")
                    .$(context.getFd()).I$();
        }
        // Mark the role-change close HERE -- immediately before the CLOSE goes
        // out -- and not before the deferral return above. The mark is the
        // close-echo eligibility key (beginCloseEchoWaitIfEligible) and survives
        // every per-message clear, so setting it while the deferral is merely
        // armed would leave it true for the whole grace budget with no CLOSE on
        // the wire. The deferral gate only covers BINARY data frames, so a TEXT,
        // CONTINUATION, fragmented or oversized frame arriving in that window
        // routes straight to sendFatalClose and would inherit role-change
        // semantics it never earned -- arming the echo wait on a 1002/1003
        // close. Setting it here loses nothing: both consumers run only after a
        // CLOSE has been written, this is the sole emission site, and the mark
        // still precedes the throwing send, so it is in place for the
        // onFatalCloseBlocked unwind and the sendDeferredFatalClose resume.
        state.initiateRoleChangeClose();
        // NORMAL_CLOSURE, not a private-use code: deployed store-and-forward
        // fleets classify close codes behaviourally and treat anything outside
        // NORMAL_CLOSURE/GOING_AWAY as a poison strike, which escalates to a
        // PROTOCOL_VIOLATION terminal that quarantines the very slot this
        // handoff protects. A distinguishable code would only sharpen a log line
        // and needs a negotiated capability first -- see
        // design/qwp-nack-policy-v2.md.
        sendFatalClose(
                context,
                state,
                WebSocketCloseCode.NORMAL_CLOSURE,
                state.isRoleChangeCloseDeferred() ? state.getRoleChangeCloseReason() : reason,
                isDurableProgressFlushed,
                isDurableProgressCollected
        );
    }

    private void handleWebSocketFrame(HttpConnectionContext context, QwpIngressProcessorState state, int opcode, boolean fin, long payload, int length)
            throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        // While the close-echo wait is armed, our CLOSE -- preceded by the final
        // durable ack -- is already on the wire (RFC 6455: no frame may follow
        // it). Discard every inbound frame except the CLOSE echo, whatever the
        // opcode: data frames must not touch the engine or the sequence counters
        // (the client replays above its acked watermark anyway), PINGs get no
        // pong, and protocol-violating frames must NOT route to sendFatalClose
        // -- that would put a second CLOSE on the wire. Reading and dropping
        // them keeps the socket drained so the fd close cannot turn abortive.
        //
        // The discard does not poll the grace budget: processWebSocketFrames is
        // its only caller and polls once on entry, so every discarded frame
        // already sits behind a poll made in the same call. A per-frame poll
        // would add an Os.currentTimeMicros() JNI transition per six-byte header
        // -- up to 43_690 per turn at the read cap -- for no accuracy, since the
        // parse loop is bounded by one capped recv and always returns to the
        // dispatcher, which polls again.
        if (state.isAwaitingCloseEcho() && opcode != WebSocketOpcode.CLOSE) {
            // Count, do not log: processWebSocketFrames logs the per-call
            // total. An increment also keeps the gate free of the LOG.debug()
            // call chain a flooding peer would otherwise drive 43_690 times a
            // turn.
            closeEchoDiscardedFrames++;
            return;
        }
        switch (opcode) {
            case WebSocketOpcode.BINARY -> {
                if (!fin) {
                    // A BINARY frame with FIN=0 is the start of a fragmented message.
                    // We don't support reassembly — reject immediately so the client
                    // (or intermediary proxy/load balancer) knows data was not ingested.
                    rejectFragmentedFrame(context, state, opcode);
                    return;
                }
                if (isSchemaControlFrame(payload, length, 0)) {
                    // The receive loop committed any pending commit batch before
                    // this frame, so the reply send may block.
                    assert !state.isCommitBatchPending();
                    handleSchemaControl(context, state, payload, length);
                } else {
                    handleBinaryMessage(context, state, payload, length);
                }
            }
            case WebSocketOpcode.CONTINUATION ->
                // Continuation frames are part of a fragmented message we never started
                // tracking. Reject so the sender knows data was not ingested.
                    rejectFragmentedFrame(context, state, opcode);
            case WebSocketOpcode.TEXT -> rejectTextFrame(context, state);
            case WebSocketOpcode.PING -> handlePing(context, state, payload, length);
            case WebSocketOpcode.PONG -> LOG.debug().$("WebSocket pong [fd=").$(context.getFd()).I$();
            case WebSocketOpcode.CLOSE -> {
                handleClose(context, state, payload, length);
                // Every sub-case handleClose returns from has a complete RFC 6455
                // handshake behind it, so nothing more is coming and s5.5.1 has
                // the server close first. Use the graceful helper rather than a
                // bare disconnect: a peer that left bytes on the wire behind its
                // CLOSE leaves them unread in our receive queue, and close(2) on
                // unread bytes emits RST -- discarding the close response and,
                // on a durable-ack connection, the final ACKs ahead of it, even
                // when the peer's kernel already holds them. The drain is a
                // bounded best effort; a peer still streaming past the budgets
                // outruns it and still gets an RST.
                gracefulCloseAndDisconnect(context);
            }
            default -> LOG.debug().$("WebSocket unknown opcode [fd=").$(context.getFd()).$(", opcode=").$(opcode).I$();
        }
    }

    private boolean isSecureConnection(HttpConnectionContext context) {
        return context.getSocket().isTlsSessionStarted() || isBrowserTlsTerminationEnabled;
    }

    /**
     * Names the owner of the tables and columns this connection auto-creates, when the upgrade request
     * asks for one, see {@link QwpIngressHttpProcessor#decodeOwnedBy} and
     * {@link SecurityContext#setAutoCreateOwner}. Checking the owner now lets a client that may not name it
     * fail at connect instead of at the first table it creates: a malformed name answers 400 Bad Request, and
     * a refused one 403 Forbidden, also when this server cannot set an owner at all. A refusal holds on every
     * node a client may walk to, and a client walking several endpoints takes a 403, unlike a 400, for an
     * answer that holds across the cluster, not for a node still failing over.
     * <p>
     * A read-only refusal is the exception: it comes from a node that a demote in place turned read-only after
     * the role check of {@link #onHeadersReady}, and it holds only until a primary is back. It answers the 421
     * that the role check now gives, which sends the client on to the next endpoint, as it does a client that
     * names no owner, whose first write gets the role-change close.
     *
     * @return false when the upgrade was rejected, with the reject response staged; otherwise
     * {@link #ownedByEchoSink} holds the {@code X-QWP-Owned-By} echo, empty when the request named no owner
     */
    private boolean negotiateOwnedBy(
            HttpConnectionContext context,
            HttpRequestHeader requestHeader,
            long bufferAddr,
            int bufferSize,
            byte[] sessionCookieValueBytes,
            boolean managed
    ) {
        ownedByEchoSink.clear();
        if (!QwpIngressHttpProcessor.decodeOwnedBy(requestHeader, ownedByUtf8Sink, ownedBySink)) {
            LOG.error().$("WebSocket upgrade names a malformed owner [fd=").$(context.getFd()).I$();
            if (managed) {
                stageManagedReject(
                        context,
                        bufferAddr,
                        bufferSize,
                        400,
                        "invalid_message",
                        QwpIngressHttpProcessor.ERROR_INVALID_OWNED_BY,
                        sessionCookieValueBytes
                );
                return false;
            }
            // a precomputed response, so a malformed owner allocates nothing
            final int bytesWritten = writeBadRequestResponse(bufferAddr, bufferSize, QwpIngressHttpProcessor.ERROR_INVALID_OWNED_BY);
            if (bytesWritten < 0) {
                throw responseDoesNotFitSendBuffer(context.getFd(), "400 bad request response", bufferSize, BAD_REQUEST_RESPONSE_INVALID_OWNED_BY.length);
            }
            stageReject(context, bytesWritten);
            return false;
        }
        if (ownedBySink.isEmpty()) {
            return true;
        }
        try {
            context.getSecurityContext().setAutoCreateOwner(ownedBySink);
        } catch (CairoException e) {
            if (e.isReadOnlyAccessRefusal()) {
                // The security context turned replica-side after the role check: the node is read-only now.
                if (managed) {
                    stageManagedReject(
                            context,
                            bufferAddr,
                            bufferSize,
                            409,
                            "superseded",
                            "node role is not writable primary",
                            sessionCookieValueBytes
                    );
                } else {
                    stageRoleReject(context, bufferAddr, bufferSize, QwpEgressMsgKind.ROLE_REPLICA, sessionCookieValueBytes);
                }
                return false;
            }
            LOG.error().$("WebSocket upgrade owner refused [fd=").$(context.getFd())
                    .$(", owner=").$safe(ownedBySink)
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .I$();
            if (managed) {
                stageManagedReject(
                        context,
                        bufferAddr,
                        bufferSize,
                        403,
                        "not_authorized",
                        "owned_by refused: " + e.getFlyweightMessage(),
                        sessionCookieValueBytes
                );
            } else {
                stageForbiddenReject(context, bufferAddr, bufferSize, "owned_by refused: " + e.getFlyweightMessage());
            }
            return false;
        }
        QwpIngressHttpProcessor.encodeOwnedBy(ownedByUtf8Sink, ownedByEchoSink);
        LOG.info().$("WebSocket connection names the owner of the tables and columns it auto-creates [fd=").$(context.getFd())
                .$(", owner=").$safe(ownedBySink)
                .I$();
        return true;
    }

    private int negotiateQwpVersion(HttpRequestHeader requestHeader, long fd) {
        int clientMaxVersion = QwpConstants.VERSION; // default if header absent
        Utf8Sequence maxVersionHeader = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_MAX_VERSION);
        if (maxVersionHeader != null) {
            int parsed = Numbers.parseNonNegativeIntQuiet(maxVersionHeader);
            if (parsed >= QwpConstants.VERSION) {
                clientMaxVersion = parsed;
            }
        }

        int negotiated = Math.min(clientMaxVersion, QwpConstants.VERSION);

        Utf8Sequence clientId = requestHeader.getHeader(QwpIngressHttpProcessor.HEADER_X_QWP_CLIENT_ID);
        if (clientId != null) {
            LOG.info().$("QWP version negotiated [fd=").$(fd)
                    .$(", clientId=").$safe(clientId)
                    .$(", clientMax=").$(clientMaxVersion)
                    .$(", negotiated=").$(negotiated).I$();
        } else {
            LOG.info().$("QWP version negotiated [fd=").$(fd)
                    .$(", clientMax=").$(clientMaxVersion)
                    .$(", negotiated=").$(negotiated).I$();
        }

        return negotiated;
    }

    private void processWebSocketFrames(HttpConnectionContext context, QwpIngressProcessorState state, long buffer, int bufferLen)
            throws ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToReadException {
        long bufferEnd = buffer + bufferLen;
        long pos = buffer;
        boolean hasPolledDurableProgress = false;
        boolean hasProcessedFrame = false;
        closeEchoDiscardedFrames = 0;

        try {
            // This entry poll is the wait's ONE deadline check per call and it
            // covers every frame the loop below discards (which is why that gate
            // does not poll per frame). It must sit here rather than only on
            // parsed-frame dispatch: a peer trickling a legal-size frame
            // byte-by-byte re-enters on every recv without completing a frame,
            // and both break-out paths below would bypass the deadline -- a
            // slowloris peer would keep the 5s wait alive indefinitely while the
            // active socket also dodges the idle reaper.
            if (state.isAwaitingCloseEcho()) {
                checkCloseEchoWaitExpiry(context, state);
            }
            while (pos < bufferEnd) {
                frameParser.reset();
                int consumed = frameParser.parse(pos, bufferEnd);

                if (frameParser.getState() == WebSocketFrameParser.STATE_ERROR) {
                    LOG.error().$("WebSocket frame error [fd=").$(context.getFd()).$(", code=").$(frameParser.getErrorCode()).I$();
                    if (state.isAwaitingCloseEcho()) {
                        // A malformed header destroys frame synchronization, so a
                        // later byte sequence cannot safely be recognized as the
                        // client's CLOSE echo. Drop all buffered garbage and let
                        // resumeRecv drain subsequent bytes until peer FIN or the
                        // bounded echo wait expires. Disconnecting immediately can
                        // close the fd with unread inbound bytes and reset the peer's
                        // unread final durable ACK/CLOSE tail.
                        state.onCloseEchoSyncLost();
                        pos = bufferEnd;
                        checkCloseEchoWaitExpiry(context, state);
                        return;
                    }
                    throw ServerDisconnectException.INSTANCE;
                }

                if (frameParser.getState() == WebSocketFrameParser.STATE_NEED_PAYLOAD) {
                    long totalFrameSize = frameParser.getHeaderSize() + frameParser.getPayloadLength();
                    if (totalFrameSize > recvBufferSize) {
                        // Payload declared in the frame header exceeds recv buffer capacity.
                        // Reject immediately instead of wasting bandwidth filling the buffer.
                        LOG.error().$("WebSocket frame too large [fd=").$(context.getFd())
                                .$(", payloadLength=").$(frameParser.getPayloadLength())
                                .$(", bufferSize=").$(recvBufferSize).I$();
                        if (state.isCommitBatchPending()) {
                            // The fatal CLOSE flushes acks first: the frames before
                            // this one must be committed by then. A demote refusing
                            // the commit sends the role-change CLOSE instead, and the
                            // checks below then stand down as they would for any
                            // CLOSE already on the wire.
                            commitPendingBatch(context, state);
                        }
                        if (state.isAwaitingCloseEcho()) {
                            // The frame can never complete within the buffer, so
                            // frame sync is unrecoverable and the echo can never
                            // be parsed. Switch to read-and-discard and drop
                            // everything buffered: advancing pos to bufferEnd
                            // makes the finally store recvBufferLen = 0, so no
                            // mid-frame garbage survives to be misread as a fake
                            // CLOSE opcode. No second CLOSE may go out.
                            state.onCloseEchoSyncLost();
                            checkCloseEchoWaitExpiry(context, state);
                            pos = bufferEnd;
                            return;
                        }
                        if (state.isCloseDraining()) {
                            // The refused batch commit sent the role-change CLOSE and
                            // half-closed: no second CLOSE may follow it.
                            pos = bufferEnd;
                            return;
                        }
                        sendFatalClose(context, state,
                                WebSocketCloseCode.MESSAGE_TOO_BIG,
                                "frame payload exceeds maximum size");
                        return; // CLOSE sent (echo wait or drain armed) or parked for resume.
                    }
                    break;
                }

                if (consumed == 0 || frameParser.getState() == WebSocketFrameParser.STATE_NEED_MORE) {
                    break;
                }

                // Frame parsed successfully
                int opcode = frameParser.getOpcode();
                if (state.isCommitBatchPending()
                        && (opcode != WebSocketOpcode.BINARY || !frameParser.isFin()
                        || isSchemaControlFrame(pos + frameParser.getHeaderSize(),
                        (int) frameParser.getPayloadLength(),
                        frameParser.isMasked() ? frameParser.getMaskKey() : 0))) {
                    // Anything but a complete data frame -- a control frame (a CLOSE's
                    // final acks precede the echo), a fragment refused with a fatal
                    // CLOSE that flushes acks, or a schema control frame whose reply
                    // send can block like an ack -- sees every earlier data frame
                    // committed. Commit BEFORE unmasking the frame and advancing past
                    // it: if the commit fails and its error send blocks, the frame
                    // stays buffered, still masked, and the resume pass parses and
                    // handles it once the batch is resolved.
                    if (!commitPendingBatch(context, state) && state.hasSentClose()) {
                        // A demote refused the commit and the server sent its CLOSE.
                        // This frame and the rest of the buffer arrived before that
                        // CLOSE: drop them, as the checks after handleWebSocketFrame
                        // below do. Nothing may follow the CLOSE, and none of these
                        // bytes can be the client's close echo.
                        pos = bufferEnd;
                        return;
                    }
                }
                boolean wasAwaitingCloseEcho = state.isAwaitingCloseEcho();
                long payloadPtr = pos + frameParser.getHeaderSize();
                int payloadLen = (int) frameParser.getPayloadLength();

                // Unmask payload -- except while awaiting the close echo:
                // every non-CLOSE inbound frame in that window is discarded
                // without its payload being read (handleWebSocketFrame's
                // discard gate). Skipping the O(payload) XOR pass denies a
                // wedged-but-chatty peer free CPU: payloads can approach the
                // configured receive-buffer size (2 MiB by default) and
                // repeat for the lifetime of the wait. CLOSE frames are the
                // exception: handleClose reads the close code for the operator
                // log line, and RFC 6455 caps control frame payloads at 125
                // bytes, so their unmask is O(1).
                if (frameParser.isMasked()
                        && (!state.isAwaitingCloseEcho() || opcode == WebSocketOpcode.CLOSE)) {
                    frameParser.unmaskPayload(payloadPtr, payloadLen);
                }

                // Advance past this frame BEFORE processing. If handleWebSocketFrame
                // throws (e.g. ACK backpressure), the committed frame won't be replayed.
                pos += consumed;

                handleWebSocketFrame(context, state, opcode, frameParser.isFin(), payloadPtr, payloadLen);
                hasProcessedFrame = true;
                if (opcode == WebSocketOpcode.PING) {
                    hasPolledDurableProgress = true;
                } else if (opcode == WebSocketOpcode.BINARY) {
                    // A normal BINARY frame may have committed new durable
                    // work after an earlier PING poll in the same recv. Only a
                    // role-deferral BINARY path polls internally.
                    hasPolledDurableProgress = state.isRoleChangeCloseDeferred();
                }
                if (!wasAwaitingCloseEcho && state.isAwaitingCloseEcho() && pos < bufferEnd) {
                    // The server sent its CLOSE while handling this frame. All
                    // bytes already returned by the preceding recv necessarily
                    // arrived before that CLOSE and therefore cannot contain its
                    // echo. Drop the pipelined suffix without parsing it; later
                    // receives use the bounded close-echo read cap above.
                    pos = bufferEnd;
                    return;
                }
                if (state.isCloseDraining()) {
                    // The write side is shut down. Every remaining buffered
                    // frame predates the server CLOSE, so discard the lot and
                    // let the post-CLOSE read-drain consume future input.
                    pos = bufferEnd;
                    return;
                }
            }

            if (state.isCommitBatchPending() && !commitPendingBatch(context, state) && state.hasSentClose()) {
                // A demote refused the commit and the server sent its CLOSE. A
                // partial frame still buffered arrived before that CLOSE, so it
                // cannot be the start of the client's close echo: drop it.
                pos = bufferEnd;
                return;
            }
            // Keep cumulative ACK progress available even when this recv ends
            // mid-frame. Durable progress polling is different: it scans every
            // table with outstanding work, so a partial-frame-only re-entry
            // must not repeat that scan without a meaningful frame event.
            flushPendingAck(context, state, hasProcessedFrame && !hasPolledDurableProgress);
        } catch (ServerDisconnectException e) {
            if (state.isCommitBatchPending()) {
                // Disconnecting without a CLOSE (a malformed frame): no ack can
                // reach the client, so committing would only turn its replay
                // into duplicates. The disconnect rolls the rows back; pin the
                // watermark below them meanwhile.
                LOG.info().$("WebSocket commit batch abandoned by a disconnect [fd=").$(context.getFd())
                        .$(", firstSeq=").$(state.getFirstCommitBatchSequence()).I$();
                state.abandonCommitBatch();
            }
            // Every teardown this method can reach -- handleWebSocketFrame's
            // CLOSE arm and the entry expiry poll both go through
            // gracefulCloseAndDisconnect -- drains inbound bytes into THIS
            // buffer, using it as scratch from offset 0. Whatever pos still
            // points at has been overwritten, so drop it: the compaction below
            // would otherwise memmove up to a full recv buffer of drained
            // garbage and record it as parked frame bytes. The connection is
            // going away in either case (a ServerDisconnectException always
            // ends in dispatcher.disconnect, whose onDisconnected() zeroes
            // recvBufferLen), so this changes no observable behaviour today --
            // it removes a pointless copy on teardown and keeps a future
            // non-terminal caller from parsing drained garbage as frames.
            pos = bufferEnd;
            throw e;
        } finally {
            if (state.isCommitBatchPending()) {
                // Every path out of the frame loop commits the batch first; one
                // that did not must not let a later ack cover rows that may never
                // commit. Pin the watermark below them; the client replays them.
                LOG.critical().$("WebSocket commit batch left pending by the frame loop [fd=").$(context.getFd())
                        .$(", firstSeq=").$(state.getFirstCommitBatchSequence()).I$();
                state.abandonCommitBatch();
            }
            // Compact unprocessed bytes to buffer start and update state.
            // Handles both normal exit (remaining=0) and exception unwind
            // (e.g. PeerIsSlowToReadException from trySendAck after a committed frame).
            int remaining = (int) (bufferEnd - pos);
            if (remaining > 0 && pos > buffer) {
                Unsafe.copyMemory(pos, buffer, remaining);
            }
            state.setRecvBufferLen(remaining);
            if (closeEchoDiscardedFrames > 0) {
                // One record per call, not per frame: the discard gate can fire
                // 43_690 times in a single capped echo-wait read.
                LOG.debug().$("WebSocket frames discarded awaiting close echo [fd=").$(context.getFd())
                        .$(", frames=").$(closeEchoDiscardedFrames).I$();
            }
            state.onRecvPassComplete(idleWriterReleaseMicros > 0);
        }

    }

    private void rejectFragmentedFrame(HttpConnectionContext context, QwpIngressProcessorState state, int opcode)
            throws PeerIsSlowToReadException, ServerDisconnectException {
        LOG.error()
                .$("WebSocket fragmented frame rejected, QWP requires unfragmented messages [fd=").$(context.getFd())
                .$(", opcode=").$safe(WebSocketOpcode.name(opcode))
                .$("] a WebSocket intermediary (proxy, load balancer) may be fragmenting frames; ")
                .$("configure it to pass WebSocket frames through without fragmentation, ")
                .$("or connect the QWP client directly to QuestDB")
                .I$();

        sendFatalClose(context, state,
                WebSocketCloseCode.PROTOCOL_ERROR,
                "fragmented WebSocket frames are not supported");
    }

    private void rejectTextFrame(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerIsSlowToReadException, ServerDisconnectException {
        LOG.error()
                .$("WebSocket text frame rejected, QWP accepts only binary frames [fd=").$(context.getFd())
                .I$();

        sendFatalClose(context, state,
                WebSocketCloseCode.UNSUPPORTED_DATA,
                "text frames are not supported, QWP requires binary frames");
    }

    /**
     * Sends the deferred error response stored in the processor state.
     * <p>
     * Used after a blocked ACK resumes and the original failure response must
     * be delivered before any later ACK activity can overtake it.
     */
    private void sendDeferredErrorResponse(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        sendErrorResponse(
                context,
                state,
                state.getDeferredErrorSequence(),
                state.getDeferredErrorStatus(),
                state.getDeferredErrorMessage()
        );
    }

    /**
     * Resume-path emission of a previously-deferred fatal CLOSE frame. Caller
     * has already drained the in-flight response that was blocking the send.
     * On success, half-closes the write side and raises ServerDisconnect. On
     * partial flush of the CLOSE frame itself, transitions to RESUME_CLOSE so
     * the next dispatcher tick finishes the flush.
     */
    private void sendDeferredFatalClose(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        assert state.isSendReady() : "sendDeferredFatalClose called in wrong state";

        int closeCode = state.getDeferredCloseCode();
        CharSequence reason = state.getDeferredCloseReason();
        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        int written = WebSocketFrameWriter.writeCloseFrame(bufferAddr, bufferSize, closeCode, reason);
        if (written <= 0) {
            // CLOSE frame did not fit the send buffer — abandon the protocol close.
            throw ServerDisconnectException.INSTANCE;
        }

        try {
            rawSocket.send(written);
        } catch (PeerIsSlowToReadException e) {
            // Bytes are queued in the framework buffer; the resume path
            // will finish flushing and disconnect.
            state.onFatalCloseSendBlocked();
            LOG.debug().$("Fatal CLOSE send blocked, deferring to resume [fd=").$(context.getFd()).I$();
            throw e;
        }

        finishServerFatalClose(context, state);
    }

    private void sendErrorResponse(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            long sequence,
            byte status,
            CharSequence errorMessage
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (!state.isSendReady()) {
            state.onErrorBlocked(status, sequence, errorMessage);
            throw PeerIsSlowToReadException.INSTANCE;
        }

        try {
            HttpRawSocket rawSocket = context.getRawResponseSocket();
            long bufferAddr = rawSocket.getBufferAddress();
            int bufferSize = rawSocket.getBufferSize();

            // Calculate payload size (UTF-8 byte count, capped at 1024 bytes)
            int msgLen = errorMessage != null ? Utf8s.utf8Bytes(errorMessage, 1024) : 0;
            int payloadLen = 9 + 2 + msgLen; // status + seq + len + msg
            int frameSize = WebSocketFrameWriter.headerSize(payloadLen, false) + payloadLen;

            if (frameSize <= bufferSize) {
                // The status byte is written by writeFeedbackFrame together with the feedback mode.
                long offset = bufferAddr + WebSocketFrameWriter.headerSize(payloadLen, false) + 1;

                // Write sequence (little-endian)
                Unsafe.putLong(offset, sequence);
                offset += 8;

                // Write message length (little-endian)
                Unsafe.putShort(offset, (short) msgLen);
                offset += 2;

                // Write message (UTF-16 to UTF-8 directly to native memory, no byte[] allocation)
                if (msgLen > 0) {
                    Utf8s.strCpyUtf8(errorMessage, offset, msgLen);
                }

                frameSize = writeFeedbackFrame(
                        state, state.getPendingErrorSchemaFeedback(), bufferAddr, bufferSize, payloadLen, status);
                rawSocket.send(frameSize);
                state.onErrorSent();
                LOG.debug().$("Sent error response [fd=").$(context.getFd())
                        .$(", seq=").$(sequence)
                        .$(", status=").$(status).I$();
            } else {
                LOG.critical().$("Buffer too small for error response [fd=").$(context.getFd())
                        .$(", required=").$(frameSize)
                        .$(", bufferSize=").$(bufferSize).I$();
                throw PeerDisconnectedException.INSTANCE;
            }
        } catch (PeerIsSlowToReadException e) {
            state.onErrorBlocked(status, sequence, errorMessage);
            LOG.debug().$("Failed to send error response [fd=").$(context.getFd())
                    .$(", seq=").$(sequence).I$();
            throw e;
        }
    }

    /**
     * Emits a fatal WebSocket CLOSE frame with the given protocol-level close
     * code, then enters the role-change echo wait, performs prompt role-change
     * teardown, or hands the connection to the bounded post-CLOSE read-drain.
     * Routes through the send state machine so the CLOSE lands even when an
     * ACK/durable-ACK is mid-flight:
     * <ul>
     *   <li>Awaiting close echo → a CLOSE is already on the wire and no frame
     *       may follow it (RFC 6455); polls the echo grace budget and returns
     *       without emitting a second CLOSE.</li>
     *   <li>State READY, send succeeds → enters the role-change close-echo
     *       wait when eligible, tears down a grace-expired role-change close
     *       promptly, or half-closes and drains any other fatal close.</li>
     *   <li>State READY, send returns PeerIsSlow → bytes queued in framework
     *       buffer, transitions to RESUME_CLOSE, throws PeerIsSlow.</li>
     *   <li>State not READY → stores (code, reason), transitions to
     *       *_THEN_CLOSE, throws PeerIsSlow.</li>
     *   <li>Peer already gone → ServerDisconnect.</li>
     * </ul>
     */
    private void sendFatalClose(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            int closeCode,
            CharSequence reason
    ) throws PeerIsSlowToReadException, ServerDisconnectException {
        sendFatalClose(context, state, closeCode, reason, false, false);
    }

    private void sendFatalClose(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            int closeCode,
            CharSequence reason,
            boolean isDurableProgressFlushed,
            boolean isDurableProgressCollected
    ) throws PeerIsSlowToReadException, ServerDisconnectException {
        if (state.isAwaitingCloseEcho()) {
            // Our role-change CLOSE is already on the wire and nothing may
            // follow it. The connection exists only to observe the client's
            // echo; poll the grace budget and stand down. This gate is the
            // structural guarantee that NO caller -- the per-opcode reject
            // paths, the too-large frame paths in the recv machinery -- can
            // emit a second CLOSE while the echo wait is in progress.
            checkCloseEchoWaitExpiry(context, state);
            return;
        }
        // Give the client one more chance to learn about already-committed
        // sequences before tearing the connection down. flushPendingAck is a
        // no-op when state is not READY (ACK already in flight), so it does
        // not interfere with the deferred path below.
        try {
            flushPendingAck(
                    context,
                    state,
                    !isDurableProgressFlushed && !isDurableProgressCollected,
                    isDurableProgressCollected
            );
        } catch (PeerDisconnectedException pde) {
            throw ServerDisconnectException.INSTANCE;
        } catch (PeerIsSlowToReadException slow) {
            // ACK just transitioned into RESUME_ACK during flush — defer the
            // CLOSE and surface the backpressure so the dispatcher resumes us.
            state.onFatalCloseBlocked(closeCode, reason);
            throw slow;
        }

        if (!state.isSendReady()) {
            // Some other in-flight response is still blocking. Queue the CLOSE
            // for the resume path.
            state.onFatalCloseBlocked(closeCode, reason);
            throw PeerIsSlowToReadException.INSTANCE;
        }

        HttpRawSocket rawSocket = context.getRawResponseSocket();
        long bufferAddr = rawSocket.getBufferAddress();
        int bufferSize = rawSocket.getBufferSize();

        int written = WebSocketFrameWriter.writeCloseFrame(bufferAddr, bufferSize, closeCode, reason);
        if (written <= 0) {
            throw ServerDisconnectException.INSTANCE;
        }

        try {
            rawSocket.send(written);
        } catch (PeerDisconnectedException pde) {
            throw ServerDisconnectException.INSTANCE;
        } catch (PeerIsSlowToReadException slow) {
            state.onFatalCloseSendBlocked();
            LOG.debug().$("Fatal CLOSE send blocked, deferring to resume [fd=").$(context.getFd()).I$();
            throw slow;
        }

        finishServerFatalClose(context, state);
    }

    /**
     * Attempts to send a cumulative ACK for the highest processed sequence.
     * <p>
     * State transitions (managed by {@link QwpIngressProcessorState}):
     * <ul>
     *   <li>READY + success → stays READY, updates lastAckedSequence</li>
     *   <li>READY + PeerIsSlowToReadException → transitions to SEND_STATE_RESUME_ACK, throws</li>
     * </ul>
     *
     * @param context the HTTP connection context
     * @param state   the per-connection processor state
     * @throws PeerIsSlowToReadException if the client's receive buffer is full (transitions to SEND_STATE_RESUME_ACK)
     * @throws PeerDisconnectedException if the client disconnected
     */
    private void trySendAck(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        assert state.isSendReady() : "trySendAck called in wrong state";

        int payloadLen = state.computeAckPayloadSize();
        int frameSize = WebSocketFrameWriter.headerSize(payloadLen, false) + payloadLen;
        long frameAddr = reserveFrame(context, state, frameSize);

        long sequence = state.getHighestProcessedSequence();
        // The status byte is written by writeFeedbackFrame together with the feedback mode.
        long writeAddr = frameAddr + WebSocketFrameWriter.headerSize(payloadLen, false);
        Unsafe.putLong(writeAddr + 1, sequence);
        QwpIngressProcessorState.writeTableSeqTxnEntries(writeAddr + 9, state.getPendingAckSeqTxns());
        // A staged frame is exactly frameSize bytes, so it has no room for schemas and its
        // feedback degrades to INVALIDATE_ALL; stage a larger frame if that matters.
        frameSize = writeFeedbackFrame(
                state,
                state.getPendingAckSchemaFeedback(),
                frameAddr,
                state.hasStagedFrame() ? frameSize : context.getRawResponseSocket().getBufferSize(),
                payloadLen,
                STATUS_OK
        );

        try {
            sendFrame(context, state, frameSize);
            state.onAckSent(sequence);
            LOG.debug().$("Sent cumulative ACK [fd=").$(context.getFd()).$(", upTo=").$(sequence).I$();
        } catch (PeerIsSlowToReadException e) {
            // OS buffer full - transition to SENDING state
            state.onAckBlocked(sequence);
            LOG.debug().$("ACK blocked, transitioning to SENDING [fd=").$(context.getFd())
                    .$(", seq=").$(sequence).I$();
            throw e;
        }
    }

    private void trySendCollectedDurableAck(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        assert state.isSendReady() : "trySendCollectedDurableAck called in wrong state";

        // Additive LOCAL stream first (LOCAL|REPLICATED grants only): the local
        // frontier runs ahead of the replicated one, so its progress frame is
        // the earlier signal. A blocked send parks with the stream marker set
        // (see setSendingLocalDurableAck), so completing it advances only the
        // LOCAL watermark. The RESUME_DURABLE_ACK continuation then re-enters
        // trySendDurableAck, which re-collects both streams and sends whatever
        // remains. The close continuations do the same before they close:
        // RESUME_DURABLE_ACK_THEN_CLOSE (finishDeferredFatalClose) and
        // RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE (finishClientCloseResponse)
        // run flushPendingAck, so the final replicated ack precedes the CLOSE,
        // and a new block re-parks the close behind that frame. Teardown is
        // different on purpose: onConnectionClosed's drainPendingResponse
        // finishes a frame parked ahead of a client-close response and skips
        // the response, and leaves a parked fatal close unsent; only the
        // best-effort flushPendingAck that follows may send more.
        CharSequenceLongHashMap localProgress = state.getLocalDurableProgressSnapshot();
        if (localProgress.size() > 0) {
            state.setSendingLocalDurableAck(true);
            trySendDurableAckFrame(context, state, STATUS_LOCAL_DURABLE_ACK, localProgress,
                    state.computeLocalDurableAckPayloadSize());
        }

        CharSequenceLongHashMap progress = state.getDurableProgressSnapshot();
        if (progress.size() == 0) {
            return;
        }
        state.setSendingLocalDurableAck(false);
        // A LOCAL-only grant's primary stream reports the local-fsync frontier
        // and must carry the matching status byte; any grant that includes
        // REPLICATED reports the replicated frontier as STATUS_DURABLE_ACK.
        byte status = DurabilityTier.hasReplicated(state.getDurableAckTiers())
                ? STATUS_DURABLE_ACK
                : STATUS_LOCAL_DURABLE_ACK;
        trySendDurableAckFrame(context, state, status, progress, state.computeDurableAckPayloadSize());
    }

    private void trySendDurableAckFrame(
            HttpConnectionContext context,
            QwpIngressProcessorState state,
            byte status,
            CharSequenceLongHashMap progress,
            int payloadLen
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        int frameSize = WebSocketFrameWriter.headerSize(payloadLen, false) + payloadLen;
        long frameAddr = reserveFrame(context, state, frameSize);

        int headerLen = WebSocketFrameWriter.writeBinaryFrameHeader(frameAddr, payloadLen);
        long writeAddr = frameAddr + headerLen;
        Unsafe.putByte(writeAddr, status);
        QwpIngressProcessorState.writeTableSeqTxnEntries(writeAddr + 1, progress);

        try {
            sendFrame(context, state, frameSize);
            state.onDurableAckSent();
            LOG.debug().$("Sent durable ACK [fd=").$(context.getFd())
                    .$(", status=").$(status)
                    .$(", numOfTables=").$(progress.size()).I$();
        } catch (PeerIsSlowToReadException e) {
            state.onDurableAckBlocked();
            LOG.debug().$("Durable ACK blocked [fd=").$(context.getFd()).I$();
            throw e;
        }
    }

    private void trySendDurableAck(HttpConnectionContext context, QwpIngressProcessorState state)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        assert state.isSendReady() : "trySendDurableAck called in wrong state";

        state.collectDurableProgress(engine.getDurableAckRegistry());
        trySendCollectedDurableAck(context, state);
    }

    /**
     * Completes an ACK/NACK frame whose base payload the caller has already
     * written at {@code bufferAddr + headerSize(basePayloadLen)}, with the
     * status byte left unset. Appends schema feedback when negotiated, moves
     * the payload if the larger payload needs a longer frame header, then
     * writes the frame header and the status byte with the feedback mode.
     *
     * @return the complete frame size in bytes
     */
    private int writeFeedbackFrame(
            QwpIngressProcessorState state,
            LowerCaseCharSequenceObjHashMap<String> tableNames,
            long bufferAddr,
            int bufferSize,
            int basePayloadLen,
            byte status
    ) {
        int headerLen = WebSocketFrameWriter.headerSize(basePayloadLen, false);
        long payloadAddr = bufferAddr + headerLen;
        int payloadLen = basePayloadLen;
        byte mode = 0;
        if (state.isSchemaEnabled()) {
            int suffixLen = QwpSchemaControl.encodeFeedback(
                    engine,
                    state.getSecurityContext(),
                    tableNames,
                    payloadAddr + basePayloadLen,
                    maxWebSocketPayload(bufferSize) - basePayloadLen,
                    Math.min(QwpSchemaControl.MAX_MESSAGE_SIZE, bufferSize - WebSocketFrameWriter.MAX_UNMASKED_HEADER_SIZE)
                            - QwpConstants.HEADER_SIZE
            );
            if (suffixLen < 0) {
                mode = SCHEMA_FEEDBACK_MODE_INVALIDATE_ALL;
            } else if (suffixLen > 0) {
                mode = SCHEMA_FEEDBACK_MODE_UPDATES;
                payloadLen += suffixLen;
            }
        }
        int finalHeaderLen = WebSocketFrameWriter.headerSize(payloadLen, false);
        if (finalHeaderLen != headerLen) {
            Vect.memmove(bufferAddr + finalHeaderLen, payloadAddr, payloadLen);
            payloadAddr = bufferAddr + finalHeaderLen;
            headerLen = finalHeaderLen;
        }
        WebSocketFrameWriter.writeBinaryFrameHeader(bufferAddr, payloadLen);
        Unsafe.putByte(payloadAddr, (byte) (status | mode));
        return headerLen + payloadLen;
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
    // throws HttpException instead of finalising the 101 handshake.
    private static final class RejectFlushTracker implements Mutable {
        int pendingBytes;

        @Override
        public void clear() {
            pendingBytes = 0;
        }
    }

}
