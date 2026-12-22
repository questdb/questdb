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

package io.questdb.test.cutlass.qwp.e2e;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.cutlass.http.DefaultHttpContextConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRequestHandlerFactory;
import io.questdb.cutlass.http.HttpServer;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.server.QwpIngressHttpProcessor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.ObjHashSet;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class AbstractQwpWebSocketTest extends AbstractCairoTest {

    // Default close drain timeout (5s) is too tight: worst-case WS fragmentation
    // (recvChunk=1) drives one kqueue/epoll round-trip per byte against the
    // single-worker test server, so large payloads or fuzz batches with concurrent
    // WAL apply can push close() drain past a minute on loaded CI. 5 minutes covers
    // that without masking real bugs.
    private static final long CLOSE_FLUSH_TIMEOUT_MS = 300_000L;
    private static final Log LOG = LogFactory.getLog(AbstractQwpWebSocketTest.class);
    // Factory provider of the HTTP server runInContext() starts, e.g. for the security contexts of its connections.
    protected FactoryProvider factoryProvider = DefaultFactoryProvider.INSTANCE;
    protected long qwpMaxUncommittedRows = -1;
    protected int recvChunk;
    protected int sendChunk;
    protected WorkerPoolMode workerPoolMode;

    @Before
    public void setUpFragmentationChunks() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        qwpMaxUncommittedRows = -1;
        recvChunk = 1 + rnd.nextInt(500);
        sendChunk = 1 + rnd.nextInt(500);
        workerPoolMode = TestUtils.getWorkerPoolMode(rnd);
    }

    /**
     * Build a plain WS sender against {@code localhost:port} via
     * {@link Sender#fromConfig(CharSequence)}. Tests should construct senders
     * through this helper (or {@code Sender.fromConfig} directly) so that
     * refactoring of the {@link QwpWebSocketSender}'s programmatic
     * constructors / {@code connect(...)} overloads cannot break tests.
     */
    protected static QwpWebSocketSender connectWs(int port) {
        return (QwpWebSocketSender) Sender.fromConfig(
                "ws::addr=localhost:" + port + ";close_flush_timeout_millis=" + CLOSE_FLUSH_TIMEOUT_MS + ";");
    }

    /**
     * Plain WS sender with a registered async error handler. Use when a test
     * needs to observe server-side rejections deterministically — the handler
     * fires on the dispatcher daemon thread for every {@code SenderError}
     * (including informational {@link SenderError.Policy#RETRIABLE} strikes,
     * which never throw from {@code flush()}).
     */
    protected static QwpWebSocketSender connectWs(int port, SenderErrorHandler errorHandler) {
        return (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + port)
                .errorHandler(errorHandler)
                .closeFlushTimeoutMillis(CLOSE_FLUSH_TIMEOUT_MS)
                .build();
    }

    /**
     * Like {@link #connectWs(int, SenderErrorHandler)} but pins the
     * poison-frame detector threshold ({@code max_frame_rejections}).
     * Error-path tests pass {@code 1} so a rejection that is deterministic
     * under byte-identical replay escalates to its
     * {@link SenderError.Category#PROTOCOL_VIOLATION} terminal on the first
     * strike instead of reconnect-replaying the frame
     * {@code max_frame_rejections - 1} more times.
     * <p>
     * The poison-min-escalation window is also pinned to {@code 0}: without it
     * the detector waits out its default 5s wall-time gate before escalating a
     * deterministic rejection, reconnect-replaying the doomed frame the whole
     * time. Error tests assert the terminal, not the gate, so 0 makes each
     * rejected sub-case escalate at once instead of after ~5s.
     */
    protected static QwpWebSocketSender connectWs(int port, SenderErrorHandler errorHandler, int maxFrameRejections) {
        return connectWs(port, errorHandler, maxFrameRejections, Sender.SchemaMode.AUTO);
    }

    /**
     * Like {@link #connectWs(int, SenderErrorHandler, int)} with an explicit
     * {@code schema_mode}. {@link Sender.SchemaMode#OFF} keeps the legacy
     * contract, so rows the schema-aware sender would refuse locally reach
     * the server's own validation.
     */
    protected static QwpWebSocketSender connectWs(
            int port,
            SenderErrorHandler errorHandler,
            int maxFrameRejections,
            Sender.SchemaMode schemaMode
    ) {
        return (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + port)
                .errorHandler(errorHandler)
                .maxFrameRejections(maxFrameRejections)
                .poisonMinEscalationWindowMillis(0)
                .closeFlushTimeoutMillis(CLOSE_FLUSH_TIMEOUT_MS)
                .schemaMode(schemaMode)
                .build();
    }

    /**
     * Close a sender whose last flushed frame the server deterministically
     * rejected. NACK policy v2 has no drop policy: the rejection ends in a
     * latched terminal — the poisoned-frame
     * {@link SenderError.Category#PROTOCOL_VIOLATION} escalation of a
     * RETRIABLE rejection, or the direct TERMINAL of a
     * {@link SenderError.Category#SCHEMA_MISMATCH} — that must surface loudly
     * on exactly one channel: the async error handler, or a throw from
     * {@code close()} when the handler has not received it yet
     * ({@code close()} suppresses the double-signal once the handler owns the
     * terminal). Asserts the surfaced terminal has {@code expectedCategory}
     * and embeds every {@code expectedMsgParts} fragment (the poison message
     * carries the server's last NACK verbatim in its {@code last: ...}
     * suffix).
     * <p>
     * When {@code expectedCategory} is null the close is lenient: a body
     * assertion is already propagating and must not be masked by close-path
     * signals.
     */
    protected static void assertRejectionTerminalOnClose(
            QwpWebSocketSender sender,
            CompletableFuture<SenderError> terminalFut,
            SenderError.Category expectedCategory,
            String... expectedMsgParts
    ) {
        LineSenderServerException closeError = null;
        try {
            sender.close();
        } catch (LineSenderServerException e) {
            closeError = e;
        }
        if (expectedCategory == null) {
            return;
        }
        String msg;
        if (closeError != null) {
            Assert.assertSame(expectedCategory, closeError.getServerError().getCategory());
            msg = closeError.getMessage();
        } else {
            SenderError terminal;
            try {
                terminal = terminalFut.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("close() did not throw and no TERMINAL SenderError reached the handler", e);
            }
            Assert.assertSame(expectedCategory, terminal.getCategory());
            msg = terminal.getServerMessage();
        }
        for (int i = 0, n = expectedMsgParts.length; i < n; i++) {
            String part = expectedMsgParts[i];
            Assert.assertTrue("Expected rejection terminal containing '" + part + "' but got: " + msg,
                    msg != null && msg.contains(part));
        }
    }

    // Asserts that the first error the sender's handler saw is the retriable refusal of a block for a table that was
    // renamed under the connection, which the client replays on a new connection.
    protected static void assertRenameRefusal(List<SenderError> errors, String tableName) throws Exception {
        TestUtils.assertEventually(() -> {
            Assert.assertFalse("the server must refuse the block for the renamed table", errors.isEmpty());
            final SenderError error = errors.get(0);
            Assert.assertSame(SenderError.Category.WRITE_ERROR, error.getCategory());
            Assert.assertSame(SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
            Assert.assertEquals("table is being renamed, cannot ingest [table=" + tableName + ']', error.getServerMessage());
        });
    }

    /**
     * Plain WS sender combining the legacy auto-flush tunables of
     * {@link #connectWs(int, int, int, long)} with a registered async
     * error handler. Used by tests that need to assert on both batching
     * behaviour and async server rejections.
     * <p>
     * Sentinel translation matches the all-tunables overload: 0 or
     * {@link Integer#MAX_VALUE} for rows/bytes maps to "off"; an interval
     * whose milliseconds exceed {@link Integer#MAX_VALUE} also maps to "off".
     */
    protected static QwpWebSocketSender connectWs(
            int port,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            SenderErrorHandler errorHandler
    ) {
        int rows = (autoFlushRows <= 0 || autoFlushRows == Integer.MAX_VALUE) ? 0 : autoFlushRows;
        int bytes = (autoFlushBytes <= 0 || autoFlushBytes == Integer.MAX_VALUE) ? 0 : autoFlushBytes;
        long millis = autoFlushIntervalNanos / 1_000_000L;
        int intervalMillis = (autoFlushIntervalNanos <= 0 || millis > Integer.MAX_VALUE) ? 0 : (int) millis;
        return (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + port)
                .errorHandler(errorHandler)
                .autoFlushRows(rows)
                .autoFlushBytes(bytes)
                .autoFlushIntervalMillis(intervalMillis)
                .closeFlushTimeoutMillis(CLOSE_FLUSH_TIMEOUT_MS)
                .build();
    }

    /**
     * TLS variant of {@link #connectWs(int)}; trusts everything (test only).
     */
    protected static QwpWebSocketSender connectWss(int port) {
        return (QwpWebSocketSender) Sender.fromConfig(
                "wss::addr=localhost:" + port + ";tls_verify=unsafe_off;");
    }

    /**
     * Plain WS sender with the legacy auto-flush tunables that existed on
     * {@code QwpWebSocketSender.connect(...)}. Maps to connect-string keys:
     * {@code auto_flush_rows}, {@code auto_flush_bytes}, {@code auto_flush_interval}
     * (millis). Sentinel translation: {@code Integer.MAX_VALUE} or {@code 0} for
     * rows/bytes maps to {@code off}; an interval whose milliseconds exceed
     * {@link Integer#MAX_VALUE} also maps to {@code off}.
     */
    protected static QwpWebSocketSender connectWs(
            int port,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos
    ) {
        StringBuilder cfg = new StringBuilder("ws::addr=localhost:").append(port).append(';');
        appendAutoFlushRows(cfg, autoFlushRows);
        appendAutoFlushBytes(cfg, autoFlushBytes);
        appendAutoFlushInterval(cfg, autoFlushIntervalNanos);
        cfg.append("close_flush_timeout_millis=").append(CLOSE_FLUSH_TIMEOUT_MS).append(';');
        return (QwpWebSocketSender) Sender.fromConfig(cfg.toString());
    }

    private static void appendAutoFlushBytes(StringBuilder cfg, int autoFlushBytes) {
        if (autoFlushBytes <= 0 || autoFlushBytes == Integer.MAX_VALUE) {
            cfg.append("auto_flush_bytes=off;");
        } else {
            cfg.append("auto_flush_bytes=").append(autoFlushBytes).append(';');
        }
    }

    private static void appendAutoFlushInterval(StringBuilder cfg, long autoFlushIntervalNanos) {
        long millis = autoFlushIntervalNanos / 1_000_000L;
        if (autoFlushIntervalNanos <= 0 || millis > Integer.MAX_VALUE) {
            cfg.append("auto_flush_interval=off;");
        } else {
            cfg.append("auto_flush_interval=").append(millis).append(';');
        }
    }

    private static void appendAutoFlushRows(StringBuilder cfg, int autoFlushRows) {
        if (autoFlushRows <= 0 || autoFlushRows == Integer.MAX_VALUE) {
            cfg.append("auto_flush_rows=off;");
        } else {
            cfg.append("auto_flush_rows=").append(autoFlushRows).append(';');
        }
    }

    protected void runInContext(QwpTestContext r) throws Exception {
        runInContext(r, 65_536, recvChunk, sendChunk, true, null);
    }

    protected void runInContext(QwpTestContext r, SecurityContext securityContext) throws Exception {
        runInContext(r, 65_536, recvChunk, sendChunk, true, securityContext);
    }

    protected void runInContext(QwpTestContext r, int recvBufferSize) throws Exception {
        runInContext(r, recvBufferSize, recvChunk, sendChunk, true, null);
    }

    protected void runInContext(QwpTestContext r, int recvBufferSize, int forceRecvFragmentationChunkSize) throws Exception {
        runInContext(r, recvBufferSize, forceRecvFragmentationChunkSize, sendChunk, true, null);
    }

    protected void runInContext(QwpTestContext r, int recvBufferSize, int forceRecvFragmentationChunkSize, int forceSendFragmentationChunkSize) throws Exception {
        runInContext(r, recvBufferSize, forceRecvFragmentationChunkSize, forceSendFragmentationChunkSize, true, null);
    }

    protected void runInContext(QwpTestContext r, int recvBufferSize, int forceRecvFragmentationChunkSize, int forceSendFragmentationChunkSize, int sendBufferSize, SecurityContext securityContext) throws Exception {
        runInContext(r, recvBufferSize, forceRecvFragmentationChunkSize, forceSendFragmentationChunkSize, true, securityContext, sendBufferSize);
    }

    protected void runInContextNoAutoCreate(QwpTestContext r) throws Exception {
        runInContext(r, 65_536, recvChunk, sendChunk, false, null);
    }

    private void runInContext(QwpTestContext r, int recvBufferSize, int forceRecvFragmentationChunkSize, int forceSendFragmentationChunkSize, boolean autoCreateNewColumns, SecurityContext securityContext) throws Exception {
        runInContext(r, recvBufferSize, forceRecvFragmentationChunkSize, forceSendFragmentationChunkSize, autoCreateNewColumns, securityContext, -1);
    }

    private void runInContext(QwpTestContext r, int recvBufferSize, int forceRecvFragmentationChunkSize, int forceSendFragmentationChunkSize, boolean autoCreateNewColumns, SecurityContext securityContext, int sendBufferSize) throws Exception {
        final FactoryProvider effectiveFactoryProvider = securityContext == null ? this.factoryProvider : new DefaultFactoryProvider() {
            @Override
            public @NotNull SecurityContextFactory getSecurityContextFactory() {
                return (principalContext, interfaceId) -> securityContext;
            }
        };
        final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(
                configuration,
                new DefaultHttpContextConfiguration() {
                    @Override
                    public int getForceRecvFragmentationChunkSize() {
                        return forceRecvFragmentationChunkSize;
                    }

                    @Override
                    public int getForceSendFragmentationChunkSize() {
                        return forceSendFragmentationChunkSize;
                    }
                }
        ) {
            @Override
            public int getBindPort() {
                return 0;
            }

            @Override
            public FactoryProvider getFactoryProvider() {
                return effectiveFactoryProvider;
            }

            @Override
            public LineHttpProcessorConfiguration getLineHttpProcessorConfiguration() {
                if (autoCreateNewColumns && qwpMaxUncommittedRows < 0) {
                    return super.getLineHttpProcessorConfiguration();
                }
                final long maxUncommittedRowsOverride = qwpMaxUncommittedRows;
                return new DefaultLineHttpProcessorConfiguration(configuration) {
                    @Override
                    public boolean autoCreateNewColumns() {
                        return autoCreateNewColumns;
                    }

                    @Override
                    public long getQwpMaxUncommittedRows() {
                        return maxUncommittedRowsOverride >= 0 ? maxUncommittedRowsOverride : super.getQwpMaxUncommittedRows();
                    }
                };
            }

            @Override
            public int getRecvBufferSize() {
                return recvBufferSize;
            }

            @Override
            public int getSendBufferSize() {
                return sendBufferSize > 0 ? sendBufferSize : super.getSendBufferSize();
            }
        };

        assertMemoryLeak(() -> {
            try (
                    TestWorkerPool workerPool = new TestWorkerPool(1, workerPoolMode);
                    HttpServer server = new HttpServer(httpConfig, workerPool, PlainSocketFactory.INSTANCE)
            ) {
                server.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        return httpConfig.getContextPathQWP();
                    }

                    @Override
                    public QwpIngressHttpProcessor newInstance() {
                        return new QwpIngressHttpProcessor(engine, httpConfig);
                    }
                });
                WorkerPoolUtils.setupWriterJobs(workerPool, engine);
                workerPool.start(LOG);
                try {
                    r.run(server.getPort());
                } catch (Throwable err) {
                    LOG.error().$("Stopping QWP worker pool because of an error").$(err).$();
                    throw err;
                } finally {
                    workerPool.halt();
                    Path.clearThreadLocals();
                }
            }
        });
    }

    @FunctionalInterface
    public interface QwpTestContext {
        void run(int port) throws Exception;
    }
}
