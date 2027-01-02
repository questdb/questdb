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

package io.questdb.test.cutlass.websocket;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.DefaultDurableAckRegistry;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cairo.wal.LocalDurableAckRegistry;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.http.DefaultHttpContextConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpContextConfiguration;
import io.questdb.cutlass.http.HttpCookieHandler;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpHeaderParser;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressHttpProcessor;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.cutlass.qwp.server.QwpManagedUpgradeValidator;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PlainSocketFactory;
import io.questdb.network.ServerDisconnectException;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntToLongFunction;

import static io.questdb.test.cutlass.websocket.QwpIngressWireHarness.*;

public class QwpManagedUpgradeProcessorTest extends AbstractCairoTest {

    private static final int MANAGED_BUFFER_SIZE = 16_384;
    private static final String SAMPLE_BINDING_B64 = "eyJkYXRhYmFzZV9pZCI6IjAxOTYwMDAwLTAwMDAtNzAwMC04MDAwLTAwMDAwMDAwMDAwMiJ9";

    @Test
    public void testCommitAfterMaxUncommittedRowsAutoCommitAcksEvenIfGateCloses() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Unmanaged read-only flip right after QwpWalAppender's cap=1 auto-commit,
            //    before state.commit(): frame 0 already committed its sole row and MUST be ACKed
            //    rather than rejected (which would make the client replay and duplicate it).
            execute("CREATE TABLE tab_ro (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger readOnlyCalls = new AtomicInteger();
            try (CairoEngine hookEngine = new CairoEngine(new DefaultTestCairoConfiguration(root)) {
                @Override
                public boolean isReadOnlyMode() {
                    // Frame 0 at cap=1 calls isReadOnlyMode() in:
                    //   1: prepareMessage(), 2: joinCommitBatch(), 3: processPreparedMessage(),
                    //   4 & 5: TableUpdateDetails.commit(true) inside QwpWalAppender.
                    // Flip to read-only starting at call 6 (the next frame's prepareMessage, or any
                    // spurious check in state.commit()).
                    return readOnlyCalls.incrementAndGet() >= 6;
                }
            }) {
                HttpFullFatServerConfiguration capOneConfig = managedHttpConfig(MANAGED_BUFFER_SIZE, 1);
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(hookEngine, capOneConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_ro", 11L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_ro", 22L, 2_000_000L));
                byte[] wire = concat(frame0, frame1);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        capOneConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            capOneConfig.getSendBufferSize(),
                            hookEngine,
                            capOneConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    getLV().set(context, state);
                    try {
                        drive(processor, context, nf, wire.length);
                    } catch (ServerDisconnectException ignore) {
                        // frame 1 triggers role-change close
                    }
                    drainWalQueue(hookEngine);
                    Assert.assertEquals("frame 0 auto-committed before demote must be acked", 0L, maxCumulativeOkAck(rawSocket.sentFrames));
                    Assert.assertFalse("frame 0 must not be NACKed", hasErrorResponseForSeq(rawSocket.sentFrames, 0));
                    Assert.assertTrue("frame 0 ack must carry its committed seqTxn", okAckSeqTxn(rawSocket.sentFrames, 0, "tab_ro") >= 1L);
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }
            assertQuery("SELECT v FROM tab_ro").noLeakCheck().expectSize().returns("v\n11\n");

            // 2. Managed execution gate closes right after QwpWalAppender's cap=1 auto-commit,
            //    before state.commit(): frame 0 already committed its row and MUST still succeed
            //    and report its seqTxn; frame 1 MUST be refused.
            execute("CREATE TABLE tab_mg (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicBoolean admitted = new AtomicBoolean(true);
            final AtomicInteger closeCount = new AtomicInteger();
            HttpFullFatServerConfiguration capOneConfig = managedHttpConfig(MANAGED_BUFFER_SIZE, 1);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    capOneConfig.getSendBufferSize(),
                    engine,
                    capOneConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted::get, closeCount, null));

                feedMessage(state, oneRowMessage("tab_mg", 33L, 1_000_000L));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertTrue(state.isOk());

                // Revoke gate AFTER QwpWalAppender already committed the single row at cap=1.
                admitted.set(false);
                state.commit();
                Assert.assertTrue("commit after cap=1 auto-commit must stay ok", state.isOk());
                Assert.assertFalse("commit after cap=1 auto-commit must not flag role-change close", state.isRoleChangeClosePending());
                state.clear();

                // Next message MUST be refused immediately.
                feedMessage(state, oneRowMessage("tab_mg", 44L, 2_000_000L));
                state.prepareMessage();
                Assert.assertFalse("subsequent frame after revocation must fail", state.isOk());
                Assert.assertTrue("subsequent frame after revocation must trigger role-change close", state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
            }
            Assert.assertEquals(1, closeCount.get());
            drainWalQueue();
            assertQuery("SELECT v FROM tab_mg").noLeakCheck().expectSize().returns("v\n33\n");
        });
    }

    @Test
    public void testHttpHeaderParserDetectsDuplicateHeadersAndResetsOnClear() throws Exception {
        assertMemoryLeak(() -> {
            ObjectPool<DirectUtf8String> pool = new ObjectPool<>(DirectUtf8String.FACTORY, 64);
            try (HttpHeaderParser parser = new HttpHeaderParser(16_384, pool)) {
                String duplicateReq = "GET /write/v4 HTTP/1.1\r\n"
                        + "Host: localhost:9000\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        + "Sec-WebSocket-Version: 13\r\n"
                        + "X-QWP-Managed-Format: mc/1\r\n"
                        + "x-qwp-managed-format: mc/1\r\n"
                        + "X-QWP-Managed-Binding: aaa\r\n"
                        + "X-QWP-Managed-Binding: bbb\r\n"
                        + "X-QWP-Request-Durable-Ack: true\r\n"
                        + "\r\n";
                byte[] bytes = duplicateReq.getBytes(StandardCharsets.US_ASCII);
                long ptr = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < bytes.length; i++) {
                        Unsafe.putByte(ptr + i, bytes[i]);
                    }
                    parser.parse(ptr, ptr + bytes.length, true, false);
                    Assert.assertTrue(parser.hasDuplicateHeader(new Utf8String("X-QWP-Managed-Format")));
                    Assert.assertTrue(parser.hasDuplicateHeader(new Utf8String("X-QWP-Managed-Binding")));
                    Assert.assertFalse(parser.hasDuplicateHeader(new Utf8String("X-QWP-Request-Durable-Ack")));
                    Assert.assertFalse(parser.hasDuplicateHeader(new Utf8String("Sec-WebSocket-Key")));
                } finally {
                    Unsafe.free(ptr, bytes.length, MemoryTag.NATIVE_DEFAULT);
                }

                // Clear and parse a clean request without duplicates: duplicate tracking MUST reset.
                parser.clear();
                String cleanReq = "GET /write/v4 HTTP/1.1\r\n"
                        + "Host: localhost:9000\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        + "Sec-WebSocket-Version: 13\r\n"
                        + "X-QWP-Managed-Format: mc/1\r\n"
                        + "X-QWP-Managed-Binding: aaa\r\n"
                        + "X-QWP-Request-Durable-Ack: true\r\n"
                        + "\r\n";
                byte[] cleanBytes = cleanReq.getBytes(StandardCharsets.US_ASCII);
                long cleanPtr = Unsafe.malloc(cleanBytes.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < cleanBytes.length; i++) {
                        Unsafe.putByte(cleanPtr + i, cleanBytes[i]);
                    }
                    parser.parse(cleanPtr, cleanPtr + cleanBytes.length, true, false);
                    Assert.assertFalse(parser.hasDuplicateHeader(new Utf8String("X-QWP-Managed-Format")));
                    Assert.assertFalse(parser.hasDuplicateHeader(new Utf8String("X-QWP-Managed-Binding")));
                    Assert.assertFalse(parser.hasDuplicateHeader(new Utf8String("X-QWP-Request-Durable-Ack")));
                } finally {
                    Unsafe.free(cleanPtr, cleanBytes.length, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testManagedDirectWatermarkAdvancesDurableAckAndSupportsTableGoneAndStrictTableId() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dw_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token1 = engine.verifyTableName("dw_tab");
            final Map<Integer, Long> watermarks = new ConcurrentHashMap<>();
            final AtomicInteger closeCount = new AtomicInteger();
            final AtomicInteger fallbackRegistryCalls = new AtomicInteger();
            final DurableAckRegistry fallbackDetectorRegistry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return -1L;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    fallbackRegistryCalls.incrementAndGet();
                    return -1L;
                }

                @Override
                public boolean isEnabled() {
                    return false;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return false;
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };

            // Strict direct-watermark session: rejects null dirName or negative tableId,
            // declares suppliesDurableWatermarks() = true so handshake never probes (null, -1).
            final QwpManagedUpgradeValidator.ManagedQwpSession strictSession = new QwpManagedUpgradeValidator.ManagedQwpSession() {
                @Override
                public @NotNull String canonicalBindingHeader() {
                    return SAMPLE_BINDING_B64;
                }

                @Override
                public @NotNull String canonicalFormatHeader() {
                    return QwpManagedUpgradeValidator.FORMAT_MC1;
                }

                @Override
                public void close() {
                    closeCount.incrementAndGet();
                }

                @Override
                public long durableUploadedTxn(@Nullable CharSequence tableDirName, int tableId) {
                    if (tableDirName == null || tableId < 0) {
                        throw new IllegalArgumentException("invalid table lookup: " + tableDirName + "/" + tableId);
                    }
                    return watermarks.getOrDefault(tableId, -1L);
                }

                @Override
                public boolean isWriteAdmitted() {
                    return true;
                }

                @Override
                public boolean suppliesDurableWatermarks() {
                    return true;
                }
            };

            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                engine.setDurableAckRegistry(fallbackDetectorRegistry);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> strictSession);
                try (
                        MockManagedRequestHeader header = validManagedHeader();
                        TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(context);
                    processor.onRequestComplete(context);
                    String resp = readResponse(bufAddr, context.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Durable-Ack: enabled\r\n"));

                    QwpIngressProcessorState state = getLV().get(context);
                    Assert.assertNotNull(state);

                    // Commit row 1 on incarnation 1.
                    feedMessage(state, oneRowMessage("dw_tab", 1L, 1_000_000L));
                    state.prepareMessage();
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.isOk());
                    state.clear();

                    // Before watermark advances, nothing is covered.
                    CharSequenceLongHashMap snap0 = state.collectDurableProgress(fallbackDetectorRegistry);
                    Assert.assertEquals(0, snap0.size());
                    Assert.assertFalse(state.isDurableProgressSnapshotFullyUploaded());

                    // Advance direct watermark to seqTxn 1.
                    watermarks.put(token1.getTableId(), 1L);
                    CharSequenceLongHashMap snap1 = state.collectDurableProgress(fallbackDetectorRegistry);
                    Assert.assertEquals(1, snap1.size());
                    Assert.assertEquals(1L, snap1.get("dw_tab"));
                    Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
                    state.onDurableAckSent();

                    // Commit row 2 on incarnation 1 (still not uploaded), then drop and recreate dw_tab.
                    feedMessage(state, oneRowMessage("dw_tab", 2L, 2_000_000L));
                    state.prepareMessage();
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.isOk());
                    state.clear();

                    execute("DROP TABLE dw_tab");
                    execute("CREATE TABLE dw_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    final TableToken token2 = engine.verifyTableName("dw_tab");
                    Assert.assertNotEquals(token1.getTableId(), token2.getTableId());

                    // Commit row 3 on incarnation 2 (retires incarnation 1).
                    feedMessage(state, oneRowMessage("dw_tab", 3L, 3_000_000L));
                    state.prepareMessage();
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.isOk());
                    state.clear();

                    // Returning DurableAckRegistry.TABLE_GONE (Long.MIN_VALUE) for retired incarnation 1
                    // must NOT collide with DELEGATE_TO_REGISTRY (Long.MIN_VALUE + 1) or fall back to registry!
                    watermarks.put(token1.getTableId(), DurableAckRegistry.TABLE_GONE);
                    watermarks.put(token2.getTableId(), 1L);
                    CharSequenceLongHashMap snap2 = state.collectDurableProgress(fallbackDetectorRegistry);
                    Assert.assertEquals(1, snap2.size());
                    Assert.assertTrue("wire seqTxn must advance past retired incarnation", snap2.get("dw_tab") >= 3L);
                    Assert.assertTrue("TABLE_GONE on retired incarnation must allow full coverage", state.isDurableProgressSnapshotFullyUploaded());
                    Assert.assertEquals("direct-watermark session returning TABLE_GONE must never fall back to registry", 0, fallbackRegistryCalls.get());

                    processor.onConnectionClosed(context);
                    Assert.assertEquals(1, closeCount.get());
                }
            } finally {
                Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }

            // Also verify default durableUploadedTxn(int) returns DELEGATE_TO_REGISTRY and delegates to registry.
            QwpManagedUpgradeValidator.ManagedQwpSession defaultDelegating = new QwpManagedUpgradeValidator.ManagedQwpSession() {
                @Override
                public @NotNull String canonicalBindingHeader() {
                    return SAMPLE_BINDING_B64;
                }

                @Override
                public @NotNull String canonicalFormatHeader() {
                    return QwpManagedUpgradeValidator.FORMAT_MC1;
                }

                @Override
                public void close() {
                }

                @Override
                public boolean isWriteAdmitted() {
                    return true;
                }
            };
            Assert.assertEquals(QwpManagedUpgradeValidator.ManagedQwpSession.DELEGATE_TO_REGISTRY, defaultDelegating.durableUploadedTxn(1));
            Assert.assertFalse(defaultDelegating.suppliesDurableWatermarks());
            Assert.assertNotEquals(DurableAckRegistry.TABLE_GONE, QwpManagedUpgradeValidator.ManagedQwpSession.DELEGATE_TO_REGISTRY);

            // Verify registry-delegating managed session (suppliesDurableWatermarks() == false) skips
            // durableUploadedTxn() and advances durable progress from registry.getReplicatedDurableSeqTxn().
            execute("CREATE TABLE dw_deleg_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicLong regTxn = new AtomicLong(-1L);
            final DurableAckRegistry delegatingRegistry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return -1L;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    return regTxn.get();
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return DurabilityTier.hasReplicated(tiers);
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };
            try (QwpIngressProcessorState delegState = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                delegState.of(-1, AllowAllSecurityContext.INSTANCE);
                delegState.setDurableAckEnabled(true);
                delegState.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                delegState.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public long durableUploadedTxn(@Nullable CharSequence tableDirName, int tableId) {
                        throw new AssertionError("delegating session must not be polled when suppliesDurableWatermarks() is false");
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }

                    @Override
                    public boolean suppliesDurableWatermarks() {
                        return false;
                    }
                });

                feedMessage(delegState, oneRowMessage("dw_deleg_tab", 5L, 1_000_000L));
                delegState.prepareMessage();
                delegState.processPreparedMessage();
                delegState.commit();
                Assert.assertTrue(delegState.isOk());
                delegState.clear();

                regTxn.set(1L);
                CharSequenceLongHashMap delegSnap = delegState.collectDurableProgress(delegatingRegistry);
                Assert.assertEquals(1, delegSnap.size());
                Assert.assertEquals(1L, delegSnap.get("dw_deleg_tab"));
                Assert.assertTrue(delegState.isDurableProgressSnapshotFullyUploaded());
            }
        });
    }

    @Test
    public void testManagedDirectWatermarkPreservesTableIdAcrossConcurrentRenameAndDrop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ren_a (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ren_b (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tokenA = engine.verifyTableName("ren_a");
            final int expectedTableIdA = tokenA.getTableId();
            Assert.assertTrue(expectedTableIdA >= 0);

            final List<Integer> polledTableIds = new ArrayList<>();
            final AtomicBoolean renamed = new AtomicBoolean(false);
            final SecurityContext renameHookSecCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeInsert(TableToken tableToken) {
                    // ren_a (block 0) auto-commits at cap=1 before block 1 (ren_b) runs authorizeInsert.
                    // Rename ren_a right before state.commit() invokes reportCommittedTxn() for ren_a.
                    if ("ren_b".equals(tableToken.getTableName()) && renamed.compareAndSet(false, true)) {
                        try {
                            execute("RENAME TABLE ren_a TO ren_a_moved");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
            };

            HttpFullFatServerConfiguration capOneConfig = managedHttpConfig(MANAGED_BUFFER_SIZE, 1);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    capOneConfig.getSendBufferSize(),
                    engine,
                    capOneConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, renameHookSecCtx);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                state.setManagedSession(new IntWatermarkManagedSession(tableId -> {
                    polledTableIds.add(tableId);
                    return tableId == expectedTableIdA ? 1L : -1L;
                }));

                byte[] twoBlockMsg = qwpMessage(
                        tableBlock("ren_a", 10L, 1_000_000L),
                        tableBlock("ren_b", 20L, 2_000_000L)
                );
                feedMessage(state, twoBlockMsg);
                state.prepareMessage();
                state.processPreparedMessage();
                state.commit();
                Assert.assertTrue(state.isOk());
                Assert.assertTrue("concurrent rename must have run before commit report", renamed.get());
                state.clear();

                CharSequenceLongHashMap progress = state.collectDurableProgress(DefaultDurableAckRegistry.INSTANCE);
                Assert.assertEquals("ren_a must advance durable progress using its committed tableId", 1L, progress.get("ren_a"));
                Assert.assertTrue("durableUploadedTxn must receive exact positive tableIdA", polledTableIds.contains(expectedTableIdA));
                Assert.assertFalse("durableUploadedTxn must never receive -1 for renamed table", polledTableIds.contains(-1));
            }

            // Same check for concurrent DROP TABLE between cap=1 auto-commit and reportCommittedTxn().
            execute("CREATE TABLE drp_a (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE drp_b (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int expectedDropIdA = engine.verifyTableName("drp_a").getTableId();
            final List<Integer> dropPolledIds = new ArrayList<>();
            final AtomicBoolean dropped = new AtomicBoolean(false);
            final SecurityContext dropHookSecCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeInsert(TableToken tableToken) {
                    if ("drp_b".equals(tableToken.getTableName()) && dropped.compareAndSet(false, true)) {
                        try {
                            execute("DROP TABLE drp_a");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
            };
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    capOneConfig.getSendBufferSize(),
                    engine,
                    capOneConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, dropHookSecCtx);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                state.setManagedSession(new IntWatermarkManagedSession(tableId -> {
                    dropPolledIds.add(tableId);
                    return tableId == expectedDropIdA ? DurableAckRegistry.TABLE_GONE : -1L;
                }));

                byte[] twoBlockMsg = qwpMessage(
                        tableBlock("drp_a", 10L, 1_000_000L),
                        tableBlock("drp_b", 20L, 2_000_000L)
                );
                feedMessage(state, twoBlockMsg);
                state.prepareMessage();
                state.processPreparedMessage();
                state.commit();
                Assert.assertTrue(state.isOk());
                Assert.assertTrue(dropped.get());
                state.clear();

                CharSequenceLongHashMap progress = state.collectDurableProgress(DefaultDurableAckRegistry.INSTANCE);
                Assert.assertEquals("dropped table must cover via its exact tableId", 1L, progress.get("drp_a"));
                Assert.assertTrue(dropPolledIds.contains(expectedDropIdA));
                Assert.assertFalse(dropPolledIds.contains(-1));
            }
        });
    }

    @Test
    public void testManagedInLockCommitRevocationPrepareErrorAndCloseNoLockAdmission() throws Exception {
        assertMemoryLeak(() -> {
            // 1. In-lock revocation inside TableUpdateDetails.commit(boolean): pre-lock check passes,
            //    in-lock check fails -> throws readOnlyAccess, rolls back, 0 rows committed.
            execute("CREATE TABLE inlock_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger admitChecks = new AtomicInteger();
            final AtomicInteger closeCount = new AtomicInteger();
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                // Calls to isWriteAdmitted():
                //   1: prepareMessage, 2: processPreparedMessage, 3: TableUpdateDetails.commit pre-lock -> true
                //   4: TableUpdateDetails.commit in-lock -> false!
                state.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64,
                        () -> admitChecks.incrementAndGet() <= 3,
                        closeCount,
                        null
                ));

                feedMessage(state, oneRowMessage("inlock_tab", 99L, 1_000_000L));
                state.prepareMessage();
                state.processPreparedMessage();
                state.commit();

                Assert.assertFalse("in-lock revocation must fail commit", state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                Assert.assertTrue("must reach in-lock check (>= 4 calls)", admitChecks.get() >= 4);
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM inlock_tab").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

            // 2. TableUpdateDetails.closeNoLock() with commitOnClose=true
            //    must NOT commit uncommitted rows when managedSession is revoked.
            execute("CREATE TABLE close_adm_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken closeToken = engine.verifyTableName("close_adm_tab");
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(httpConfig.getLineHttpProcessorConfiguration());
            final AtomicBoolean closeAdmitted = new AtomicBoolean(false);
            try (WeakClosableObjectPool<SymbolCache> pool = new WeakClosableObjectPool<>(
                    () -> new SymbolCache(engine.getConfiguration().getMicrosecondClock(), 10_000), 4, true
            )) {
                WalWriter w1 = engine.getWalWriter(closeToken);
                try (WalTableUpdateDetails tud1 = new WalTableUpdateDetails(
                        engine, AllowAllSecurityContext.INSTANCE, w1, defaultColumnTypes,
                        new Utf8String("close_adm_tab"), pool, 1000L, true, 1000L
                )) {
                    tud1.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, closeAdmitted, new AtomicInteger(), null));
                    TableWriter.Row r = tud1.getWriter().newRow(1_000_000L);
                    r.putLong(0, 111L);
                    r.append();
                    Assert.assertEquals(1L, tud1.getWriter().getUncommittedRowCount());
                    tud1.closeNoLock();
                }
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM close_adm_tab").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

            // 3. rejectPrepareError managed leg: prepareCommit() fails while managedSession is revoked ->
            //    must classify as NOT_ACCEPTING_WRITES + roleChangeClosePending (not INTERNAL_ERROR).
            final AtomicBoolean prepFaultActive = new AtomicBoolean(false);
            final AtomicBoolean prepAdmitted = new AtomicBoolean(true);
            final FilesFacade prepFaultFf = new TestFilesFacadeImpl() {
                @Override
                public void fdatasync(long fd) {
                    if (prepFaultActive.get() && isInPrepareCommit()) {
                        prepAdmitted.set(false);
                        throw CairoException.critical(0).put("injected prepare fdatasync failure");
                    }
                    super.fdatasync(fd);
                }

                @Override
                public void fsync(long fd) {
                    if (prepFaultActive.get() && isInPrepareCommit()) {
                        prepAdmitted.set(false);
                        throw CairoException.critical(0).put("injected prepare fsync failure");
                    }
                    super.fsync(fd);
                }

                @Override
                public void msync(long addr, long len, boolean async) {
                    if (prepFaultActive.get() && isInPrepareCommit()) {
                        prepAdmitted.set(false);
                        throw CairoException.critical(0).put("injected prepare msync failure");
                    }
                    super.msync(addr, len, async);
                }

                @Override
                public long write(long fd, long address, long len, long offset) {
                    if (prepFaultActive.get() && isInPrepareCommit()) {
                        prepAdmitted.set(false);
                        throw CairoException.critical(0).put("injected prepare write failure");
                    }
                    return super.write(fd, address, len, offset);
                }

                private boolean isInPrepareCommit() {
                    return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                            f -> WalWriter.class.getName().equals(f.getClassName()) && "prepareCommit".equals(f.getMethodName())
                    ));
                }
            };
            DefaultTestCairoConfiguration syncCfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return CommitMode.SYNC;
                }

                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return prepFaultFf;
                }
            };
            try (CairoEngine syncEngine = new CairoEngine(syncCfg)) {
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                        RECV_BUFFER_SIZE,
                        httpConfig.getSendBufferSize(),
                        syncEngine,
                        httpConfig.getLineHttpProcessorConfiguration()
                )) {
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, prepAdmitted, new AtomicInteger(), null));

                    feedMessage(state, oneRowMessage("prep_err_tab", 7L, 1_000_000L));
                    state.prepareMessage();
                    Assert.assertTrue(state.joinCommitBatch(0));
                    prepFaultActive.set(true);
                    Assert.assertFalse(state.commitBatch());
                    Assert.assertTrue("revoked managed session during prepare failure must trigger role-change close", state.isRoleChangeClosePending());
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                    state.abandonCommitBatch();
                    state.clear();
                }

                // 3b. When managedSession remains admitted during a genuine prepareCommit() storage fault,
                //     rejectPrepareError must classify it as INTERNAL_ERROR with roleChangeClosePending == false.
                final AtomicBoolean admittedDuringFault = new AtomicBoolean(true);
                final FilesFacade admittedFaultFf = new TestFilesFacadeImpl() {
                    @Override
                    public void fdatasync(long fd) {
                        if (isInPrepareCommit()) {
                            throw CairoException.critical(0).put("injected admitted prepare fdatasync failure");
                        }
                        super.fdatasync(fd);
                    }

                    @Override
                    public void fsync(long fd) {
                        if (isInPrepareCommit()) {
                            throw CairoException.critical(0).put("injected admitted prepare fsync failure");
                        }
                        super.fsync(fd);
                    }

                    @Override
                    public void msync(long addr, long len, boolean async) {
                        if (isInPrepareCommit()) {
                            throw CairoException.critical(0).put("injected admitted prepare msync failure");
                        }
                        super.msync(addr, len, async);
                    }

                    @Override
                    public long write(long fd, long address, long len, long offset) {
                        if (isInPrepareCommit()) {
                            throw CairoException.critical(0).put("injected admitted prepare write failure");
                        }
                        return super.write(fd, address, len, offset);
                    }

                    private boolean isInPrepareCommit() {
                        return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                                f -> WalWriter.class.getName().equals(f.getClassName()) && "prepareCommit".equals(f.getMethodName())
                        ));
                    }
                };
                DefaultTestCairoConfiguration admittedSyncCfg = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                    @Override
                    public int getCommitMode() {
                        return CommitMode.SYNC;
                    }

                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return admittedFaultFf;
                    }
                };
                try (CairoEngine admittedSyncEngine = new CairoEngine(admittedSyncCfg);
                     QwpIngressProcessorState state = new QwpIngressProcessorState(
                             RECV_BUFFER_SIZE,
                             httpConfig.getSendBufferSize(),
                             admittedSyncEngine,
                             httpConfig.getLineHttpProcessorConfiguration()
                     )) {
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admittedDuringFault, new AtomicInteger(), null));

                    feedMessage(state, oneRowMessage("prep_ok_session_err_tab", 8L, 1_000_000L));
                    state.prepareMessage();
                    Assert.assertTrue(state.joinCommitBatch(0));
                    Assert.assertFalse(state.commitBatch());
                    Assert.assertFalse("admitted managed session must not mask genuine prepare failure as role-change close", state.isRoleChangeClosePending());
                    Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                    state.abandonCommitBatch();
                    state.clear();
                }
            }
        });
    }

    @Test
    public void testManagedMultiTableCommitBatchRevocationRefusesRemainingTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mb_ok_1 (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE mb_ok_2 (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);

            // 1. Admitted managed multi-table commit batch commits all tables.
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), new AtomicInteger(), null));

                feedMessage(state, oneRowMessage("mb_ok_1", 10L, 1_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                feedMessage(state, oneRowMessage("mb_ok_2", 20L, 2_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(1));
                state.clearMessageState();

                Assert.assertTrue("admitted managed multi-table commit batch must succeed", state.commitBatch());
                Assert.assertEquals(1L, state.getHighestProcessedSequence());
            }
            drainWalQueue();
            assertQuery("SELECT v FROM mb_ok_1").noLeakCheck().expectSize().returns("v\n10\n");
            assertQuery("SELECT v FROM mb_ok_2").noLeakCheck().expectSize().returns("v\n20\n");

            // 2. Managed session revoked AFTER table 0 commits, BEFORE table 1 commits ->
            //    table 1 MUST NOT commit, roleChangeClosePending must be set, and watermark stops at frame 0.
            execute("CREATE TABLE mb_rev_1 (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE mb_rev_2 (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicBoolean admitted = new AtomicBoolean(true);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted, new AtomicInteger(), null));

                feedMessage(state, oneRowMessage("mb_rev_1", 100L, 1_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                feedMessage(state, oneRowMessage("mb_rev_2", 200L, 2_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(1));
                state.clearMessageState();

                // Arm revocation right when mb_rev_1 commits under the fence (after table 0's admission check).
                final AtomicInteger commitAdmitChecks = new AtomicInteger();
                state.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64,
                        () -> commitAdmitChecks.incrementAndGet() <= 2, // 1: throwIfReadOnlyUnderFence, 2: table 0 commitUnderRoleSwitchFence, 3: table 1 -> false!
                        new AtomicInteger(),
                        null
                ));

                Assert.assertFalse("revocation mid-batch must refuse remaining table", state.commitBatch());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                Assert.assertEquals(1L, state.getCommitBatchFailureSequence());
                Assert.assertEquals("frames strictly before failed table must remain acked", 0L, state.getHighestProcessedSequence());
                state.abandonCommitBatch();
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT v FROM mb_rev_1").noLeakCheck().expectSize().returns("v\n100\n");
            assertQuery("SELECT count() FROM mb_rev_2").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testManagedRevokedSessionRefusesAutoCreateTableAutoAddColumnAndPendingBatchJoin() throws Exception {
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);

            // 1. Revoked managed session must not auto-create a table on disk.
            final AtomicInteger createChecks = new AtomicInteger();
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                // 1: prepareMessage, 2: processPreparedMessage -> true; 3: QwpTudCache.getOrCreateTable -> false!
                state.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64,
                        () -> createChecks.incrementAndGet() <= 2,
                        new AtomicInteger(),
                        null
                ));

                feedMessage(state, oneRowMessage("auto_create_revoked", 1L, 1_000_000L));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.clear();
            }
            Assert.assertNull("revoked managed session must not create table", engine.getTableTokenIfExists("auto_create_revoked"));

            // 1b. Revocation inside authorizeAutoCreateOwner (after first getOrCreateTable check, before engine.createTable)
            //     must still refuse table creation.
            final AtomicBoolean createPostAuthAdmitted = new AtomicBoolean(true);
            final SecurityContext revokeOnOwnerAuth = new AllowAllSecurityContext() {
                @Override
                public void authorizeAutoCreateOwner() {
                    createPostAuthAdmitted.set(false);
                }
            };
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, revokeOnOwnerAuth);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, createPostAuthAdmitted, new AtomicInteger(), null));

                feedMessage(state, oneRowMessage("auto_create_post_auth_revoked", 1L, 1_000_000L));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.clear();
            }
            Assert.assertNull("post-auth revocation must not create table", engine.getTableTokenIfExists("auto_create_post_auth_revoked"));

            // 2. Revoked managed session must not auto-add a column (both pre-auth and post-auth checks).
            execute("CREATE TABLE auto_col_revoked (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken colToken = engine.verifyTableName("auto_col_revoked");
            final long seqBefore = engine.getTableSequencerAPI().lastTxn(colToken);
            final AtomicInteger colChecks = new AtomicInteger();
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                // 1: prepareMessage, 2: processPreparedMessage -> true; 3: QwpWalAppender.addColumn0 pre-auth -> false!
                state.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64,
                        () -> colChecks.incrementAndGet() <= 2,
                        new AtomicInteger(),
                        null
                ));

                feedMessage(state, qwpMessage(tableBlockWithExtraColumn("auto_col_revoked", 1L, 42L, 1_000_000L)));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.clear();
            }
            // 2b. Revocation inside authorizeAlterTableAddColumn (between pre-auth check and writer.addColumn).
            final AtomicBoolean colPostAuthAdmitted = new AtomicBoolean(true);
            final SecurityContext revokeOnAddColAuth = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterTableAddColumn(TableToken tableToken) {
                    colPostAuthAdmitted.set(false);
                }
            };
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, revokeOnAddColAuth);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, colPostAuthAdmitted, new AtomicInteger(), null));

                feedMessage(state, qwpMessage(tableBlockWithExtraColumn("auto_col_revoked", 2L, 43L, 2_000_000L)));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.clear();
            }
            drainWalQueue();
            Assert.assertEquals("revoked managed session must not advance sequencer with ADD COLUMN", seqBefore, engine.getTableSequencerAPI().lastTxn(colToken));
            assertQuery("SELECT \"column\" FROM table_columns('auto_col_revoked')").noLeakCheck().noRandomAccess().returns("column\nv\nts\n");

            // 2c. Admitted managed session auto-adds column and commits cleanly.
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), new AtomicInteger(), null));

                feedMessage(state, qwpMessage(tableBlockWithExtraColumn("auto_col_revoked", 3L, 44L, 3_000_000L)));
                state.prepareMessage();
                state.processPreparedMessage();
                state.commit();
                Assert.assertTrue(state.isOk());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT v, w FROM auto_col_revoked").noLeakCheck().expectSize().returns("v\tw\n3\t44\n");

            // 3. Revoked managed session joining a pending commit batch must refuse immediately
            //    even when targeting an already-existing table (depends directly on joinCommitBatch's guard).
            execute("CREATE TABLE join_pending_t1 (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicBoolean joinAdmitted = new AtomicBoolean(true);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, joinAdmitted, new AtomicInteger(), null));

                feedMessage(state, oneRowMessage("join_pending_t1", 10L, 1_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                // Prepare frame 1 for ALREADY-EXISTING join_pending_t1 BEFORE revocation,
                // then revoke right before joinCommitBatch(1) on the pending batch.
                feedMessage(state, oneRowMessage("join_pending_t1", 20L, 2_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.isOk());
                joinAdmitted.set(false);
                Assert.assertFalse("revoked managed session must not join pending commit batch for existing table", state.joinCommitBatch(1));
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                Assert.assertTrue(state.getErrorText(), state.getErrorText().contains("managed execution gate"));
                state.clearFrameErrorForBatchCommit();
                Assert.assertFalse(state.commitBatch());
                state.abandonCommitBatch();
                state.clear();

                // 4. Revoked managed session opening a NEW commit batch (!isCommitBatchPending)
                //    after prepareMessage() succeeded must also refuse immediately without checking out a writer.
                joinAdmitted.set(true);
                feedMessage(state, oneRowMessage("join_pending_t1", 30L, 3_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.isOk());
                joinAdmitted.set(false);
                Assert.assertFalse("revoked managed session must not open new commit batch", state.joinCommitBatch(2));
                Assert.assertFalse(state.isOk());
                Assert.assertTrue(state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                Assert.assertEquals("refused new commit batch must not check out WalWriter", 0, engine.getBusyWalWriterCount());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM join_pending_t1").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testManagedSessionCloseRunsAfterWalWritersReleasedOnDisconnectAndClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE drain_disc_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);

            // 1. onDisconnected() must roll back uncommitted deferred rows and release WalWriters
            //    BEFORE ManagedQwpSession.close() releases the execution-gate work token.
            final AtomicInteger busyAtDisconnectClose = new AtomicInteger(-1);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtDisconnectClose.set(engine.getBusyWalWriterCount());
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });

                feedMessage(state, deferred(oneRowMessage("drain_disc_tab", 1L, 1_000_000L)));
                state.prepareMessage();
                state.processPreparedMessage();
                Assert.assertTrue(state.isOk());
                Assert.assertEquals("WalWriter must be checked out before disconnect", 1, engine.getBusyWalWriterCount());

                state.onDisconnected();
                Assert.assertEquals("all WalWriters must be released before session.close() on disconnect", 0, busyAtDisconnectClose.get());
            }

            // 2. close() must likewise release WalWriters BEFORE ManagedQwpSession.close().
            final AtomicInteger busyAtStateClose = new AtomicInteger(-1);
            QwpIngressProcessorState state2 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            );
            state2.of(-1, AllowAllSecurityContext.INSTANCE);
            state2.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                @Override
                public @NotNull String canonicalBindingHeader() {
                    return SAMPLE_BINDING_B64;
                }

                @Override
                public @NotNull String canonicalFormatHeader() {
                    return QwpManagedUpgradeValidator.FORMAT_MC1;
                }

                @Override
                public void close() {
                    busyAtStateClose.set(engine.getBusyWalWriterCount());
                }

                @Override
                public boolean isWriteAdmitted() {
                    return true;
                }
            });
            feedMessage(state2, deferred(oneRowMessage("drain_disc_tab", 2L, 2_000_000L)));
            state2.prepareMessage();
            state2.processPreparedMessage();
            Assert.assertEquals(1, engine.getBusyWalWriterCount());
            state2.close();
            Assert.assertEquals("all WalWriters must be released before session.close() on close()", 0, busyAtStateClose.get());

            // 3. beginCloseEchoWait() and beginCloseDrain() must immediately release WalWriters and
            //    close the managed session so a silent/partitioned peer cannot pin the drain barrier.
            final AtomicInteger busyAtEchoWaitClose = new AtomicInteger(-1);
            final AtomicInteger echoCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state3 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state3.of(-1, AllowAllSecurityContext.INSTANCE);
                state3.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtEchoWaitClose.set(engine.getBusyWalWriterCount());
                        echoCloseCount.incrementAndGet();
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });
                feedMessage(state3, deferred(oneRowMessage("drain_disc_tab", 3L, 3_000_000L)));
                state3.prepareMessage();
                state3.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state3.beginCloseEchoWait();
                Assert.assertEquals("beginCloseEchoWait must release WalWriters before session.close()", 0, busyAtEchoWaitClose.get());
                Assert.assertEquals("beginCloseEchoWait must close managed session immediately", 1, echoCloseCount.get());
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                Assert.assertTrue(state3.isAwaitingCloseEcho());
                state3.onDisconnected();
                Assert.assertEquals("onDisconnected after beginCloseEchoWait must not double-close session", 1, echoCloseCount.get());
            }

            final AtomicInteger busyAtDrainClose = new AtomicInteger(-1);
            final AtomicInteger drainCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state4 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state4.of(-1, AllowAllSecurityContext.INSTANCE);
                state4.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtDrainClose.set(engine.getBusyWalWriterCount());
                        drainCloseCount.incrementAndGet();
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });
                feedMessage(state4, deferred(oneRowMessage("drain_disc_tab", 4L, 4_000_000L)));
                state4.prepareMessage();
                state4.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state4.beginCloseDrain();
                Assert.assertEquals("beginCloseDrain must release WalWriters before session.close()", 0, busyAtDrainClose.get());
                Assert.assertEquals("beginCloseDrain must close managed session immediately", 1, drainCloseCount.get());
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                Assert.assertTrue(state4.isCloseDraining());
                state4.onDisconnected();
                Assert.assertEquals("onDisconnected after beginCloseDrain must not double-close session", 1, drainCloseCount.get());
            }

            // 5. deferRoleChangeClose() must release WalWriters immediately and close delegating
            //    sessions immediately, while keeping direct-watermark sessions open until CLOSE is sent.
            final AtomicInteger busyAtDeferClose = new AtomicInteger(-1);
            final AtomicInteger deferCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state5 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state5.of(-1, AllowAllSecurityContext.INSTANCE);
                state5.setDurableAckEnabled(true);
                state5.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtDeferClose.set(engine.getBusyWalWriterCount());
                        deferCloseCount.incrementAndGet();
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });
                feedMessage(state5, deferred(oneRowMessage("drain_disc_tab", 5L, 5_000_000L)));
                state5.prepareMessage();
                state5.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state5.deferRoleChangeClose("demote");
                Assert.assertEquals("deferRoleChangeClose must release WalWriters before session.close()", 0, busyAtDeferClose.get());
                Assert.assertEquals("deferRoleChangeClose must close delegating managed session immediately", 1, deferCloseCount.get());
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                Assert.assertTrue(state5.isRoleChangeCloseDeferred());
                state5.onDisconnected();
                Assert.assertEquals(1, deferCloseCount.get());
            }

            // 6. Direct-watermark session under deferRoleChangeClose() + onFatalCloseBlocked() releases
            //    WalWriters immediately, keeps session alive for pre-CLOSE readFrontier(), and closes on
            //    onFatalCloseSendBlocked().
            final AtomicInteger directDeferCloseCount = new AtomicInteger();
            final AtomicLong directWatermark = new AtomicLong(0L);
            try (QwpIngressProcessorState state6 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state6.of(-1, AllowAllSecurityContext.INSTANCE);
                state6.setDurableAckEnabled(true);
                state6.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64, new AtomicBoolean(true), directDeferCloseCount, directWatermark
                ));
                feedMessage(state6, oneRowMessage("drain_disc_tab", 6L, 6_000_000L));
                state6.prepareMessage();
                state6.processPreparedMessage();
                state6.commit();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state6.deferRoleChangeClose("demote");
                Assert.assertEquals("deferRoleChangeClose must release WalWriters even for direct-watermark session",
                        0, engine.getBusyWalWriterCount());
                Assert.assertEquals("direct-watermark session stays open during upload grace for readFrontier()",
                        0, directDeferCloseCount.get());

                // Pre-CLOSE blocked ACK + fatal close still keeps direct-watermark session alive for final flush
                state6.onDurableAckBlocked();
                state6.onFatalCloseBlocked(1012, "demote");
                Assert.assertEquals(0, directDeferCloseCount.get());

                // Once CLOSE frame send itself blocks, neither writes nor readFrontier() can run again -> close now.
                state6.onFatalCloseSendBlocked();
                Assert.assertEquals("onFatalCloseSendBlocked must close direct-watermark session immediately",
                        1, directDeferCloseCount.get());
                state6.onDisconnected();
                Assert.assertEquals(1, directDeferCloseCount.get());
            }

            // 7. onClientCloseBlockedBehindAck() and onCloseResponseSendBlocked() release WalWriters & session.
            //    7a. Direct-watermark session WITH pending durable work stays open until onCloseResponseSendBlocked().
            final AtomicInteger clientCloseBlockCount = new AtomicInteger();
            try (QwpIngressProcessorState state7 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state7.of(-1, AllowAllSecurityContext.INSTANCE);
                state7.setDurableAckEnabled(true);
                state7.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                state7.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64, new AtomicBoolean(true), clientCloseBlockCount, new AtomicLong(0L)
                ));
                feedMessage(state7, oneRowMessage("drain_disc_tab", 7L, 7_000_000L));
                state7.prepareMessage();
                state7.processPreparedMessage();
                state7.commit();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state7.onDurableAckBlocked();
                state7.onClientCloseBlockedBehindAck(1000);
                Assert.assertEquals("onClientCloseBlockedBehindAck must release WalWriters immediately",
                        0, engine.getBusyWalWriterCount());
                Assert.assertEquals("direct-watermark session with pending durable work stays open for pre-close ACK flush",
                        0, clientCloseBlockCount.get());

                state7.onCloseResponseSendBlocked();
                Assert.assertEquals("onCloseResponseSendBlocked must close managed session immediately",
                        1, clientCloseBlockCount.get());
                state7.onDisconnected();
                Assert.assertEquals(1, clientCloseBlockCount.get());
            }

            //    7b. Direct-watermark session WITHOUT pending durable work closes immediately on onClientCloseBlockedBehindAck().
            final AtomicInteger directNoPendingCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state7b = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state7b.of(-1, AllowAllSecurityContext.INSTANCE);
                state7b.setDurableAckEnabled(true);
                state7b.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64, new AtomicBoolean(true), directNoPendingCloseCount, new AtomicLong(0L)
                ));
                feedMessage(state7b, deferred(oneRowMessage("drain_disc_tab", 77L, 7_700_000L)));
                state7b.prepareMessage();
                state7b.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state7b.onDurableAckBlocked();
                state7b.onClientCloseBlockedBehindAck(1000);
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                Assert.assertEquals("direct-watermark session with no pending durable work must close immediately",
                        1, directNoPendingCloseCount.get());
                state7b.onDisconnected();
                Assert.assertEquals(1, directNoPendingCloseCount.get());
            }

            // 8. Standalone onFatalCloseBlocked() (without prior deferRoleChangeClose) must release
            //    checked-out WalWriters immediately and close delegating managed sessions immediately.
            final AtomicInteger busyAtFatalBlocked = new AtomicInteger(-1);
            final AtomicInteger fatalBlockedCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state8 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state8.of(-1, AllowAllSecurityContext.INSTANCE);
                state8.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtFatalBlocked.set(engine.getBusyWalWriterCount());
                        fatalBlockedCloseCount.incrementAndGet();
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });
                feedMessage(state8, deferred(oneRowMessage("drain_disc_tab", 8L, 8_000_000L)));
                state8.prepareMessage();
                state8.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state8.onDurableAckBlocked();
                state8.onFatalCloseBlocked(1012, "demote");
                Assert.assertEquals("onFatalCloseBlocked must release WalWriters before session.close()", 0, busyAtFatalBlocked.get());
                Assert.assertEquals("onFatalCloseBlocked must close delegating session immediately", 1, fatalBlockedCloseCount.get());
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                state8.onDisconnected();
                Assert.assertEquals(1, fatalBlockedCloseCount.get());
            }

            // 9. markSequenceUnresolved() and onErrorBlocked() must release WalWriters immediately and
            //    close delegating sessions immediately; isManagedWriteRevoked() reflects gate revocation
            //    for direct-watermark sessions.
            final AtomicInteger busyAtUnresolved = new AtomicInteger(-1);
            final AtomicInteger unresolvedCloseCount = new AtomicInteger();
            try (QwpIngressProcessorState state9 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state9.of(-1, AllowAllSecurityContext.INSTANCE);
                state9.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                    @Override
                    public @NotNull String canonicalBindingHeader() {
                        return SAMPLE_BINDING_B64;
                    }

                    @Override
                    public @NotNull String canonicalFormatHeader() {
                        return QwpManagedUpgradeValidator.FORMAT_MC1;
                    }

                    @Override
                    public void close() {
                        busyAtUnresolved.set(engine.getBusyWalWriterCount());
                        unresolvedCloseCount.incrementAndGet();
                    }

                    @Override
                    public boolean isWriteAdmitted() {
                        return true;
                    }
                });
                feedMessage(state9, deferred(oneRowMessage("drain_disc_tab", 9L, 9_000_000L)));
                state9.prepareMessage();
                state9.processPreparedMessage();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state9.markSequenceUnresolved(1L);
                state9.releaseManagedResourcesForBrokenPipeline();
                Assert.assertEquals("releaseManagedResourcesForBrokenPipeline must release WalWriters before session.close()", 0, busyAtUnresolved.get());
                Assert.assertEquals("releaseManagedResourcesForBrokenPipeline must close delegating session immediately", 1, unresolvedCloseCount.get());
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                state9.onDisconnected();
                Assert.assertEquals(1, unresolvedCloseCount.get());
            }

            final AtomicBoolean directUnresolvedAdmitted = new AtomicBoolean(true);
            final AtomicInteger directUnresolvedCloseCount = new AtomicInteger();
            final AtomicLong directUnresolvedWatermark = new AtomicLong(0L);
            try (QwpIngressProcessorState state10 = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state10.of(-1, AllowAllSecurityContext.INSTANCE);
                state10.setDurableAckEnabled(true);
                state10.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                state10.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64, directUnresolvedAdmitted, directUnresolvedCloseCount, directUnresolvedWatermark
                ));
                feedMessage(state10, oneRowMessage("drain_disc_tab", 10L, 10_000_000L));
                state10.prepareMessage();
                state10.processPreparedMessage();
                state10.commit();
                Assert.assertEquals(1, engine.getBusyWalWriterCount());

                state10.markSequenceUnresolved(1L);
                state10.onErrorBlocked((byte) 1, 1L, "parse error");
                Assert.assertEquals("onErrorBlocked must release WalWriters immediately", 0, engine.getBusyWalWriterCount());
                Assert.assertEquals("direct-watermark session with pending durable work stays open for durable progress",
                        0, directUnresolvedCloseCount.get());
                Assert.assertFalse(state10.isManagedWriteRevoked());
                directUnresolvedAdmitted.set(false);
                Assert.assertTrue(state10.isManagedWriteRevoked());

                // Once durable upload covers all pending work and onDurableAckSent() drains pendingDurableSeqTxns,
                // the broken-pipeline direct-watermark session must close immediately without waiting for disconnect.
                directUnresolvedWatermark.set(1_000L);
                Assert.assertEquals(1, state10.collectDurableProgress(DefaultDurableAckRegistry.INSTANCE).size());
                state10.onDurableAckSent();
                Assert.assertEquals("onDurableAckSent must close direct-watermark session once broken pipeline has no pending durable work",
                        1, directUnresolvedCloseCount.get());
                state10.onDisconnected();
                Assert.assertEquals(1, directUnresolvedCloseCount.get());
            }

            drainWalQueue();
            assertQuery("SELECT v FROM drain_disc_tab").noLeakCheck().expectSize().returns("v\n6\n7\n10\n");
        });
    }

    @Test
    public void testManagedSessionDurableUploadedTxnOverrideAllowsHandshake() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicLong watermark = new AtomicLong(7L);
            AtomicInteger closeCount = new AtomicInteger();
            try {
                engine.setDurableAckRegistry(DefaultDurableAckRegistry.INSTANCE);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, watermark));

                HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                LocalValue<QwpIngressProcessorState> lv = getLV();

                long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                try (
                        MockManagedRequestHeader header = validManagedHeader();
                        TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(context);
                    processor.onRequestComplete(context);
                    Assert.assertTrue(context.isSwitchProtocolCalled());
                    String resp = readResponse(bufAddr, context.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Managed-Format: mc/1\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Managed-Binding: " + SAMPLE_BINDING_B64 + "\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Durable-Ack: enabled\r\n"));

                    QwpIngressProcessorState state = lv.get(context);
                    Assert.assertNotNull(state);
                    Assert.assertEquals(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE, state.getDurableAckTiers());

                    processor.onConnectionClosed(context);
                    Assert.assertEquals(1, closeCount.get());
                } finally {
                    Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedSessionRevokedBeforeMaxUncommittedRowsCommitRefusesWrite() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_cap (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger admitCalls = new AtomicInteger();
            final AtomicInteger closeCount = new AtomicInteger();
            HttpFullFatServerConfiguration capOneConfig = managedHttpConfig(MANAGED_BUFFER_SIZE, 1);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    capOneConfig.getSendBufferSize(),
                    engine,
                    capOneConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                // Calls 1 (prepareMessage) and 2 (processPreparedMessage) pass; call 3 inside
                // TableUpdateDetails.commit(true) (triggered by QwpWalAppender at cap=1) revokes.
                state.setManagedSession(new StubManagedSession(
                        SAMPLE_BINDING_B64,
                        () -> admitCalls.incrementAndGet() <= 2,
                        closeCount,
                        null
                ));

                feedMessage(state, oneRowMessage("tab_cap", 99L, 1_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.isOk());
                state.processPreparedMessage();
                Assert.assertFalse("revocation before cap=1 threshold commit must fail", state.isOk());
                Assert.assertTrue("revocation before cap=1 threshold commit must flag role-change close", state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.clear();
            }
            Assert.assertEquals(1, closeCount.get());
            drainWalQueue();
            assertQuery("SELECT v FROM tab_cap").noLeakCheck().expectSize().returns("v\n");
        });
    }

    @Test
    public void testManagedSessionRevokedBetweenCommitBatchAppendAndCommitRefusesBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_batch (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicBoolean admitted = new AtomicBoolean(true);
            final AtomicInteger closeCount = new AtomicInteger();
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(
                    RECV_BUFFER_SIZE,
                    httpConfig.getSendBufferSize(),
                    engine,
                    httpConfig.getLineHttpProcessorConfiguration()
            )) {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted::get, closeCount, null));

                feedMessage(state, oneRowMessage("tab_batch", 55L, 1_000_000L));
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                // Revoke before commitBatch(): throwIfReadOnlyUnderFence() must refuse the batch.
                admitted.set(false);
                Assert.assertFalse("commitBatch must fail when managed gate is revoked", state.commitBatch());
                Assert.assertTrue("revoked commitBatch must flag role-change close", state.isRoleChangeClosePending());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                state.abandonCommitBatch();
                state.clear();
            }
            Assert.assertEquals(1, closeCount.get());
            drainWalQueue();
            assertQuery("SELECT v FROM tab_batch").noLeakCheck().expectSize().returns("v\n");
        });
    }

    @Test
    public void testManagedUpgradeAcceptedEchoesHeadersEnforcesLiveAdmissionAndClosesSession() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mtab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicBoolean admitted = new AtomicBoolean(true);
            AtomicInteger closeCount = new AtomicInteger();
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, admitted::get, closeCount, null));

                HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                LocalValue<QwpIngressProcessorState> lv = getLV();

                long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                try (
                        MockManagedRequestHeader header = validManagedHeader();
                        TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(context);
                    processor.onRequestComplete(context);

                    Assert.assertTrue(context.isSwitchProtocolCalled());
                    String resp = readResponse(bufAddr, context.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Managed-Format: mc/1\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Managed-Binding: " + SAMPLE_BINDING_B64 + "\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QWP-Durable-Ack: enabled\r\n"));

                    QwpIngressProcessorState state = lv.get(context);
                    Assert.assertNotNull(state);

                    // 1. Admitted managed session commits a real QWP frame.
                    feedMessage(state, oneRowMessage("mtab", 10L, 1_000_000L));
                    state.prepareMessage();
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue("admitted managed session must allow writes", state.isOk());
                    Assert.assertFalse(state.isRoleChangeClosePending());
                    state.clear();

                    // 2. Revoke execution gate token between append and commit: TableUpdateDetails.commit()
                    //    must refuse under the role-switch fence and roll back uncommitted rows.
                    feedMessage(state, oneRowMessage("mtab", 20L, 2_000_000L));
                    state.prepareMessage();
                    state.processPreparedMessage();
                    Assert.assertTrue(state.isOk());
                    admitted.set(false);
                    state.commit();
                    Assert.assertFalse("revoked managed session must refuse uncommitted rows at commit", state.isOk());
                    Assert.assertTrue("revoked managed session must trigger role-change close", state.isRoleChangeClosePending());
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                    state.clear();

                    // 3. Subsequent frame while revoked is rejected immediately at prepareMessage().
                    feedMessage(state, oneRowMessage("mtab", 30L, 3_000_000L));
                    state.prepareMessage();
                    Assert.assertFalse("revoked managed session must reject subsequent frames", state.isOk());
                    Assert.assertTrue(state.isRoleChangeClosePending());
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                    state.clear();

                    processor.onConnectionClosed(context);
                    Assert.assertEquals("managed session must be closed on disconnect", 1, closeCount.get());
                } finally {
                    Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
            drainWalQueue();
            assertQuery("SELECT v FROM mtab").noLeakCheck().expectSize().returns("v\n10\n");
        });
    }

    @Test
    public void testManagedUpgradeGuardsLocalRegistryRealParserDuplicatesMaxBindingAndRejectCookie() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            try {
                // 1. LocalDurableAckRegistry (enabled for LOCAL only, not REPLICATED) -> 503 authority_unavailable + close.
                AtomicInteger localCloseCount = new AtomicInteger();
                engine.setDurableAckRegistry(new LocalDurableAckRegistry(engine));
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), localCloseCount, null));
                String localResp = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(localResp, localResp.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                Assert.assertTrue(localResp, localResp.contains("\r\nX-QuestDB-Error-Code: authority_unavailable\r\n"));
                Assert.assertEquals(1, localCloseCount.get());

                // 2. Duplicate X-QWP-Managed-Format and X-QWP-Request-Durable-Ack parsed via real HttpHeaderParser.
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                AtomicInteger validatorCalls = new AtomicInteger();
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    validatorCalls.incrementAndGet();
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), new AtomicInteger(), null);
                });
                String dupFormatReq = "GET /write/v4 HTTP/1.1\r\n"
                        + "Host: localhost:9000\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        + "Sec-WebSocket-Version: 13\r\n"
                        + "X-QWP-Managed-Format: mc/1\r\n"
                        + "X-QWP-Managed-Format: mc/1\r\n"
                        + "X-QWP-Managed-Binding: " + SAMPLE_BINDING_B64 + "\r\n"
                        + "X-QWP-Request-Durable-Ack: true\r\n\r\n";
                String dupFormatResp = runRejectedManagedHandshakeRaw(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, dupFormatReq);
                Assert.assertTrue(dupFormatResp, dupFormatResp.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(dupFormatResp, dupFormatResp.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));

                String dupDurableReq = "GET /write/v4 HTTP/1.1\r\n"
                        + "Host: localhost:9000\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                        + "Sec-WebSocket-Version: 13\r\n"
                        + "X-QWP-Managed-Format: mc/1\r\n"
                        + "X-QWP-Managed-Binding: " + SAMPLE_BINDING_B64 + "\r\n"
                        + "X-QWP-Request-Durable-Ack: false\r\n"
                        + "X-QWP-Request-Durable-Ack: true\r\n\r\n";
                String dupDurableResp = runRejectedManagedHandshakeRaw(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, dupDurableReq);
                Assert.assertTrue(dupDurableResp, dupDurableResp.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(dupDurableResp, dupDurableResp.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));
                Assert.assertEquals(0, validatorCalls.get());

                // 3. Max 5462-byte canonical binding: responseSize == writeResponse, 101 succeeds,
                //    and requiredSize - 1 send buffer fails and closes session.
                String maxBinding = "A".repeat(QwpManagedUpgradeValidator.MAX_BINDING_HEADER_BYTES);
                byte[] maxBindingBytes = maxBinding.getBytes(StandardCharsets.US_ASCII);
                byte[] formatBytes = QwpManagedUpgradeValidator.FORMAT_MC1.getBytes(StandardCharsets.US_ASCII);
                byte[] acceptKey = QwpIngressHttpProcessor.computeAcceptKey(new Utf8String("dGhlIHNhbXBsZSBub25jZQ=="));
                int expectedSize = QwpIngressHttpProcessor.responseSize(
                        acceptKey, 1, null, new Utf8String("enabled"),
                        QwpEgressMsgKind.roleNameBytes(QwpEgressMsgKind.ROLE_PRIMARY),
                        null, null, false, false, null, formatBytes, maxBindingBytes
                );
                long exactBuf = Unsafe.malloc(expectedSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    int written = QwpIngressHttpProcessor.writeResponse(
                            exactBuf, acceptKey, 1, null, new Utf8String("enabled"),
                            QwpEgressMsgKind.roleNameBytes(QwpEgressMsgKind.ROLE_PRIMARY),
                            null, null, false, false, null, formatBytes, maxBindingBytes
                    );
                    Assert.assertEquals(expectedSize, written);
                } finally {
                    Unsafe.free(exactBuf, expectedSize, MemoryTag.NATIVE_DEFAULT);
                }

                // Trigger 101 send-buffer overflow with 5462-byte binding + large session cookie so required > 16384.
                AtomicInteger overflow101Close = new AtomicInteger();
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(maxBinding, new AtomicBoolean(true), overflow101Close, null));
                HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                long buf16k = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(
                                httpConfig,
                                h,
                                new MockRawSocket(buf16k, MANAGED_BUFFER_SIZE),
                                AllowAllSecurityContext.INSTANCE,
                                sessionCookieHandler("c".repeat(12_000))
                        )
                ) {
                    ctx.getSessionIdSink().put("big-sid");
                    try {
                        processor.onHeadersReady(ctx);
                        Assert.fail("expected send buffer overflow");
                    } catch (HttpException expected) {
                        Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("does not fit send buffer"));
                    }
                    Assert.assertEquals("session must be closed on 101 send buffer overflow", 1, overflow101Close.get());
                } finally {
                    Unsafe.free(buf16k, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }

                // 4. stageManagedReject with Set-Cookie + multi-byte UTF-8 reason, and reject buffer overflow closing session.
                AtomicInteger rejectCookieClose = new AtomicInteger();
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    throw new QwpManagedUpgradeValidator.HandshakeRefusedException(
                            409,
                            "stale_incarnation",
                            "generation mismatch — café"
                    );
                });
                long cookieBuf = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(
                                httpConfig,
                                h,
                                new MockRawSocket(cookieBuf, MANAGED_BUFFER_SIZE),
                                AllowAllSecurityContext.INSTANCE,
                                sessionCookieHandler("rot-sid-99; HttpOnly; SameSite=Lax")
                        )
                ) {
                    ctx.getSessionIdSink().put("rot-sid-99");
                    processor.onHeadersReady(ctx);
                    try {
                        processor.onRequestComplete(ctx);
                        Assert.fail();
                    } catch (HttpException expected) {
                        // expected
                    }
                    String resp = readResponse(cookieBuf, ctx.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nSet-Cookie: qdb_session=rot-sid-99; HttpOnly; SameSite=Lax\r\n"));
                    int expectedBodyBytes = "generation mismatch — café".getBytes(StandardCharsets.UTF_8).length;
                    Assert.assertTrue(resp, resp.contains("\r\nContent-Length: " + expectedBodyBytes + "\r\n"));
                    Assert.assertTrue(resp, resp.endsWith("generation mismatch — café"));
                } finally {
                    Unsafe.free(cookieBuf, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }

                // Reject overflow closes an already-acquired session.
                engine.setDurableAckRegistry(DefaultDurableAckRegistry.INSTANCE);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), rejectCookieClose, null));
                long smallRejectBuf = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(
                                httpConfig,
                                h,
                                new MockRawSocket(smallRejectBuf, MANAGED_BUFFER_SIZE),
                                AllowAllSecurityContext.INSTANCE,
                                sessionCookieHandler("s".repeat(16_300))
                        )
                ) {
                    ctx.getSessionIdSink().put("huge-sid");
                    try {
                        processor.onHeadersReady(ctx);
                        Assert.fail("expected reject buffer overflow");
                    } catch (HttpException expected) {
                        Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("does not fit send buffer"));
                    }
                    Assert.assertEquals("acquired session must close on stageManagedReject overflow", 1, rejectCookieClose.get());
                } finally {
                    Unsafe.free(smallRejectBuf, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeReReadsRequestHeaderBufferSizeAcrossDynamicReload() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicInteger dynamicHeaderBufSize = new AtomicInteger(8192);
            AtomicInteger validatorCalls = new AtomicInteger();
            AtomicInteger closeCount = new AtomicInteger();
            HttpFullFatServerConfiguration dynamicConfig = new DefaultHttpServerConfiguration(configuration) {
                private final HttpContextConfiguration ctxCfg = new DefaultHttpContextConfiguration() {
                    @Override
                    public int getRequestHeaderBufferSize() {
                        return dynamicHeaderBufSize.get();
                    }
                };

                @Override
                public HttpContextConfiguration getHttpContextConfiguration() {
                    return ctxCfg;
                }
            };
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, dynamicConfig);
            long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    validatorCalls.incrementAndGet();
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, null);
                });

                // 1. Starts undersized (8192) -> refused 503 unsupported_configuration.
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(dynamicConfig, h, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(ctx);
                    try {
                        processor.onRequestComplete(ctx);
                        Assert.fail();
                    } catch (HttpException expected) {
                        // expected
                    }
                    String resp = readResponse(bufAddr, ctx.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: unsupported_configuration\r\n"));
                    Assert.assertEquals(0, validatorCalls.get());
                }

                // 2. Dynamic reload raises requestHeaderBufferSize to 32_768 on the SAME processor -> 101!
                dynamicHeaderBufSize.set(32_768);
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(dynamicConfig, h, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(ctx);
                    processor.onRequestComplete(ctx);
                    String resp = readResponse(bufAddr, ctx.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertEquals(1, validatorCalls.get());
                    processor.onConnectionClosed(ctx);
                    Assert.assertEquals(1, closeCount.get());
                }

                // 3. Dynamic reload lowers requestHeaderBufferSize back to 8192 -> refused 503 again!
                dynamicHeaderBufSize.set(8192);
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(dynamicConfig, h, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(ctx);
                    try {
                        processor.onRequestComplete(ctx);
                        Assert.fail();
                    } catch (HttpException expected) {
                        // expected
                    }
                    String resp = readResponse(bufAddr, ctx.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: unsupported_configuration\r\n"));
                    Assert.assertEquals("must not call validator after reload below 16 KiB", 1, validatorCalls.get());
                }
            } finally {
                Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRechecksRoleAfterValidateAndFormatsOwnedByRejects() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicReference<Byte> liveRole = new AtomicReference<>(QwpEgressMsgKind.ROLE_REPLICA);
            node1.getConfigurationOverrides().setQwpServerInfoProvider(new QwpServerInfoProvider() {
                @Override
                public int getCapabilities() {
                    return 0;
                }

                @Override
                public CharSequence getClusterId() {
                    return "";
                }

                @Override
                public long getEpoch() {
                    return 0L;
                }

                @Override
                public CharSequence getNodeId() {
                    return "";
                }

                @Override
                public byte role() {
                    return liveRole.get();
                }
            });

            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());

                // 1. Promote during validateUpgrade(): starts REPLICA, becomes PRIMARY inside validateUpgrade -> 101 with PRIMARY!
                AtomicInteger promoteClose = new AtomicInteger();
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    liveRole.set(QwpEgressMsgKind.ROLE_PRIMARY);
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), promoteClose, null);
                });
                try (
                        MockManagedRequestHeader h = validManagedHeader();
                        TestableContext ctx = new TestableContext(httpConfig, h, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                ) {
                    processor.onHeadersReady(ctx);
                    processor.onRequestComplete(ctx);
                    String resp = readResponse(bufAddr, ctx.getMockRawSocket().sentSize);
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Role: PRIMARY\r\n"));
                    processor.onConnectionClosed(ctx);
                    Assert.assertEquals(1, promoteClose.get());
                }

                // 2. Demote during validateUpgrade(): starts PRIMARY, becomes REPLICA inside validateUpgrade -> 409 superseded + close!
                AtomicInteger demoteClose = new AtomicInteger();
                liveRole.set(QwpEgressMsgKind.ROLE_PRIMARY);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    liveRole.set(QwpEgressMsgKind.ROLE_REPLICA);
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), demoteClose, null);
                });
                String demoteResp = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(demoteResp, demoteResp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(demoteResp, demoteResp.contains("\r\nX-QuestDB-Error-Code: superseded\r\n"));
                Assert.assertEquals(1, demoteClose.get());

                // 3. ROLE_PRIMARY_CATCHUP -> 409 superseded + close.
                AtomicInteger catchupClose = new AtomicInteger();
                liveRole.set(QwpEgressMsgKind.ROLE_PRIMARY_CATCHUP);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), catchupClose, null));
                String catchupResp = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(catchupResp, catchupResp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(catchupResp, catchupResp.contains("\r\nX-QuestDB-Error-Code: superseded\r\n"));
                Assert.assertEquals(1, catchupClose.get());

                // 3b. ROLE_PRIMARY with managedSession.isWriteAdmitted() == false -> 409 superseded + close.
                AtomicInteger revokedPrimaryClose = new AtomicInteger();
                liveRole.set(QwpEgressMsgKind.ROLE_PRIMARY);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(false), revokedPrimaryClose, null));
                String revokedPrimaryResp = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(revokedPrimaryResp, revokedPrimaryResp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(revokedPrimaryResp, revokedPrimaryResp.contains("\r\nX-QuestDB-Error-Code: superseded\r\n"));
                Assert.assertEquals(1, revokedPrimaryClose.get());

                // 4. negotiateOwnedBy rejections in managed mode emit structured managed rejects + close session.
                liveRole.set(QwpEgressMsgKind.ROLE_PRIMARY);
                AtomicInteger ownedByClose = new AtomicInteger();
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), ownedByClose, null));

                // 4a. Malformed X-QWP-Owned-By -> 400 invalid_message
                MockManagedRequestHeader badOwnedBy = validManagedHeader();
                badOwnedBy.setHeader("X-QWP-Owned-By", "%ZZ");
                String badOwnedResp = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, badOwnedBy);
                Assert.assertTrue(badOwnedResp, badOwnedResp.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(badOwnedResp, badOwnedResp.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));
                Assert.assertTrue(badOwnedResp, badOwnedResp.contains("\r\nCache-Control: no-store\r\n"));

                // 4b. Read-only refusal from setAutoCreateOwner -> 409 superseded (NOT unmanaged 421)
                String roOwnedResp = runRejectedManagedHandshake(
                        httpConfig,
                        MANAGED_BUFFER_SIZE,
                        withOwnedBy(validManagedHeader(), "team_a"),
                        new AllowAllSecurityContext() {
                            @Override
                            public void setAutoCreateOwner(CharSequence owner) {
                                throw CairoException.readOnlyAccess();
                            }
                        }
                );
                Assert.assertTrue(roOwnedResp, roOwnedResp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(roOwnedResp, roOwnedResp.contains("\r\nX-QuestDB-Error-Code: superseded\r\n"));
                Assert.assertTrue(roOwnedResp, roOwnedResp.contains("\r\nCache-Control: no-store\r\n"));

                // 4c. Authorization refusal from setAutoCreateOwner -> 403 not_authorized
                String authOwnedResp = runRejectedManagedHandshake(
                        httpConfig,
                        MANAGED_BUFFER_SIZE,
                        withOwnedBy(validManagedHeader(), "team_a"),
                        new AllowAllSecurityContext() {
                            @Override
                            public void setAutoCreateOwner(CharSequence owner) {
                                throw CairoException.authorization().put("not allowed");
                            }
                        }
                );
                Assert.assertTrue(authOwnedResp, authOwnedResp.startsWith("HTTP/1.1 403 Forbidden\r\n"));
                Assert.assertTrue(authOwnedResp, authOwnedResp.contains("\r\nX-QuestDB-Error-Code: not_authorized\r\n"));
                Assert.assertTrue(authOwnedResp, authOwnedResp.contains("\r\nCache-Control: no-store\r\n"));
                Assert.assertEquals("all 3 managed owned_by rejections must close acquired session", 3, ownedByClose.get());
            } finally {
                Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRefusesDisabledDurableAckRegistryAndClosesSession() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicInteger closeCount = new AtomicInteger();
            try {
                engine.setDurableAckRegistry(DefaultDurableAckRegistry.INSTANCE);
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, null));

                String resp = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: authority_unavailable\r\n"));
                Assert.assertEquals("acquired managed session must be closed on 503 refusal", 1, closeCount.get());
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRefusesDuplicateAndNonTrueDurableHeadersBefore101() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicInteger validatorCalls = new AtomicInteger();
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    validatorCalls.incrementAndGet();
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), new AtomicInteger(), null);
                });

                // 1. Duplicate X-QWP-Managed-Binding
                MockManagedRequestHeader dupHeader = validManagedHeader();
                dupHeader.markDuplicate("X-QWP-Managed-Binding");
                String resp1 = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, dupHeader);
                Assert.assertTrue(resp1, resp1.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(resp1, resp1.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));

                // 2. Missing X-QWP-Request-Durable-Ack
                MockManagedRequestHeader missingDurable = new MockManagedRequestHeader();
                missingDurable.setHeader("Upgrade", "websocket");
                missingDurable.setHeader("Connection", "Upgrade");
                missingDurable.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                missingDurable.setHeader("Sec-WebSocket-Version", "13");
                missingDurable.setHeader("X-QWP-Managed-Format", "mc/1");
                missingDurable.setHeader("X-QWP-Managed-Binding", SAMPLE_BINDING_B64);
                String resp2 = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, missingDurable);
                Assert.assertTrue(resp2, resp2.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(resp2, resp2.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));

                // 3. Local-only durable ack forbidden in managed mode
                MockManagedRequestHeader localDurable = validManagedHeader();
                localDurable.setHeader("X-QWP-Request-Durable-Ack", "local");
                String resp3 = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, localDurable);
                Assert.assertTrue(resp3, resp3.startsWith("HTTP/1.1 400 Bad Request\r\n"));
                Assert.assertTrue(resp3, resp3.contains("\r\nX-QuestDB-Error-Code: invalid_message\r\n"));

                Assert.assertEquals("pre-validator header rejections must not invoke validator", 0, validatorCalls.get());
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRefusesNonPrimaryRoleAndClosesSession() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicInteger closeCount = new AtomicInteger();
            try {
                node1.getConfigurationOverrides().setQwpServerInfoProvider(new FakeRoleProvider(QwpEgressMsgKind.ROLE_REPLICA));
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) ->
                        new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, null));

                String resp = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: superseded\r\n"));
                Assert.assertEquals("session acquired before role reject must be closed", 1, closeCount.get());
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRefusesUnderSizedHeaderCapacityBefore101() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            AtomicInteger validatorCalls = new AtomicInteger();
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    validatorCalls.incrementAndGet();
                    return new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), new AtomicInteger(), null);
                });

                // 1. requestHeaderBufferSize = 8192 (< 16384)
                String resp1 = runRejectedManagedHandshake(managedHttpConfig(8192), MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(resp1, resp1.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                Assert.assertTrue(resp1, resp1.contains("\r\nX-QuestDB-Error-Code: unsupported_configuration\r\n"));

                // 2. send buffer size = 8192 (< 16384)
                String resp2 = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), 8192, validManagedHeader());
                Assert.assertTrue(resp2, resp2.startsWith("HTTP/1.1 503 Service Unavailable\r\n"));
                Assert.assertTrue(resp2, resp2.contains("\r\nX-QuestDB-Error-Code: unsupported_configuration\r\n"));

                Assert.assertEquals(0, validatorCalls.get());
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeRefusesValidatorConflictBefore101() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                    throw new QwpManagedUpgradeValidator.HandshakeRefusedException(
                            409,
                            "stale_incarnation",
                            "owner_generation mismatch"
                    );
                });

                String resp = runRejectedManagedHandshake(managedHttpConfig(MANAGED_BUFFER_SIZE), MANAGED_BUFFER_SIZE, validManagedHeader());
                Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 409 Conflict\r\n"));
                Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: stale_incarnation\r\n"));
                Assert.assertTrue(resp, resp.contains("owner_generation mismatch"));
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedUpgradeSessionCleanupOnNullOrThrowingEchoHeaders() throws Exception {
        assertMemoryLeak(() -> {
            DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
            QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            try {
                engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());

                // 1. Invalid echo headers: null binding, empty binding, 5463-byte binding, wrong format "mc/2".
                String[][] badCases = new String[][]{
                        {QwpManagedUpgradeValidator.FORMAT_MC1, null},
                        {QwpManagedUpgradeValidator.FORMAT_MC1, ""},
                        {QwpManagedUpgradeValidator.FORMAT_MC1, "A".repeat(QwpManagedUpgradeValidator.MAX_BINDING_HEADER_BYTES + 1)},
                        {"mc/2", SAMPLE_BINDING_B64}
                };
                for (String[] badCase : badCases) {
                    AtomicInteger closeCount = new AtomicInteger();
                    engine.setQwpManagedUpgradeValidator((headers, securityContext) -> new QwpManagedUpgradeValidator.ManagedQwpSession() {
                        @Override
                        public @NotNull String canonicalBindingHeader() {
                            return badCase[1];
                        }

                        @Override
                        public @NotNull String canonicalFormatHeader() {
                            return badCase[0];
                        }

                        @Override
                        public void close() {
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public boolean isWriteAdmitted() {
                            return true;
                        }
                    });
                    String resp = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, validManagedHeader());
                    Assert.assertTrue(resp, resp.startsWith("HTTP/1.1 500 Internal Server Error\r\n"));
                    Assert.assertTrue(resp, resp.contains("\r\nX-QuestDB-Error-Code: unsupported_configuration\r\n"));
                    Assert.assertEquals("invalid echo header must close session", 1, closeCount.get());
                }

                // 2. RuntimeException from canonicalFormatHeader() or canonicalBindingHeader() must still close session.
                for (boolean throwOnFormat : new boolean[]{true, false}) {
                    AtomicInteger closeCount = new AtomicInteger();
                    engine.setQwpManagedUpgradeValidator((headers, securityContext) -> new QwpManagedUpgradeValidator.ManagedQwpSession() {
                        @Override
                        public @NotNull String canonicalBindingHeader() {
                            if (!throwOnFormat) {
                                throw new IllegalStateException("binding boom");
                            }
                            return SAMPLE_BINDING_B64;
                        }

                        @Override
                        public @NotNull String canonicalFormatHeader() {
                            if (throwOnFormat) {
                                throw new IllegalStateException("format boom");
                            }
                            return QwpManagedUpgradeValidator.FORMAT_MC1;
                        }

                        @Override
                        public void close() {
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public boolean isWriteAdmitted() {
                            return true;
                        }
                    });
                    QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                    long bufAddr = Unsafe.malloc(MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    try (
                            MockManagedRequestHeader h = validManagedHeader();
                            TestableContext ctx = new TestableContext(httpConfig, h, new MockRawSocket(bufAddr, MANAGED_BUFFER_SIZE))
                    ) {
                        try {
                            processor.onHeadersReady(ctx);
                            Assert.fail("expected IllegalStateException");
                        } catch (IllegalStateException expected) {
                            Assert.assertTrue(expected.getMessage().endsWith("boom"));
                        }
                        Assert.assertEquals("throwing echo getter must close acquired session", 1, closeCount.get());
                    } finally {
                        Unsafe.free(bufAddr, MANAGED_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            } finally {
                engine.setQwpManagedUpgradeValidator(prevValidator);
                engine.setDurableAckRegistry(prevRegistry);
            }
        });
    }

    @Test
    public void testManagedWireBrokenPipelineDurableAckPollAndPingRevocation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wire_rev_tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);

            // 1. rejectFrame() on malformed QWP frame releases WalWriters and closes delegating session immediately
            //    while connection remains open; also covers managedStatusPhrase(429).
            {
                QwpManagedUpgradeValidator prevValidator = engine.getQwpManagedUpgradeValidator();
                DurableAckRegistry prevRegistry = engine.getDurableAckRegistry();
                try {
                    engine.setDurableAckRegistry(new ReplicatedDurableAckRegistry());
                    engine.setQwpManagedUpgradeValidator((headers, securityContext) -> {
                        throw new QwpManagedUpgradeValidator.HandshakeRefusedException(
                                429, "capacity_exhausted", "too many managed connections"
                        );
                    });
                    String resp429 = runRejectedManagedHandshake(httpConfig, MANAGED_BUFFER_SIZE, validManagedHeader());
                    Assert.assertTrue(resp429, resp429.startsWith("HTTP/1.1 429 Too Many Requests\r\n"));
                    Assert.assertTrue(resp429, resp429.contains("\r\nX-QuestDB-Error-Code: capacity_exhausted\r\n"));
                } finally {
                    engine.setQwpManagedUpgradeValidator(prevValidator);
                    engine.setDurableAckRegistry(prevRegistry);
                }

                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 1L, 1_000_000L));
                byte[] badFrame1 = createMaskedFrame(WebSocketOpcode.BINARY, new byte[]{0x01, 0x02, 0x03});
                byte[] wire = concat(frame0, badFrame1);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicInteger closeCount = new AtomicInteger();
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, null));
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    Assert.assertEquals(0, closeCount.get());

                    drive(processor, context, nf, wire.length);
                    Assert.assertTrue("bad frame 1 must emit error response", hasErrorResponseForSeq(rawSocket.sentFrames, 1));
                    Assert.assertEquals("rejectFrame must release WalWriters immediately", 0, engine.getBusyWalWriterCount());
                    Assert.assertEquals("rejectFrame must close delegating managed session immediately", 1, closeCount.get());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 2. Broken pipeline (hasUnresolvedSequence()) with direct-watermark session + pending durable work:
            //    a pipelined frame while admitted stays refused without closing; after gate revocation, the next
            //    binary frame triggers roleChangeCloseWithUploadGrace(), releases WalWriters BEFORE session.close(),
            //    and leaves zero busy WalWriters during close-echo wait.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 2L, 2_000_000L));
                byte[] badFrame1 = createMaskedFrame(WebSocketOpcode.BINARY, new byte[]{0x01, 0x02, 0x03});
                byte[] frame2WhileAdmitted = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 29L, 2_900_000L));
                byte[] frame3AfterDemote = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 3L, 3_000_000L));
                byte[] wire = concat(frame0, badFrame1, frame2WhileAdmitted, frame3AfterDemote);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicBoolean admitted = new AtomicBoolean(true);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicLong watermark = new AtomicLong(0L);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted, closeCount, watermark));
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length + badFrame1.length);
                    Assert.assertTrue(state.hasUnresolvedSequence());
                    Assert.assertEquals("WalWriters released immediately on broken pipeline", 0, engine.getBusyWalWriterCount());
                    Assert.assertEquals("direct-watermark session stays open while durable work is pending", 0, closeCount.get());

                    // While admitted, a pipelined frame on broken pipeline is ignored without closing the connection.
                    drive(processor, context, nf, frame2WhileAdmitted.length);
                    Assert.assertFalse("admitted broken pipeline must not emit CLOSE on pipelined frame", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals(0, closeCount.get());

                    // Upload completes and gate revokes; next binary frame hits hasUnresolvedSequence() + isManagedWriteRevoked().
                    watermark.set(1_000L);
                    admitted.set(false);
                    try {
                        drive(processor, context, nf, frame3AfterDemote.length);
                    } catch (ServerDisconnectException ignore) {
                        // role-change close
                    }
                    Assert.assertTrue("revoked broken pipeline must emit CLOSE frame", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals("revoked broken pipeline CLOSE must release managed session", 1, closeCount.get());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 3. FLAG_DURABLE_ACK_POLL:
            //    - while admitted, delivers durable ACK without closing or releasing WalWriters;
            //    - after demote with newly-covered pending durable work (watermark lagged during commit,
            //      then advanced before poll), onDurableAckSent() MUST release WalWriters BEFORE
            //      ManagedQwpSession.close() (O-01 / D-09 drain barrier) and leave 0 busy WalWriters
            //      during close-echo wait.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 4L, 4_000_000L));
                byte[] pollAdmitted = createMaskedFrame(WebSocketOpcode.BINARY, durableAckPollMessage());
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 41L, 4_100_000L));
                byte[] pollAfterDemote = createMaskedFrame(WebSocketOpcode.BINARY, durableAckPollMessage());
                byte[] wire = concat(frame0, pollAdmitted, frame1, pollAfterDemote);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicBoolean admitted = new AtomicBoolean(true);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicInteger busyAtSessionClose = new AtomicInteger(-1);
                AtomicLong watermark = new AtomicLong(0L);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                        @Override
                        public @NotNull String canonicalBindingHeader() {
                            return SAMPLE_BINDING_B64;
                        }

                        @Override
                        public @NotNull String canonicalFormatHeader() {
                            return QwpManagedUpgradeValidator.FORMAT_MC1;
                        }

                        @Override
                        public void close() {
                            busyAtSessionClose.set(engine.getBusyWalWriterCount());
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public long durableUploadedTxn(int tableId) {
                            return watermark.get();
                        }

                        @Override
                        public boolean isWriteAdmitted() {
                            return admitted.get();
                        }
                    });
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    long frame0SeqTxn = okAckSeqTxn(rawSocket.sentFrames, 0, "wire_rev_tab");
                    Assert.assertTrue(frame0SeqTxn >= 1L);

                    // Healthy admitted FLAG_DURABLE_ACK_POLL flushes durable ACK and keeps connection/writer open.
                    watermark.set(frame0SeqTxn);
                    drive(processor, context, nf, pollAdmitted.length);
                    Assert.assertFalse("admitted FLAG_DURABLE_ACK_POLL must not emit CLOSE", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals("admitted FLAG_DURABLE_ACK_POLL must keep WalWriter open", 1, engine.getBusyWalWriterCount());
                    Assert.assertEquals("admitted FLAG_DURABLE_ACK_POLL must keep session open", 0, closeCount.get());
                    Assert.assertEquals(frame0SeqTxn, durableAckSeqTxn(rawSocket.sentFrames, "wire_rev_tab"));

                    // Commit frame1 with lagged watermark so pendingDurableSeqTxns stays non-empty, then
                    // upload completes + demote BEFORE pollAfterDemote arrives (exercises onDurableAckSent()
                    // inside sendFatalClose() -> beginCloseEchoWait() drain barrier!).
                    drive(processor, context, nf, frame1.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    Assert.assertTrue(state.hasPendingDurableWork());
                    watermark.set(1_000L);
                    admitted.set(false);
                    try {
                        drive(processor, context, nf, pollAfterDemote.length);
                    } catch (ServerDisconnectException ignore) {
                        // role-change close
                    }
                    Assert.assertTrue("FLAG_DURABLE_ACK_POLL after demote must trigger CLOSE", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals("WalWriters MUST be released BEFORE ManagedQwpSession.close() in onDurableAckSent()",
                            0, busyAtSessionClose.get());
                    Assert.assertEquals("FLAG_DURABLE_ACK_POLL after demote must leave 0 busy WalWriters during close-echo wait",
                            0, engine.getBusyWalWriterCount());
                    Assert.assertEquals("FLAG_DURABLE_ACK_POLL after demote must close managed session", 1, closeCount.get());
                    Assert.assertTrue("connection must sit in close-echo wait after immediate role-change CLOSE",
                            state.isAwaitingCloseEcho());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 3c. Normal binary frame after demote when pending durable work is already covered:
            //     sendFatalClose() flushes the final durable ACK via onDurableAckSent() before CLOSE;
            //     WalWriters MUST be released BEFORE ManagedQwpSession.close() and stay at 0 during close-echo wait.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 42L, 4_200_000L));
                byte[] frame1AfterDemote = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 43L, 4_300_000L));
                byte[] wire = concat(frame0, frame1AfterDemote);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicBoolean admitted = new AtomicBoolean(true);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicInteger busyAtSessionClose = new AtomicInteger(-1);
                AtomicLong watermark = new AtomicLong(0L);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new QwpManagedUpgradeValidator.ManagedQwpSession() {
                        @Override
                        public @NotNull String canonicalBindingHeader() {
                            return SAMPLE_BINDING_B64;
                        }

                        @Override
                        public @NotNull String canonicalFormatHeader() {
                            return QwpManagedUpgradeValidator.FORMAT_MC1;
                        }

                        @Override
                        public void close() {
                            busyAtSessionClose.set(engine.getBusyWalWriterCount());
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public long durableUploadedTxn(int tableId) {
                            return watermark.get();
                        }

                        @Override
                        public boolean isWriteAdmitted() {
                            return admitted.get();
                        }
                    });
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    Assert.assertTrue(state.hasPendingDurableWork());

                    watermark.set(1_000L);
                    admitted.set(false);
                    try {
                        drive(processor, context, nf, frame1AfterDemote.length);
                    } catch (ServerDisconnectException ignore) {
                        // role-change close
                    }
                    Assert.assertTrue("normal binary frame after demote must emit CLOSE", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals("WalWriters MUST be released BEFORE session.close() on normal demote happy path",
                            0, busyAtSessionClose.get());
                    Assert.assertEquals("0 busy WalWriters must remain during close-echo wait on normal demote happy path",
                            0, engine.getBusyWalWriterCount());
                    Assert.assertEquals(1, closeCount.get());
                    Assert.assertTrue(state.isAwaitingCloseEcho());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 3b. FLAG_DURABLE_ACK_POLL when durable ACK was not negotiated breaks pipeline and
            //     immediately releases WalWriters and delegating managed session.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 44L, 4_400_000L));
                byte[] pollFrame1 = createMaskedFrame(WebSocketOpcode.BINARY, durableAckPollMessage());
                byte[] wire = concat(frame0, pollFrame1);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicInteger closeCount = new AtomicInteger();
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(false);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, new AtomicBoolean(true), closeCount, null));
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    drive(processor, context, nf, pollFrame1.length);
                    Assert.assertTrue("unnegotiated FLAG_DURABLE_ACK_POLL must emit error frame",
                            hasErrorResponseForSeq(rawSocket.sentFrames, 1));
                    Assert.assertEquals("unnegotiated FLAG_DURABLE_ACK_POLL must release WalWriters",
                            0, engine.getBusyWalWriterCount());
                    Assert.assertEquals("unnegotiated FLAG_DURABLE_ACK_POLL must close delegating session",
                            1, closeCount.get());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 4. WebSocket PING after gate revocation checks isManagedWriteRevoked() BEFORE flushPendingAck:
            //    4a. Even when flushPendingAck throws PISR, deferRoleChangeClose() arms and releases WalWriters.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 5L, 5_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 6L, 6_000_000L));
                byte[] pingFrame = createMaskedFrame(WebSocketOpcode.PING, new byte[]{0x01, 0x02});
                byte[] wire = concat(frame0, frame1, pingFrame);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicBoolean admitted = new AtomicBoolean(true);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicLong watermark = new AtomicLong(0L);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted, closeCount, watermark));
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    long frame0SeqTxn = okAckSeqTxn(rawSocket.sentFrames, 0, "wire_rev_tab");
                    Assert.assertTrue(frame0SeqTxn >= 1L);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());

                    // Advance watermark partially (covers frame0, not frame1) so PING has durable progress to flush,
                    // then demote and force send backpressure (PISR) on PING's ACK flush:
                    // handlePing must STILL arm deferRoleChangeClose() and release WalWriters BEFORE throwing PISR.
                    watermark.set(frame0SeqTxn);
                    admitted.set(false);
                    rawSocket.blockedSends.add(rawSocket.sentFrames.size() + 1);
                    try {
                        drive(processor, context, nf, pingFrame.length);
                        Assert.fail("expected PeerIsSlowToReadException on blocked PING durable ACK flush");
                    } catch (PeerIsSlowToReadException expected) {
                        // expected write backpressure
                    }
                    Assert.assertTrue("PING under send backpressure must still arm deferRoleChangeClose", state.isRoleChangeCloseDeferred());
                    Assert.assertEquals("PING under send backpressure must release WalWriters immediately", 0, engine.getBusyWalWriterCount());
                    state.onDisconnected();
                    Assert.assertEquals(1, closeCount.get());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            //    4b. Normal (non-blocked) PING after gate revocation arms deferral and returns cleanly,
            //        releasing WalWriters immediately, then emits CLOSE once upload completes on next PING.
            {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("wire_rev_tab", 7L, 7_000_000L));
                byte[] ping1 = createMaskedFrame(WebSocketOpcode.PING, new byte[]{0x03});
                byte[] ping2 = createMaskedFrame(WebSocketOpcode.PING, new byte[]{0x04});
                byte[] wire = concat(frame0, ping1, ping2);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
                AtomicBoolean admitted = new AtomicBoolean(true);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicLong watermark = new AtomicLong(0L);
                try (QwpIngressWireHarness.TestableContext context = new QwpIngressWireHarness.TestableContext(
                        httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE
                )) {
                    QwpIngressProcessorState state = new QwpIngressProcessorState(
                            RECV_BUFFER_SIZE,
                            httpConfig.getSendBufferSize(),
                            engine,
                            httpConfig.getLineHttpProcessorConfiguration()
                    );
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    state.setDurableAckTiers(DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE);
                    state.setManagedSession(new StubManagedSession(SAMPLE_BINDING_B64, admitted, closeCount, watermark));
                    getLV().set(context, state);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertEquals(1, engine.getBusyWalWriterCount());
                    admitted.set(false);
                    drive(processor, context, nf, ping1.length);
                    Assert.assertTrue("non-blocked PING after demote must arm deferRoleChangeClose", state.isRoleChangeCloseDeferred());
                    Assert.assertEquals("non-blocked PING after demote must release WalWriters", 0, engine.getBusyWalWriterCount());
                    Assert.assertFalse("CLOSE must wait for pending durable upload", hasCloseFrame(rawSocket.sentFrames));

                    watermark.set(1_000L);
                    try {
                        drive(processor, context, nf, ping2.length);
                    } catch (ServerDisconnectException ignore) {
                        // role-change close completed
                    }
                    Assert.assertTrue("second PING after upload must emit CLOSE", hasCloseFrame(rawSocket.sentFrames));
                    Assert.assertEquals("session must close after CLOSE emitted", 1, closeCount.get());
                } finally {
                    Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }

            drainWalQueue();
            assertQuery("SELECT v FROM wire_rev_tab").noLeakCheck().expectSize().returns("v\n1\n2\n4\n41\n42\n44\n5\n6\n7\n");
        });
    }

    @Test
    public void testRecordCommittedTableForTestForwardsTableIdToManagedSession() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicReference<String> seenDirName = new AtomicReference<>();
            final AtomicInteger seenTableId = new AtomicInteger(-1);
            final QwpManagedUpgradeValidator.ManagedQwpSession session = new QwpManagedUpgradeValidator.ManagedQwpSession() {
                @Override
                public @NotNull String canonicalBindingHeader() {
                    return SAMPLE_BINDING_B64;
                }

                @Override
                public @NotNull String canonicalFormatHeader() {
                    return QwpManagedUpgradeValidator.FORMAT_MC1;
                }

                @Override
                public void close() {
                }

                @Override
                public long durableUploadedTxn(@Nullable CharSequence tableDirName, int tableId) {
                    seenDirName.set(tableDirName != null ? tableDirName.toString() : null);
                    seenTableId.set(tableId);
                    return tableId == 42 ? 7L : -1L;
                }

                @Override
                public boolean isWriteAdmitted() {
                    return true;
                }

                @Override
                public boolean suppliesDurableWatermarks() {
                    return true;
                }
            };

            final HttpFullFatServerConfiguration httpConfig = managedHttpConfig(MANAGED_BUFFER_SIZE);
            final QwpIngressProcessorState state = new QwpIngressProcessorState(
                    1024, 1024, engine, httpConfig.getLineHttpProcessorConfiguration()
            );
            try {
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                state.setManagedSession(session);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.REPLICATED);

                state.recordCommittedTableForTest("t_hook", "t_hook~42", 42, 7L);
                final CharSequenceLongHashMap progress = state.collectDurableProgress(DefaultDurableAckRegistry.INSTANCE);
                Assert.assertEquals("t_hook~42", seenDirName.get());
                Assert.assertEquals(42, seenTableId.get());
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(7L, progress.get("t_hook"));
            } finally {
                state.close();
            }
        });
    }

    private static byte[] durableAckPollMessage() {
        byte[] message = new byte[QwpConstants.HEADER_SIZE];
        message[0] = 'Q';
        message[1] = 'W';
        message[2] = 'P';
        message[3] = '1';
        message[4] = QwpConstants.VERSION;
        message[5] = QwpConstants.FLAG_DURABLE_ACK_POLL;
        return message;
    }

    private static void feedMessage(QwpIngressProcessorState state, byte[] message) {
        long ptr = Unsafe.malloc(message.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < message.length; i++) {
                Unsafe.putByte(ptr + i, message[i]);
            }
            state.addData(ptr, ptr + message.length);
        } finally {
            Unsafe.free(ptr, message.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static boolean hasCloseFrame(ObjList<byte[]> frames) {
        for (int i = 0, n = frames.size(); i < n; i++) {
            byte[] frame = frames.getQuick(i);
            if (frame.length >= 2 && (frame[0] & 0x0F) == WebSocketOpcode.CLOSE) {
                return true;
            }
        }
        return false;
    }

    private static HttpFullFatServerConfiguration managedHttpConfig(int requestHeaderBufferSize) {
        return managedHttpConfig(requestHeaderBufferSize, -1);
    }

    private static HttpFullFatServerConfiguration managedHttpConfig(int requestHeaderBufferSize, long maxUncommittedRows) {
        final LineHttpProcessorConfiguration lineCfg = maxUncommittedRows > 0
                ? new DefaultLineHttpProcessorConfiguration(configuration) {
            @Override
            public long getQwpMaxUncommittedRows() {
                return maxUncommittedRows;
            }
        }
                : null;
        return new DefaultHttpServerConfiguration(configuration) {
            private final HttpContextConfiguration ctxCfg = new DefaultHttpContextConfiguration() {
                @Override
                public int getRequestHeaderBufferSize() {
                    return requestHeaderBufferSize;
                }
            };

            @Override
            public HttpContextConfiguration getHttpContextConfiguration() {
                return ctxCfg;
            }

            @Override
            public LineHttpProcessorConfiguration getLineHttpProcessorConfiguration() {
                return lineCfg != null ? lineCfg : super.getLineHttpProcessorConfiguration();
            }
        };
    }

    private static String readResponse(long bufferAddr, int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = Unsafe.getByte(bufferAddr + i);
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String runRejectedManagedHandshake(
            HttpFullFatServerConfiguration httpConfig,
            int sendBufferSize,
            MockManagedRequestHeader header
    ) throws Exception {
        return runRejectedManagedHandshake(httpConfig, sendBufferSize, header, AllowAllSecurityContext.INSTANCE);
    }

    private static String runRejectedManagedHandshake(
            HttpFullFatServerConfiguration httpConfig,
            int sendBufferSize,
            MockManagedRequestHeader header,
            SecurityContext securityContext
    ) throws Exception {
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();
        long bufAddr = Unsafe.malloc(sendBufferSize, MemoryTag.NATIVE_DEFAULT);
        try (
                MockManagedRequestHeader h = header;
                TestableContext context = new TestableContext(httpConfig, h, new MockRawSocket(bufAddr, sendBufferSize), securityContext, null)
        ) {
            processor.onHeadersReady(context);
            Assert.assertNull("rejected managed handshake must not allocate state", lv.get(context));
            try {
                processor.onRequestComplete(context);
                Assert.fail("onRequestComplete must throw HttpException on rejected managed handshake");
            } catch (HttpException expected) {
                // expected
            }
            Assert.assertFalse("rejected managed handshake must not switch protocol", context.isSwitchProtocolCalled());
            return readResponse(bufAddr, context.getMockRawSocket().sentSize);
        } finally {
            Unsafe.free(bufAddr, sendBufferSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static String runRejectedManagedHandshakeRaw(
            HttpFullFatServerConfiguration httpConfig,
            int sendBufferSize,
            String rawHttpRequest
    ) throws Exception {
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();
        byte[] reqBytes = rawHttpRequest.getBytes(StandardCharsets.US_ASCII);
        long reqBuf = Unsafe.malloc(reqBytes.length, MemoryTag.NATIVE_DEFAULT);
        long sendBuf = Unsafe.malloc(sendBufferSize, MemoryTag.NATIVE_DEFAULT);
        ObjectPool<DirectUtf8String> pool = new ObjectPool<>(DirectUtf8String.FACTORY, 64);
        try (HttpHeaderParser parser = new HttpHeaderParser(MANAGED_BUFFER_SIZE, pool)) {
            for (int i = 0; i < reqBytes.length; i++) {
                Unsafe.putByte(reqBuf + i, reqBytes[i]);
            }
            parser.parse(reqBuf, reqBuf + reqBytes.length, true, false);
            try (TestableContext context = new TestableContext(httpConfig, parser, new MockRawSocket(sendBuf, sendBufferSize), AllowAllSecurityContext.INSTANCE, null)) {
                processor.onHeadersReady(context);
                Assert.assertNull("rejected managed handshake must not allocate state", lv.get(context));
                try {
                    processor.onRequestComplete(context);
                    Assert.fail("onRequestComplete must throw HttpException on rejected managed handshake");
                } catch (HttpException expected) {
                    // expected
                }
                Assert.assertFalse(context.isSwitchProtocolCalled());
                return readResponse(sendBuf, context.getMockRawSocket().sentSize);
            }
        } finally {
            Unsafe.free(sendBuf, sendBufferSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(reqBuf, reqBytes.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static HttpCookieHandler sessionCookieHandler(String cookieValue) {
        return new HttpCookieHandler() {
            @Override
            public CharSequence getSessionCookieValue(CharSequence sessionId) {
                return cookieValue;
            }
        };
    }

    private static MockManagedRequestHeader validManagedHeader() {
        MockManagedRequestHeader header = new MockManagedRequestHeader();
        header.setHeader("Upgrade", "websocket");
        header.setHeader("Connection", "Upgrade");
        header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
        header.setHeader("Sec-WebSocket-Version", "13");
        header.setHeader("X-QWP-Managed-Format", "mc/1");
        header.setHeader("X-QWP-Managed-Binding", SAMPLE_BINDING_B64);
        header.setHeader("X-QWP-Request-Durable-Ack", "true");
        return header;
    }

    private static MockManagedRequestHeader withOwnedBy(MockManagedRequestHeader header, String owner) {
        header.setHeader("X-QWP-Owned-By", owner);
        return header;
    }

    private record FakeRoleProvider(byte role) implements QwpServerInfoProvider {
        @Override
        public int getCapabilities() {
            return 0;
        }

        @Override
        public CharSequence getClusterId() {
            return "";
        }

        @Override
        public long getEpoch() {
            return 0L;
        }

        @Override
        public CharSequence getNodeId() {
            return "";
        }
    }

    private static final class IntWatermarkManagedSession implements QwpManagedUpgradeValidator.ManagedQwpSession {
        private final IntToLongFunction watermarks;

        private IntWatermarkManagedSession(IntToLongFunction watermarks) {
            this.watermarks = watermarks;
        }

        @Override
        public @NotNull String canonicalBindingHeader() {
            return SAMPLE_BINDING_B64;
        }

        @Override
        public @NotNull String canonicalFormatHeader() {
            return QwpManagedUpgradeValidator.FORMAT_MC1;
        }

        @Override
        public void close() {
        }

        @Override
        public long durableUploadedTxn(int tableId) {
            return watermarks.applyAsLong(tableId);
        }

        @Override
        public boolean isWriteAdmitted() {
            return true;
        }

        @Override
        public boolean suppliesDurableWatermarks() {
            return true;
        }
    }

    private static final class MockManagedRequestHeader implements HttpRequestHeader, AutoCloseable {
        private final ObjList<Long> allocatedMemory = new ObjList<>();
        private final ObjList<Utf8String> duplicateNames = new ObjList<>();
        private final ObjList<Utf8String> headerNames = new ObjList<>();
        private final ObjList<DirectUtf8String> headerValues = new ObjList<>();

        @Override
        public void close() {
            for (int i = 0; i < allocatedMemory.size(); i += 2) {
                Unsafe.free(allocatedMemory.get(i), allocatedMemory.get(i + 1), MemoryTag.NATIVE_DEFAULT);
            }
            allocatedMemory.clear();
            duplicateNames.clear();
            headerNames.clear();
            headerValues.clear();
        }

        @Override
        public DirectUtf8Sequence getBoundary() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getCharset() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDisposition() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDispositionFilename() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDispositionName() {
            return null;
        }

        @Override
        public long getContentLength() {
            return -1;
        }

        @Override
        public DirectUtf8Sequence getContentType() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getHeader(Utf8Sequence name) {
            for (int i = 0; i < headerNames.size(); i++) {
                if (name.toString().equalsIgnoreCase(headerNames.get(i).toString())) {
                    return headerValues.get(i);
                }
            }
            return null;
        }

        @Override
        public ObjList<? extends Utf8Sequence> getHeaderNames() {
            return headerNames;
        }

        @Override
        public DirectUtf8Sequence getMethod() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getMethodLine() {
            return null;
        }

        @Override
        public @Nullable DirectUtf8String getQuery() {
            return null;
        }

        @Override
        public long getStatementTimeout() {
            return 0;
        }

        @Override
        public DirectUtf8String getUrl() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getUrlParam(Utf8Sequence name) {
            return null;
        }

        @Override
        public boolean hasDuplicateHeader(Utf8Sequence name) {
            for (int i = 0; i < duplicateNames.size(); i++) {
                if (name.toString().equalsIgnoreCase(duplicateNames.get(i).toString())) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isGetRequest() {
            return false;
        }

        @Override
        public boolean isPostRequest() {
            return false;
        }

        @Override
        public boolean isPutRequest() {
            return false;
        }

        private void markDuplicate(String name) {
            duplicateNames.add(new Utf8String(name));
        }

        private void setHeader(String name, String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            long ptr = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < bytes.length; i++) {
                Unsafe.putByte(ptr + i, bytes[i]);
            }
            allocatedMemory.add(ptr);
            allocatedMemory.add((long) bytes.length);
            DirectUtf8String directVal = new DirectUtf8String().of(ptr, ptr + bytes.length);
            for (int i = 0; i < headerNames.size(); i++) {
                if (name.equalsIgnoreCase(headerNames.get(i).toString())) {
                    headerValues.set(i, directVal);
                    return;
                }
            }
            headerNames.add(new Utf8String(name));
            headerValues.add(directVal);
        }
    }

    private static final class MockRawSocket implements HttpRawSocket {
        private final long bufferAddress;
        private final int bufferSize;
        private int sentSize;

        private MockRawSocket(long bufferAddress, int bufferSize) {
            this.bufferAddress = bufferAddress;
            this.bufferSize = bufferSize;
        }

        @Override
        public long getBufferAddress() {
            return bufferAddress;
        }

        @Override
        public int getBufferSize() {
            return bufferSize;
        }

        @Override
        public void send(int size) throws PeerDisconnectedException {
            sentSize = size;
        }
    }

    private static final class ReplicatedDurableAckRegistry implements DurableAckRegistry {
        @Override
        public long getLocalDurableSeqTxn(CharSequence tableDirName) {
            return -1L;
        }

        @Override
        public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
            return -1L;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public boolean isTierSetAvailable(int tiers) {
            return DurabilityTier.hasReplicated(tiers) && !DurabilityTier.hasLocal(tiers);
        }

        @Override
        public void onTableDropped(TableToken tableToken) {
        }
    }

    private static final class StubManagedSession implements QwpManagedUpgradeValidator.ManagedQwpSession {
        private final BooleanSupplier admitted;
        private final String bindingHeader;
        private final AtomicInteger closeCount;
        private final @Nullable AtomicLong watermarkOverride;

        private StubManagedSession(
                String bindingHeader,
                AtomicBoolean admitted,
                AtomicInteger closeCount,
                @Nullable AtomicLong watermarkOverride
        ) {
            this(bindingHeader, admitted::get, closeCount, watermarkOverride);
        }

        private StubManagedSession(
                String bindingHeader,
                BooleanSupplier admitted,
                AtomicInteger closeCount,
                @Nullable AtomicLong watermarkOverride
        ) {
            this.bindingHeader = bindingHeader;
            this.admitted = admitted;
            this.closeCount = closeCount;
            this.watermarkOverride = watermarkOverride;
        }

        @Override
        public @NotNull String canonicalBindingHeader() {
            return bindingHeader;
        }

        @Override
        public @NotNull String canonicalFormatHeader() {
            return QwpManagedUpgradeValidator.FORMAT_MC1;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }

        @Override
        public long durableUploadedTxn(int tableId) {
            return watermarkOverride == null ? DELEGATE_TO_REGISTRY : watermarkOverride.get();
        }

        @Override
        public boolean isWriteAdmitted() {
            return admitted.getAsBoolean();
        }
    }

    private static final class TestableContext extends HttpConnectionContext {
        private final @Nullable HttpCookieHandler cookieHandler;
        private final MockRawSocket rawSocket;
        private final HttpRequestHeader requestHeader;
        private final SecurityContext securityContext;
        private boolean switchProtocolCalled;

        private TestableContext(
                HttpFullFatServerConfiguration config,
                HttpRequestHeader requestHeader,
                MockRawSocket rawSocket
        ) {
            this(config, requestHeader, rawSocket, AllowAllSecurityContext.INSTANCE, null);
        }

        private TestableContext(
                HttpFullFatServerConfiguration config,
                HttpRequestHeader requestHeader,
                MockRawSocket rawSocket,
                SecurityContext securityContext,
                @Nullable HttpCookieHandler cookieHandler
        ) {
            super(config, PlainSocketFactory.INSTANCE);
            this.requestHeader = requestHeader;
            this.rawSocket = rawSocket;
            this.securityContext = securityContext;
            this.cookieHandler = cookieHandler;
        }

        @Override
        public HttpCookieHandler getCookieHandler() {
            return cookieHandler != null ? cookieHandler : super.getCookieHandler();
        }

        @Override
        public HttpRawSocket getRawResponseSocket() {
            return rawSocket;
        }

        @Override
        public HttpRequestHeader getRequestHeader() {
            return requestHeader;
        }

        @Override
        public SecurityContext getSecurityContext() {
            return securityContext;
        }

        @Override
        public void switchProtocol() {
            switchProtocolCalled = true;
        }

        private MockRawSocket getMockRawSocket() {
            return rawSocket;
        }

        private boolean isSwitchProtocolCalled() {
            return switchProtocolCalled;
        }
    }
}
