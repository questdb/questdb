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
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.DefaultDurableAckRegistry;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cutlass.http.DefaultHttpContextConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpContextConfiguration;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpHeaderParser;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.cutlass.qwp.server.QwpManagedUpgradeValidator;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PlainSocketFactory;
import io.questdb.network.ServerDisconnectException;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static io.questdb.test.cutlass.websocket.QwpIngressWireHarness.*;

public class QwpManagedUpgradeProcessorTest extends AbstractCairoTest {

    private static final int MANAGED_BUFFER_SIZE = 16384;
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
            try (HttpHeaderParser parser = new HttpHeaderParser(16384, pool)) {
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
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();
        long bufAddr = Unsafe.malloc(sendBufferSize, MemoryTag.NATIVE_DEFAULT);
        try (
                MockManagedRequestHeader h = header;
                TestableContext context = new TestableContext(httpConfig, h, new MockRawSocket(bufAddr, sendBufferSize))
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
        private final MockRawSocket rawSocket;
        private final MockManagedRequestHeader requestHeader;
        private boolean switchProtocolCalled;

        private TestableContext(
                HttpFullFatServerConfiguration config,
                MockManagedRequestHeader requestHeader,
                MockRawSocket rawSocket
        ) {
            super(config, PlainSocketFactory.INSTANCE);
            this.requestHeader = requestHeader;
            this.rawSocket = rawSocket;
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
            return AllowAllSecurityContext.INSTANCE;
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
