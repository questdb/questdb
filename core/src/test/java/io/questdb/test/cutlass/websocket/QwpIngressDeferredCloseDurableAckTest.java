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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpServerConfiguration;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.PlainSocket;
import io.questdb.network.ServerDisconnectException;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.LogCapture;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Regression tests for the blocked-close resume path dropping the final
 * durable ack ({@code QwpIngressUpgradeProcessor}).
 * <p>
 * The happy path honours the deferral invariant: {@code sendFatalClose} runs
 * {@code flushPendingAck} (cumulative ACK, then durable ACK) before writing
 * the CLOSE frame, so a durable-ack client's replay watermark is current when
 * the connection drops. But when the send side is (or becomes) blocked, the
 * CLOSE is parked via {@code onFatalCloseBlocked} into
 * {@code SEND_STATE_RESUME_ACK_THEN_CLOSE}, and the resume branch calls
 * {@code sendDeferredFatalClose}, which writes ONLY the CLOSE frame — the
 * durable ack is never sent (unlike the plain {@code RESUME_ACK} branch,
 * which drains the parked ACK and then flushes durable progress).
 * <p>
 * Cumulative OK acks cannot substitute: a store-and-forward client in
 * durable-ack mode advances its replay/trim watermark ONLY on
 * {@code STATUS_DURABLE_ACK} frames ({@code CursorWebSocketSendLoop}). A
 * stale watermark at disconnect means the client replays batches the server
 * (or, after a demote, the promoted replica via replication) already has —
 * duplicates on tables without DEDUP UPSERT KEYS.
 * <p>
 * Invariant asserted (fix-agnostic): when the registry's durable-upload
 * watermark covers the connection's committed work at fatal-close time, a
 * {@code STATUS_DURABLE_ACK} frame covering that work must be sent before the
 * CLOSE frame — regardless of whether the sends around the close blocked.
 * The tests stay green whether the fix re-runs the ack/durable-ack flush in
 * the {@code *_THEN_CLOSE} resume branches, re-checks durable progress inside
 * {@code sendDeferredFatalClose}, or re-arms the deferral.
 * <p>
 * Harness lineage: engine/registry/frame doubles from
 * {@code QwpIngressAckLeapfrogTest}; blocked-send + resumeSend drive pattern
 * from {@code QwpIngressUpgradeProcessorResumeRecvTest}.
 */
public class QwpIngressDeferredCloseDurableAckTest extends AbstractCairoTest {
    private static final Log SENTINEL_LOG = LogFactory.getLog(QwpIngressDeferredCloseDurableAckTest.class);
    private static final byte[] DEFAULT_MASK_KEY = {0x12, 0x34, 0x56, 0x78};
    private static final int RECV_BUFFER_SIZE = 1024;
    private static final int SEND_BUFFER_SIZE = 1024;

    @Before
    @Override
    public void setUp() {
        // Protect both positive and negative INFO/ERROR assertions; the sentinel only drains queued records.
        LogFactory.enableGuaranteedLogging(QwpIngressUpgradeProcessor.class);
        super.setUp();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            LogFactory.disableGuaranteedLogging(QwpIngressUpgradeProcessor.class);
        }
    }

    /**
     * Transport fault-injection test: when sending {@code STATUS_DURABLE_ACK}
     * hits write backpressure ({@link PeerIsSlowToReadException}), the server
     * must park in {@code SEND_STATE_RESUME_DURABLE_ACK} without emitting
     * {@code STATUS_SCHEMA_MISMATCH} ahead of it; once {@code resumeSend}
     * drains the durable ACK, the unreplicable-work error follows with the
     * offending frame's exact sequence.
     */
    @Test
    public void testBlockedDurableAckResumesBeforeEmittingUnreplicableSchemaMismatch() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final AtomicLong replicatedCeiling = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_block_detach (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine testEngine = newEngineWithCeilingRegistry(readOnly, durableWatermark, replicatedCeiling)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_block_detach", 10L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_block_detach", 20L, 2_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, ping);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                    nf.release(frame0.length);
                    processor.resumeRecv(context);
                    nf.release(frame1.length);
                    processor.resumeRecv(context);

                    // Detach at ceiling E = 1 and complete upload up to E = 1.
                    // Inject send backpressure on the STATUS_DURABLE_ACK write (next send call).
                    replicatedCeiling.set(1L);
                    durableWatermark.set(1L);
                    rawSocket.throwSlowToReadOnCall = rawSocket.sendCallCount + 1;

                    nf.release(ping.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException on STATUS_DURABLE_ACK");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(4, state.getSendState());
                    Assert.assertFalse("SCHEMA_MISMATCH must not be sent while durable ACK is parked",
                            state.isUnreplicableErrorSent());

                    // Resume drains the durable ACK first, then emits STATUS_SCHEMA_MISMATCH for seq 1.
                    processor.resumeSend(context);
                    Assert.assertTrue(state.isUnreplicableErrorSent());
                    Assert.assertEquals(1L, state.getUnreplicableSequence());
                    Assert.assertTrue(state.hasUnresolvedSequence());
                    Assert.assertTrue("STATUS_DURABLE_ACK must precede STATUS_SCHEMA_MISMATCH",
                            indexOfDurableAckFrame(rawSocket.sentFrames) >= 0);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Regression test for D7: when a table is temporarily unreplicable while
     * another table is still uploading, a pipelined frame is refused and sets
     * {@code hasUnresolvedSequence()}. If the unreplicable table subsequently
     * recovers and all committed frames upload, the server must send
     * {@code STATUS_DURABLE_ACK} for all committed frames and close cleanly
     * with {@code NORMAL_CLOSURE} (retryable disconnect) rather than emitting
     * terminal {@code STATUS_SCHEMA_MISMATCH} for an already-acknowledged
     * sequence or leaving the pipeline wedged.
     */
    @Test
    public void testRecoveredUnreplicableTableWithRefusedPipelinedFrameClosesCleanlyWithoutSchemaMismatch() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong frontierA = new AtomicLong(0L);
            final AtomicLong frontierB = new AtomicLong(-1L);
            final AtomicLong ceilingB = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_rec_a (v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table tab_rec_b (v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table tab_rec_c (v long, ts timestamp) timestamp(ts) partition by day wal");
            final String dirA = engine.verifyTableName("tab_rec_a").getDirName();
            final String dirB = engine.verifyTableName("tab_rec_b").getDirName();

            try (CairoEngine testEngine = new CairoEngine(new DefaultTestCairoConfiguration(root)) {
                private final DurableAckRegistry testRegistry = new DurableAckRegistry() {
                    @Override
                    public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                        return -1L;
                    }

                    @Override
                    public long getReplicatedDurableCeiling(CharSequence tableDirName) {
                        return dirB.contentEquals(tableDirName) ? ceilingB.get() : Long.MAX_VALUE;
                    }

                    @Override
                    public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                        if (dirA.contentEquals(tableDirName)) {
                            return frontierA.get();
                        }
                        if (dirB.contentEquals(tableDirName)) {
                            return frontierB.get();
                        }
                        return -1L;
                    }

                    @Override
                    public boolean isEnabled() {
                        return true;
                    }

                    @Override
                    public boolean isTierSetAvailable(int tiers) {
                        return !DurabilityTier.hasLocal(tiers);
                    }

                    @Override
                    public void onTableDropped(TableToken tableToken) {
                    }
                };

                @Override
                public DurableAckRegistry getDurableAckRegistry() {
                    return testRegistry;
                }

                @Override
                public boolean isReadOnlyMode() {
                    return readOnly.get();
                }
            }) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_rec_a", 10L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_rec_b", 20L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_rec_c", 30L, 3_000_000L));
                byte[] ping1 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] ping2 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, ping1, frame2, ping2);

                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                nf.observeSends(rawSocket);
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                    // Commit frame0 (tab_rec_a, uploading) and frame1 (tab_rec_b, unreplicable past ceiling -1).
                    drive(processor, context, nf, frame0.length);
                    drive(processor, context, nf, frame1.length);

                    // PING observes tab_rec_b unreplicable while tab_rec_a is still uploading.
                    drive(processor, context, nf, ping1.length);
                    Assert.assertTrue(state.hasUnreplicablePendingWork());
                    Assert.assertEquals(1L, state.getUnreplicableSequence());
                    Assert.assertFalse(state.isUnreplicableErrorSent());
                    Assert.assertFalse(state.hasUnresolvedSequence());

                    // Frame2 arrives while tab_rec_b is unreplicable: refused, breaking the pipeline.
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(state.hasUnresolvedSequence());
                    Assert.assertTrue(state.isPipelineBrokenByUnreplicableWork());
                    Assert.assertFalse(state.isUnreplicableErrorSent());
                    Assert.assertFalse(state.hasSentClose());

                    // tab_rec_b recovers (ceiling lifted) and both tab_rec_a and tab_rec_b finish uploading.
                    // Inject backpressure on STATUS_DURABLE_ACK to also exercise the resumeSend path.
                    ceilingB.set(Long.MAX_VALUE);
                    frontierA.set(1L);
                    frontierB.set(1L);
                    rawSocket.throwSlowToReadOnCall = rawSocket.sendCallCount + 1;

                    nf.release(ping2.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException on STATUS_DURABLE_ACK");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertFalse("unreplicableSequence must be cleared on recovery", state.hasUnreplicablePendingWork());
                    Assert.assertFalse(state.isUnreplicableErrorSent());
                    Assert.assertFalse(state.hasSentClose());

                    // Resume drains STATUS_DURABLE_ACK and then emits clean NORMAL_CLOSURE instead of SCHEMA_MISMATCH.
                    processor.resumeSend(context);
                    Assert.assertFalse("terminal STATUS_SCHEMA_MISMATCH must never fire after recovery",
                            state.isUnreplicableErrorSent());
                    Assert.assertFalse(state.hasUnreplicablePendingWork());
                    Assert.assertFalse(state.hasPendingDurableWork());
                    Assert.assertTrue("clean CLOSE must be sent so client reconnects and replays refused frame2",
                            state.hasSentClose());

                    int durableIdx = indexOfDurableAckFrame(rawSocket.sentFrames);
                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("STATUS_DURABLE_ACK must precede CLOSE", durableIdx >= 0 && closeIdx > durableIdx);

                    byte[] closeFrame = rawSocket.sentFrames.getQuick(closeIdx);
                    int closeCode = ((closeFrame[2] & 0xFF) << 8) | (closeFrame[3] & 0xFF);
                    Assert.assertEquals(WebSocketCloseCode.NORMAL_CLOSURE, closeCode);
                    Assert.assertEquals("no frame (such as PONG or SCHEMA_MISMATCH) may follow CLOSE",
                            closeIdx, rawSocket.sentFrames.size() - 1);
                    for (int i = 0, n = rawSocket.sentFrames.size(); i < n; i++) {
                        byte[] f = rawSocket.sentFrames.getQuick(i);
                        if (f.length >= 3 && (f[0] & 0x0F) == WebSocketOpcode.BINARY) {
                            Assert.assertNotEquals(
                                    "STATUS_SCHEMA_MISMATCH must never be emitted on recovery",
                                    QwpConstants.STATUS_SCHEMA_MISMATCH,
                                    f[2]
                            );
                        }
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Role-change demote test: when a table has pre-detach work {@code <= E}
     * and post-detach unreplicable work {@code > E}, a deferred role-change
     * close must wait only until {@code frontier >= E} (not stall for the full
     * upload grace), suppress {@code STATUS_SCHEMA_MISMATCH} while the close is
     * deferred or sent, and deliver {@code STATUS_DURABLE_ACK} before
     * {@code CLOSE}.
     */
    @Test
    public void testRoleChangeDemoteDoesNotStallOnUnreplicablePostDetachWork() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final AtomicLong replicatedCeiling = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_demote_detach (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine testEngine = newEngineWithCeilingRegistry(readOnly, durableWatermark, replicatedCeiling)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_demote_detach", 10L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_demote_detach", 20L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_demote_detach", 30L, 3_000_000L));
                byte[] ping1 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] ping2 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, frame2, ping1, ping2);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire) {
                    @Override
                    public int shutdown(long fd, int how) {
                        return 0;
                    }
                };
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                    nf.release(frame0.length);
                    processor.resumeRecv(context);
                    nf.release(frame1.length);
                    processor.resumeRecv(context);

                    // Table detaches at ceiling E = 1 while upload watermark is still 0, and node demotes.
                    replicatedCeiling.set(1L);
                    durableWatermark.set(0L);
                    readOnly.set(true);

                    // Gate-refused frame2 arms the deferred role-change close.
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(state.isRoleChangeCloseDeferred());
                    Assert.assertFalse(state.isDurableWorkFullyCovered(testEngine.getDurableAckRegistry()));
                    Assert.assertFalse(state.isUnreplicableErrorSent());

                    // PING while frontier < E keeps the close deferred.
                    drive(processor, context, nf, ping1.length);
                    Assert.assertTrue(state.isRoleChangeCloseDeferred());
                    Assert.assertFalse(state.hasSentClose());
                    Assert.assertFalse(state.isUnreplicableErrorSent());

                    // Upload completes up to ceiling E = 1: coverage is satisfied so demote closes cleanly.
                    durableWatermark.set(1L);
                    Assert.assertTrue(state.isDurableWorkFullyCovered(testEngine.getDurableAckRegistry()));

                    drive(processor, context, nf, ping2.length);
                    Assert.assertTrue("role-change CLOSE must be sent once all replicable work <= E uploaded",
                            state.hasSentClose());
                    Assert.assertFalse("SCHEMA_MISMATCH must not fire when role-change CLOSE owns teardown",
                            state.isUnreplicableErrorSent());
                    int durableIdx = indexOfDurableAckFrame(rawSocket.sentFrames);
                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("STATUS_DURABLE_ACK must precede role-change CLOSE",
                            durableIdx >= 0 && closeIdx > durableIdx);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Idle keepalive PING after an in-place demote must trigger the role-change
     * CLOSE rather than a terminal {@code STATUS_SCHEMA_MISMATCH} when the
     * demoted node's frozen durable-ack snapshot reports previously-accepted
     * pending work as unreplicable (for example, a table with a sequenced but
     * unapplied {@code SET REPLICATION TO (default, ...)} whose apply was
     * skipped during demote).
     */
    @Test
    public void testIdlePingAfterInPlaceDemoteSendsRoleChangeCloseInsteadOfSchemaMismatch() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final AtomicLong replicatedCeiling = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_ping_demote (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine testEngine = newEngineWithCeilingRegistry(readOnly, durableWatermark, replicatedCeiling)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_ping_demote", 10L, 1_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, ping);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire) {
                    @Override
                    public int shutdown(long fd, int how) {
                        return 0;
                    }
                };
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                    // Phase A: PRIMARY. Commit frame0; cumulative ACK drains cleanly.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());
                    Assert.assertTrue("test setup: durable work must be pending", state.hasPendingDurableWork());

                    // Phase B: in-place demote swaps in a frozen snapshot whose ceiling is -1
                    // (e.g., pending SET REPLICATION excluded from FrozenSnapshot). No data frame
                    // arrives; the idle client sends only a keepalive PING.
                    replicatedCeiling.set(-1L);
                    readOnly.set(true);

                    drive(processor, context, nf, ping.length);

                    Assert.assertTrue("idle PING after in-place demote must send role-change CLOSE",
                            state.hasSentClose());
                    Assert.assertFalse("terminal STATUS_SCHEMA_MISMATCH must never fire after in-place demote",
                            state.isUnreplicableErrorSent());
                    Assert.assertTrue("CLOSE frame must be written on the wire",
                            indexOfCloseFrame(rawSocket.sentFrames) >= 0);
                    for (int i = 0, n = rawSocket.sentFrames.size(); i < n; i++) {
                        final byte[] sent = rawSocket.sentFrames.getQuick(i);
                        if (sent.length >= 3 && (sent[0] & 0x0F) == WebSocketOpcode.BINARY) {
                            Assert.assertNotEquals(
                                    "STATUS_SCHEMA_MISMATCH must not be emitted on keepalive PING after demote",
                                    QwpConstants.STATUS_SCHEMA_MISMATCH,
                                    sent[2]
                            );
                        }
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Regression for multi-table B1-1: when one table on a connection becomes
     * unreplicable ({@code ceiling == -1}) after an in-place demote while a
     * second table still has lagging durable uploads ({@code frontier < pending}),
     * both a keepalive PING and a subsequent data frame must arm the role-change
     * close deferral (never wedging or emitting {@code STATUS_SCHEMA_MISMATCH}),
     * flush the replicable table's {@code STATUS_DURABLE_ACK} once uploaded, and
     * emit the clean role-change CLOSE.
     */
    @Test
    public void testMultiTableUnreplicableAndLaggingAfterInPlaceDemoteArmsUploadGraceInsteadOfWedging() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong rejCeiling = new AtomicLong(Long.MAX_VALUE);
            final AtomicLong okWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_multi_rej (v long, ts timestamp) timestamp(ts) partition by day wal");
            execute("create table tab_multi_ok (v long, ts timestamp) timestamp(ts) partition by day wal");
            final String rejDir = engine.verifyTableName("tab_multi_rej").getDirName();

            try (CairoEngine testEngine = new CairoEngine(new DefaultTestCairoConfiguration(root)) {
                private final DurableAckRegistry testRegistry = new DurableAckRegistry() {
                    @Override
                    public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                        return -1L;
                    }

                    @Override
                    public long getReplicatedDurableCeiling(CharSequence tableDirName) {
                        return Chars.equals(rejDir, tableDirName) ? rejCeiling.get() : Long.MAX_VALUE;
                    }

                    @Override
                    public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                        return Chars.equals(rejDir, tableDirName) ? -1L : okWatermark.get();
                    }

                    @Override
                    public boolean isEnabled() {
                        return true;
                    }

                    @Override
                    public boolean isTierSetAvailable(int tiers) {
                        return !DurabilityTier.hasLocal(tiers);
                    }

                    @Override
                    public void onTableDropped(TableToken tableToken) {
                    }
                };

                @Override
                public @NotNull DurableAckRegistry getDurableAckRegistry() {
                    return testRegistry;
                }

                @Override
                public boolean isReadOnlyMode() {
                    return readOnly.get();
                }
            }) {
                // Variant 1: idle keepalive PING arrives first after demote, then a data frame,
                // then tab_multi_ok finishes uploading.
                {
                    QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);
                    byte[] frameRej = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_rej", 1L, 1_000_000L));
                    byte[] frameOk = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_ok", 2L, 2_000_000L));
                    byte[] ping1 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                    byte[] frameAfter = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_ok", 3L, 3_000_000L));
                    byte[] ping2 = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                    byte[] wire = concat(frameRej, frameOk, ping1, frameAfter, ping2);

                    PhasedNetworkFacade nf = new PhasedNetworkFacade(wire) {
                        @Override
                        public int shutdown(long fd, int how) {
                            return 0;
                        }
                    };
                    NativeSocketBuffers buffers = new NativeSocketBuffers();
                    BlockingRecordingRawSocket rawSocket = buffers.socket;
                    try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                        QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                        drive(processor, context, nf, frameRej.length);
                        drive(processor, context, nf, frameOk.length);
                        Assert.assertTrue(state.isSendReady());
                        Assert.assertTrue(state.hasPendingDurableWork());

                        // Demote: tab_multi_rej ceiling becomes -1 while tab_multi_ok still lags.
                        rejCeiling.set(-1L);
                        readOnly.set(true);

                        drive(processor, context, nf, ping1.length);
                        Assert.assertTrue("PING must arm role-change close deferral while tab_multi_ok lags",
                                state.isRoleChangeCloseDeferred());
                        Assert.assertFalse("CLOSE must wait for tab_multi_ok upload grace", state.hasSentClose());
                        Assert.assertFalse("SCHEMA_MISMATCH must never fire after demote",
                                state.isUnreplicableErrorSent());

                        // Subsequent data frame while deferred must be refused without wedging.
                        drive(processor, context, nf, frameAfter.length);
                        Assert.assertTrue(state.isRoleChangeCloseDeferred());
                        Assert.assertFalse(state.hasSentClose());

                        // tab_multi_ok finishes uploading: next PING flushes STATUS_DURABLE_ACK and closes cleanly.
                        okWatermark.set(Long.MAX_VALUE);
                        drive(processor, context, nf, ping2.length);
                        Assert.assertTrue("role-change CLOSE must be sent once tab_multi_ok uploads",
                                state.hasSentClose());
                        Assert.assertFalse("SCHEMA_MISMATCH must never fire", state.isUnreplicableErrorSent());
                        int durableIdx = indexOfDurableAckFrame(rawSocket.sentFrames);
                        int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                        Assert.assertTrue("STATUS_DURABLE_ACK must precede role-change CLOSE",
                                durableIdx >= 0 && closeIdx > durableIdx);
                    } finally {
                        buffers.close();
                    }
                }

                // Variant 2: tab_multi_rej already became unreplicable before demote while tab_multi_ok
                // lagged; after demote, a BINARY frame arrives before any PING.
                readOnly.set(false);
                rejCeiling.set(Long.MAX_VALUE);
                okWatermark.set(-1L);
                {
                    QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(testEngine, httpConfig);
                    byte[] frameRej = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_rej", 10L, 10_000_000L));
                    byte[] frameOk = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_ok", 20L, 20_000_000L));
                    byte[] pingPreDemote = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                    byte[] framePostDemote = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_multi_ok", 30L, 30_000_000L));
                    byte[] pingFinish = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                    byte[] wire = concat(frameRej, frameOk, pingPreDemote, framePostDemote, pingFinish);

                    PhasedNetworkFacade nf = new PhasedNetworkFacade(wire) {
                        @Override
                        public int shutdown(long fd, int how) {
                            return 0;
                        }
                    };
                    NativeSocketBuffers buffers = new NativeSocketBuffers();
                    BlockingRecordingRawSocket rawSocket = buffers.socket;
                    try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                        QwpIngressProcessorState state = setupState(httpConfig, context, testEngine);

                        drive(processor, context, nf, frameRej.length);
                        drive(processor, context, nf, frameOk.length);

                        // Mark tab_multi_rej unreplicable while still primary and tab_multi_ok lags.
                        rejCeiling.set(-1L);
                        drive(processor, context, nf, pingPreDemote.length);
                        Assert.assertTrue("test setup: unreplicable work must be observed before demote",
                                state.hasUnreplicablePendingWork());
                        Assert.assertFalse(state.isUnreplicableErrorSent());
                        Assert.assertFalse(state.isRoleChangeCloseDeferred());

                        // Now demote and immediately send a BINARY frame (no PING first).
                        readOnly.set(true);
                        drive(processor, context, nf, framePostDemote.length);
                        Assert.assertTrue("BINARY frame after demote must arm role-change close deferral instead of wedging",
                                state.isRoleChangeCloseDeferred());
                        Assert.assertFalse(state.isUnreplicableErrorSent());

                        okWatermark.set(Long.MAX_VALUE);
                        drive(processor, context, nf, pingFinish.length);
                        Assert.assertTrue(state.hasSentClose());
                        Assert.assertFalse(state.isUnreplicableErrorSent());
                        int durableIdx = indexOfDurableAckFrame(rawSocket.sentFrames);
                        int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                        Assert.assertTrue("STATUS_DURABLE_ACK must precede role-change CLOSE",
                                durableIdx >= 0 && closeIdx > durableIdx);
                    } finally {
                        buffers.close();
                    }
                }
            }
        });
    }

    /**
     * The finding's headline scenario, including the "already parked" variant:
     * a slow client's cumulative ACK blocks BEFORE the demote, so the
     * connection sits in {@code RESUME_ACK} when the role-change close
     * deferral exits with full durable coverage. {@code sendFatalClose}'s
     * {@code flushPendingAck} no-ops (both halves require READY),
     * {@code onFatalCloseBlocked} collapses to {@code RESUME_ACK_THEN_CLOSE},
     * and the resume path emits the CLOSE with no durable ack — precisely the
     * send-backpressure-at-demote-time case the deferral exists to protect.
     */
    @Test
    public void testRoleChangeCloseMustFlushFinalDurableAckWhenAckParked() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            // The demotable engine below shares the root with the static test
            // engine, which holds the table-registry lock. Pre-create the WAL
            // table through the lock holder so the QWP path only needs to
            // acquire a WAL writer, not register a new table.
            execute("create table taba (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("taba", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("taba", 200L, 2_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] preClose = closeEchoFrame();
                byte[] preCloseFlood = new byte[64 * ping.length];
                for (int i = 0; i < 64; i++) {
                    System.arraycopy(ping, 0, preCloseFlood, i * ping.length, ping.length);
                }
                byte[] preCloseSuffix = concat(preClose, preCloseFlood);
                byte[] postCloseEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, ping, preCloseSuffix, postCloseEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; the end-of-recv
                    // cumulative ACK hits a full client receive buffer and
                    // parks -- connection enters RESUME_ACK.
                    rawSocket.throwSlowToReadOnCall = 1;
                    nf.release(frame0.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (parked cumulative ACK)");
                    } catch (PeerIsSlowToReadException expected) {
                        // ACK bytes queued in the framework buffer; the
                        // dispatcher would park the connection for write.
                    }
                    Assert.assertFalse(
                            "test setup: cumulative ACK must be parked (RESUME_ACK)",
                            state.isSendReady()
                    );

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage
                    // (registry watermark still lags at -1).
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes -- every committed
                    // seqTxn is now durably uploaded. A durable ack flushed
                    // now would leave the client's replay window empty.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase D: the client's durable-ack keepalive PING is the
                    // recv-driven poll that observes upload completion. The
                    // deferral exits into sendFatalClose, which finds the
                    // send side parked and defers the CLOSE.
                    nf.release(ping.length + preCloseSuffix.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (deferred CLOSE behind parked ACK)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "test setup: CLOSE must be deferred behind the parked ACK (SEND_STATE_RESUME_ACK_THEN_CLOSE)",
                            7, state.getSendState()
                    );
                    Assert.assertEquals(
                            "test setup: the ACK_THEN_CLOSE continuation must retain the pre-CLOSE suffix",
                            preCloseSuffix.length,
                            state.getRecvBufferLen()
                    );

                    // Phase E: the client drains its receive buffer; the
                    // dispatcher fires resumeSend. The parked ACK flushes,
                    // then the deferred CLOSE goes out -- and the connection
                    // enters the close-echo wait (RFC 6455 close handshake)
                    // instead of tearing down: the final durable ack it just
                    // delivered is only provably consumed once the client's
                    // CLOSE echo arrives.
                    processor.resumeSend(context);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the deferred CLOSE",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals("resumeSend must discard the pre-CLOSE suffix", 0, state.getRecvBufferLen());

                    // Phase F: only a genuinely post-CLOSE echo completes the
                    // handshake; the buffered leading CLOSE predates the server
                    // CLOSE and must not have completed it during resumeSend.
                    completeCloseEcho(processor, context, nf, postCloseEcho.length);

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The narrow variant from the finding: the cumulative ACK blocks INSIDE
     * {@code sendFatalClose}'s own {@code flushPendingAck}, before
     * {@code trySendDurableAck} is ever reached. Requires a committed frame
     * and the close trigger in the same recv chunk (the chunk-end ACK flush
     * has not run yet), which needs no demote machinery: a protocol-violating
     * TEXT frame after a committed BINARY frame does it. Durable coverage is
     * complete the whole time, yet the resume path closes without ever
     * sending the durable ack.
     */
    @Test
    public void testFatalCloseMustFlushDurableAckWhenAckBlocksDuringClose() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabb (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabb", 100L, 1_000_000L));
                byte[] textFrame = createMaskedFrame(WebSocketOpcode.TEXT, new byte[]{'h', 'i'});
                byte[] wire = concat(frame0, textFrame);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Both frames land in one recv chunk: frame0 commits
                    // (pending cumulative ACK, chunk-end flush not yet run),
                    // then the TEXT frame routes to sendFatalClose, whose
                    // flushPendingAck attempts the cumulative ACK first --
                    // and blocks. trySendDurableAck is never reached; state
                    // collapses to RESUME_ACK_THEN_CLOSE.
                    rawSocket.throwSlowToReadOnCall = 1;
                    nf.release(wire.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (deferred CLOSE behind blocked ACK)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "test setup: CLOSE must be deferred behind the blocked ACK (SEND_STATE_RESUME_ACK_THEN_CLOSE)",
                            7, state.getSendState()
                    );

                    try {
                        processor.resumeSend(context);
                        Assert.fail("Expected ServerDisconnectException after deferred CLOSE flush");
                    } catch (ServerDisconnectException expected) {
                    }

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, 1003 /* UNSUPPORTED_DATA */);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Client-initiated CLOSE with the pre-response ACK send itself parked:
     * {@code [BINARY, CLOSE]} in one recv chunk, so {@code handleClose}'s
     * {@code flushPendingAck} attempts the cumulative ACK for the committed
     * frame and blocks. The old code swallowed the backpressure, the CLOSE
     * dispatch threw {@code ServerDisconnectException}, and
     * {@code onConnectionClosed}'s single best-effort flush gave up under the
     * same backpressure -- the client's LAST cumulative ack was lost and its
     * committed-but-unacknowledged work replayed after reconnect (duplicates
     * on tables without DEDUP UPSERT KEYS).
     * <p>
     * Fixed behaviour: the backpressure propagates with an
     * ack-then-close-response continuation armed. This test blocks twice: the
     * first resume finishes the cumulative ACK but parks the durable ACK and
     * re-arms the continuation; the second finishes the durable ACK, emits the
     * normalized close response, then disconnects.
     */
    @Test
    public void testClientCloseAckBackpressurePreservesFinalAck() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabcc (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabcc", 100L, 1_000_000L));
                // 1005 must never appear on the wire; the response must retain
                // its pre-flush normalization to NORMAL_CLOSURE (1000) across
                // both continuation states.
                byte[] clientClose = createMaskedFrame(WebSocketOpcode.CLOSE, new byte[]{0x03, (byte) 0xED});
                byte[] wire = concat(frame0, clientClose);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Both frames in one recv chunk: frame0 commits (pending
                    // cumulative ACK, chunk-end flush not yet run), then
                    // handleClose's flushPendingAck attempts the ACK -- and
                    // blocks. The backpressure must PROPAGATE so the framework
                    // parks for write; ServerDisconnectException here means
                    // the dispatch closed the connection with the client's
                    // last cumulative ack still parked.
                    rawSocket.throwSlowToReadOnCall = 1;
                    rawSocket.throwSlowToReadOnSecondCall = 2;
                    nf.release(wire.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (final ACK parked behind client CLOSE)");
                    } catch (PeerIsSlowToReadException expected) {
                        // parked for write; the ack-then-close-response
                        // continuation must now be armed
                    } catch (ServerDisconnectException e) {
                        Assert.fail("FINAL ACK LOST: the CLOSE dispatch disconnected while the client's "
                                + "last cumulative ACK was still parked under write backpressure; "
                                + "committed-but-unacknowledged work will replay after reconnect");
                    }
                    Assert.assertEquals(
                            "client CLOSE under ack backpressure must park the "
                                    + "ack-then-close-response continuation "
                                    + "(SEND_STATE_RESUME_ACK_THEN_CLOSE_RESPONSE)",
                            12, state.getSendState()
                    );

                    // The first resume completes the cumulative ACK, then the
                    // pre-close flush attempts the now-covered durable ACK.
                    // Block it to exercise reArmClientCloseResponse and state 13.
                    try {
                        processor.resumeSend(context);
                        Assert.fail("Expected PeerIsSlowToReadException (durable ACK parked on re-arm)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "second backpressure must re-arm the durable-ack-then-close-response continuation",
                            13, state.getSendState()
                    );

                    // The second resume completes the durable ACK, sends the
                    // normalized close response, and only then tears down.
                    try {
                        processor.resumeSend(context);
                        Assert.fail("Expected ServerDisconnectException after durable ack + close response");
                    } catch (ServerDisconnectException expected) {
                    }

                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("close response must be sent", closeIdx >= 0);
                    Assert.assertEquals(
                            "close response must preserve the normalized client close code",
                            1000 /* NORMAL_CLOSURE */, closeCode(rawSocket.sentFrames.getQuick(closeIdx))
                    );
                    int ackIdx = indexOfCumulativeAckFrame(rawSocket.sentFrames);
                    Assert.assertTrue(
                            "FINAL ACK LOST: no cumulative ACK precedes the close response "
                                    + "(ackFrameIndex=" + ackIdx + ", closeFrameIndex=" + closeIdx
                                    + ", framesSent=" + rawSocket.sentFrames.size() + "); the client "
                                    + "never learns its committed data was persisted and replays it "
                                    + "after reconnect",
                            ackIdx >= 0 && ackIdx < closeIdx
                    );
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, 1000 /* NORMAL_CLOSURE */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Client-close variant of
     * {@link #testFatalCloseMustFlushReplicatedAckAfterParkedLocalAck}: the
     * parked LOCAL frame arms {@code RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE},
     * whose resume runs {@code finishClientCloseResponse}. Its
     * {@code flushPendingAck} must re-collect both streams and send the
     * replicated ack before the close response.
     */
    @Test
    public void testClientCloseMustFlushReplicatedAckAfterParkedLocalAck() throws Exception {
        assertReplicatedAckFollowsParkedLocalAck(true);
    }

    /**
     * LOCAL|REPLICATED grant, fatal close deferred behind a parked
     * {@code STATUS_LOCAL_DURABLE_ACK} frame. {@code [BINARY, TEXT]} in one
     * recv chunk: the TEXT frame routes to {@code sendFatalClose}, whose
     * {@code flushPendingAck} sends the cumulative ACK and then the additive
     * LOCAL frame (the local-fsync frontier covers the commit, replicated
     * uploads still lag). The LOCAL frame blocks, so the CLOSE parks in
     * {@code RESUME_DURABLE_ACK_THEN_CLOSE}. Replicated coverage arrives while
     * parked. On resume, {@code finishDeferredFatalClose} must re-collect both
     * streams and send the final {@code STATUS_DURABLE_ACK} before the CLOSE:
     * the client advances its replay/trim watermark only on that frame, never
     * on the LOCAL one.
     */
    @Test
    public void testFatalCloseMustFlushReplicatedAckAfterParkedLocalAck() throws Exception {
        assertReplicatedAckFollowsParkedLocalAck(false);
    }

    /**
     * The deferral can also exit while a PONG (or error response) is parked:
     * {@code onFatalCloseBlocked} collapses those states to
     * {@code RESUME_CLOSE}, whose resume branch assumes the parked bytes ARE
     * the CLOSE frame. They are pong bytes — so the deferred CLOSE is never
     * written (the client sees a bare FIN with no close code) and the final
     * durable ack is dropped with it. Same stale-watermark consequence as the
     * other two tests, plus a missing protocol-level close signal.
     */
    @Test
    public void testRoleChangeCloseMustSendCloseAndDurableAckWhenPongParked() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabc (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabc", 100L, 1_000_000L));
                byte[] ping1 = createMaskedFrame(WebSocketOpcode.PING, new byte[]{1});
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabc", 200L, 2_000_000L));
                byte[] ping2 = createMaskedFrame(WebSocketOpcode.PING, new byte[]{2});
                byte[] preClose = closeEchoFrame();
                byte[] preCloseFlood = new byte[64 * ping2.length];
                for (int i = 0; i < 64; i++) {
                    System.arraycopy(ping2, 0, preCloseFlood, i * ping2.length, ping2.length);
                }
                byte[] preCloseSuffix = concat(preClose, preCloseFlood);
                byte[] postCloseEcho = closeEchoFrame();
                byte[] wire = concat(frame0, ping1, frame1, ping2, preCloseSuffix, postCloseEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; the cumulative ACK
                    // (send #1) goes out cleanly. No durable progress yet:
                    // uploads lag, so no durable ack is emitted either.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: keepalive PING; the PONG (send #2) parks
                    // mid-write under send backpressure.
                    rawSocket.throwSlowToReadOnCall = 2;
                    nf.release(ping1.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (parked PONG)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertFalse("test setup: PONG must be parked", state.isSendReady());

                    // Phase C: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase D: the demote drain completes.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase E: the next keepalive PING observes coverage; the
                    // deferral exits into sendFatalClose behind the parked PONG.
                    nf.release(ping2.length + preCloseSuffix.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (deferred CLOSE behind parked PONG)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "test setup: CLOSE must be deferred behind the parked PONG (SEND_STATE_RESUME_DRAIN_THEN_CLOSE)",
                            10,
                            state.getSendState()
                    );
                    Assert.assertEquals(
                            "test setup: the DRAIN_THEN_CLOSE continuation must retain the pre-CLOSE suffix",
                            preCloseSuffix.length,
                            state.getRecvBufferLen()
                    );

                    // Phase F: the client drains its receive buffer; the
                    // dispatcher fires resumeSend to finish the close. The
                    // CLOSE goes out and the connection enters the close-echo
                    // wait; the client's echo completes the handshake.
                    processor.resumeSend(context);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the deferred CLOSE",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals("resumeSend must discard the pre-CLOSE suffix", 0, state.getRecvBufferLen());
                    completeCloseEcho(processor, context, nf, postCloseEcho.length);

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Grace-expiry diagnostics, PING re-entry: {@code handlePing} completes a
     * deferred role-change close through an inline copy of the completion
     * predicate and skips the "role-change close upload grace expired"
     * LOG.error that the equivalent exit in
     * {@code roleChangeCloseWithUploadGrace} emits. PING is the designated
     * recv-driven re-entry poll for a quiesced client (data frames are refused
     * by the deferral gate), so the one close the operator must see -- the
     * grace budget exhausting while committed work is still not durably
     * uploaded, exposing the client to replay duplicates -- happens silently.
     * <p>
     * Invariant (fix-agnostic): a grace-expired close with un-acked durable
     * work logs the grace-expired diagnostic no matter which re-entry point
     * observes the expiry.
     */
    @Test
    public void testGraceExpiredPingCloseMustLogAbandonedDurableWork() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L); // uploads lag for the whole test
            final AtomicInteger registryLookups = new AtomicInteger();
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabd (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark, registryLookups)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabd", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabd", 200L, 2_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, ping);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; the chunk-end
                    // cumulative ACK drains cleanly (send side stays READY).
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage
                    // (registry watermark lags at -1).
                    int lookupsBeforeDeferral = registryLookups.get();
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );
                    Assert.assertEquals(
                            "first-entry coverage and progress must share one registry traversal",
                            1,
                            registryLookups.get() - lookupsBeforeDeferral
                    );

                    // Phase C: uploads STALL past the grace budget; committed
                    // work is still not durably uploaded.
                    nowMicros[0] += QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS;
                    Assert.assertTrue(
                            "test setup: grace budget must be exhausted",
                            state.isRoleChangeCloseGraceExpired()
                    );
                    Assert.assertFalse(
                            "test setup: durable work must NOT be fully uploaded",
                            state.isDurableWorkFullyCovered(demotableEngine.getDurableAckRegistry())
                    );
                    int lookupsBeforeCompletion = registryLookups.get();

                    // Phase D: the keepalive PING -- the designated deferral
                    // re-entry poll -- observes the expiry; the close proceeds
                    // abandoning un-acked durable work.
                    capture.start();
                    try {
                        nf.release(ping.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException (grace-expired close)");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: grace-expired PING close done");
                    } finally {
                        capture.stop();
                    }
                    Assert.assertEquals(
                            "one send-ready completion event must use one fused durable-progress and coverage scan",
                            1,
                            registryLookups.get() - lookupsBeforeCompletion
                    );

                    // Behavioural lock (green before and after the fix): the
                    // close still carries the reconnect-eligible NORMAL_CLOSURE code.
                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("CLOSE frame must be sent", closeIdx >= 0);
                    Assert.assertEquals(
                            "CLOSE frame must carry the reconnect-eligible close code",
                            WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */, closeCode(rawSocket.sentFrames.getQuick(closeIdx))
                    );

                    // RED until fixed: handlePing's inline completion
                    // predicate closes without emitting the diagnostic that
                    // roleChangeCloseWithUploadGrace emits on the same exit.
                    capture.assertLogged("role-change close upload grace expired");
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Eligibility TOCTOU on the grace-expired path. {@code sendFatalClose}
     * flushes the final durable ack (T1) against a registry that still lags,
     * sends the CLOSE, then {@code beginCloseEchoWaitIfEligible} decides the
     * echo wait (T2). The demote drain advances the registry concurrently, so
     * an upload can land in the (T1, T2] window. Pre-fix, T2 re-read the live
     * registry: the late advance made it arm the echo wait with the pending
     * durable maps still non-empty (T1 could not prune them), which both held
     * a 5s wait open on the path the design tears down immediately AND left a
     * STATUS_DURABLE_ACK frame primed to slip behind our CLOSE via the next
     * recv-driven flush (RFC 6455: nothing may follow the CLOSE).
     * <p>
     * The fix decides eligibility from local pending state
     * ({@code hasPendingDurableWork}), never a fresh registry read, so the
     * concurrent advance cannot change the decision: pending maps non-empty at
     * T2 means immediate teardown.
     * <p>
     * The race is reproduced deterministically by flipping the registry
     * watermark to fully-covered exactly when the recording socket observes
     * the CLOSE send -- which is emitted between T1 and T2. Pre-fix this arms
     * the wait (no {@code ServerDisconnectException}, {@code isAwaitingCloseEcho}
     * true); post-fix the connection tears down and the CLOSE stays final.
     */
    @Test
    public void testGraceExpiredEligibilityIgnoresRacingRegistryAdvance() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            // Lags through T1; the recording socket flips it to MAX when it
            // sees the CLOSE send, i.e. inside the (T1, T2] window.
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabp (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabp", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabp", 200L, 2_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, ping);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                // Arm the deterministic (T1, T2] registry advance.
                rawSocket.flipWatermarkToMaxOnCloseSend = durableWatermark;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );
                    Assert.assertTrue(
                            "test setup: durable work must be pending (uploads lag)",
                            state.hasPendingDurableWork()
                    );

                    // Phase C: uploads stall past the grace budget; committed
                    // work is still not durably uploaded (watermark lags).
                    nowMicros[0] += QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS;
                    Assert.assertTrue(
                            "test setup: grace budget must be exhausted",
                            state.isRoleChangeCloseGraceExpired()
                    );

                    // Phase D: the keepalive PING drives the grace-expired
                    // close. sendFatalClose flushes at T1 (watermark still
                    // lags -> nothing to ack, maps stay non-empty), sends the
                    // CLOSE (the socket flips the watermark to MAX here), then
                    // reaches T2. The fix must decide eligibility from the
                    // still-non-empty maps, NOT the now-advanced registry, and
                    // tear down immediately.
                    capture.start();
                    try {
                        nf.release(ping.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException; a racing registry advance must NOT arm the echo wait");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: grace-expired eligibility race done");
                    } finally {
                        capture.stop();
                    }

                    Assert.assertFalse(
                            "the racing registry advance must NOT arm the close-echo wait",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "test integrity: the registry advance must have actually landed in the (T1, T2] window",
                            Long.MAX_VALUE, durableWatermark.get()
                    );
                    // The core invariant: no STATUS_DURABLE_ACK frame slipped
                    // behind the CLOSE.
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("CLOSE frame must be sent", closeIdx >= 0);
                    Assert.assertEquals(
                            "CLOSE frame must carry the reconnect-eligible close code",
                            WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */, closeCode(rawSocket.sentFrames.getQuick(closeIdx))
                    );
                    // The alarm fires at T1 (watermark still lagging), before
                    // the CLOSE-triggered flip -- the operator still sees the
                    // one close they must see.
                    capture.assertLogged("role-change close upload grace expired");
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Grace-expiry diagnostics, false alarm: {@code roleChangeCloseWithUploadGrace}
     * raises "closing with un-acked durable work, client replay may duplicate"
     * purely on grace expiry, without consulting
     * {@code isDurableWorkFullyCovered}. A slow-but-clean close -- uploads
     * catching up AFTER the deadline but BEFORE the next re-entry -- leaves an
     * empty replay window (the final durable ack precedes the CLOSE, locked
     * below), yet still fires the duplicate-risk alarm.
     * <p>
     * Invariant (fix-agnostic): a grace-expired close whose durable work is
     * fully uploaded must NOT claim un-acked durable work.
     */
    @Test
    public void testGraceExpiredCleanCloseMustNotRaiseFalseDuplicateAlarm() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabe (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabe", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabe", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabe", 300L, 3_000_000L));
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, frame2, closeEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the slow-but-clean close. Uploads catch up,
                    // but only after the grace deadline has passed.
                    durableWatermark.set(Long.MAX_VALUE);
                    nowMicros[0] += QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS;
                    Assert.assertTrue(
                            "test setup: grace budget must be exhausted",
                            state.isRoleChangeCloseGraceExpired()
                    );
                    Assert.assertTrue(
                            "test setup: durable work must be fully uploaded",
                            state.isDurableWorkFullyCovered(demotableEngine.getDurableAckRegistry())
                    );

                    // Phase D: a data frame re-enters through the deferral
                    // gate into roleChangeCloseWithUploadGrace; the close
                    // proceeds with an empty replay window.
                    capture.start();
                    try {
                        // The clean close enters the close-echo wait (coverage
                        // is complete, so the final durable ack is worth
                        // confirming); the client's echo completes it.
                        drive(processor, context, nf, frame2.length);
                        Assert.assertTrue(
                                "connection must await the client's close echo after the clean close",
                                state.isAwaitingCloseEcho()
                        );
                        completeCloseEcho(processor, context, nf, closeEcho.length);
                        drainLogQueue(capture, "sentinel: grace-expired clean close done");
                    } finally {
                        capture.stop();
                    }

                    // Behavioural lock (green before and after the fix): the
                    // close is clean -- final durable ack precedes the
                    // reconnect-eligible CLOSE, replay window empty.
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);

                    // RED until fixed: the grace-expired branch claims
                    // un-acked durable work without checking upload coverage.
                    capture.assertNotLogged("closing with un-acked durable work");
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Completion via the DATA-FRAME re-entry on coverage alone, strictly
     * WITHIN the grace budget. {@code isRoleChangeCloseCompletable} is a
     * disjunction -- durable coverage reached OR grace expired -- and every
     * other deferral-exit test in this class either completes via the PING
     * re-entry or crosses the grace deadline first (so the expiry disjunct
     * is also true when the close fires). This test isolates the remaining
     * exit: the injected clock NEVER moves off zero, so the ONLY way the
     * close can complete is the coverage disjunct, observed by the
     * gate-refused data frame in {@code handleBinaryMessage}'s deferral
     * branch.
     * <p>
     * Pins, fix-shape-agnostic:
     * <ul>
     *   <li>the deferral exits promptly on coverage -- a regression that
     *       quietly rewires completion to grace expiry alone (a full grace
     *       stall for every well-behaved client on every demote) goes red
     *       here and nowhere else;</li>
     *   <li>the final durable ack precedes the reconnect-eligible CLOSE on
     *       this exit too (the exactly-once handshake);</li>
     *   <li>the data frame that triggers the completion is refused, not
     *       committed -- INVARIANT B's engine-untouched deferral window;</li>
     *   <li>a within-grace close must not raise the grace-expired operator
     *       alarm.</li>
     * </ul>
     */
    @Test
    public void testDataFrameReEntryCompletesCloseWithinGraceOnCoverageAlone() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabf (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabf", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabf", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabf", 300L, 3_000_000L));
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, frame2, closeEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage
                    // (registry watermark lags at -1).
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes WELL within the
                    // grace budget -- the clock never moves off zero, so the
                    // expiry disjunct stays false for the whole test.
                    durableWatermark.set(Long.MAX_VALUE);
                    Assert.assertFalse(
                            "test setup: grace budget must NOT be exhausted -- this test isolates the coverage disjunct",
                            state.isRoleChangeCloseGraceExpired()
                    );
                    Assert.assertTrue(
                            "test setup: durable work must be fully uploaded",
                            state.isDurableWorkFullyCovered(demotableEngine.getDurableAckRegistry())
                    );

                    // Phase D: the writer is NOT quiesced -- the next data
                    // frame hits the deferral gate, which must refuse it AND
                    // observe coverage, completing the close on the spot.
                    capture.start();
                    try {
                        // The coverage-complete close enters the close-echo
                        // wait; the client's echo completes the handshake.
                        drive(processor, context, nf, frame2.length);
                        Assert.assertTrue(
                                "connection must await the client's close echo after the coverage-complete close",
                                state.isAwaitingCloseEcho()
                        );
                        completeCloseEcho(processor, context, nf, closeEcho.length);
                        drainLogQueue(capture, "sentinel: within-grace data-frame close done");
                    } finally {
                        capture.stop();
                    }

                    // The exactly-once handshake holds on this exit: the
                    // final durable ack precedes the reconnect-eligible CLOSE.
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);

                    // A within-grace close is clean by construction: the
                    // grace-expired operator alarm must not fire.
                    capture.assertNotLogged("role-change close upload grace expired");

                    // INVARIANT B: the data frame that completed the close
                    // was refused -- only seq=0's row may exist. A second row
                    // here means the deferral gate let a frame commit while
                    // its sequence was simultaneously marked unresolved for
                    // the ack clamp -- the double-accounting the gate exists
                    // to prevent. (The gate is engine-role-agnostic by then,
                    // so flip the read-only flag back for the WAL apply.)
                    readOnly.set(false);
                    drainWalQueue(demotableEngine);
                    try (TableReader reader = demotableEngine.getReader("tabf")) {
                        Assert.assertEquals(
                                "data frame refused during the deferral must not commit",
                                1, reader.size()
                        );
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Every role-change close that does NOT enter the close-echo wait must
     * still take the post-CLOSE read-drain, exactly like any other fatal
     * close. Two disjoint populations reach this teardown, and both are
     * covered here:
     * <ul>
     *   <li>{@code durableAck=false} -- the connection never opted in. In OSS
     *       that is EVERY connection ({@code DefaultDurableAckRegistry
     *       .isEnabled()} is false); in Enterprise, every producer that did not
     *       send the opt-in header. Its CLOSE carries the cumulative ack, the
     *       client's only store-and-forward trim signal.</li>
     *   <li>{@code durableAck=true} with the upload grace expired -- the
     *       connection that already logged "client replay may duplicate". Its
     *       CLOSE still carries a PARTIAL durable ack that trims part of the
     *       replay window, so it has the most to lose from an RST, not the
     *       least.</li>
     * </ul>
     * Skipping the drain closes the fd while a demoted primary's producer is
     * still streaming -- the demote-time norm -- so its in-flight frames sit
     * unread in our receive queue and the close turns abortive (RST),
     * destroying the client's unread [ack][CLOSE] tail. The client's trim
     * watermark then never advances and it replays its whole corpus to the
     * promoted replica: duplicates on tables without DEDUP UPSERT KEYS.
     * <p>
     * NOTE: this test needs {@link ShutdownableNetworkFacade}. With the plain
     * facade both teardowns raise {@code ServerDisconnectException} on the
     * synthetic fd and the assertion below cannot fail.
     */
    @Test
    public void testNonDurableAckRoleChangeCloseMustStillDrain() throws Exception {
        assertRoleChangeCloseEntersReadDrain(false);
    }

    /**
     * The grace-expired half of
     * {@link #testNonDurableAckRoleChangeCloseMustStillDrain}: the close that
     * already logged "client replay may duplicate" still carries a partial
     * durable ack, so it has the most to lose from an abortive close.
     */
    @Test
    public void testGraceExpiredRoleChangeCloseMustStillDrain() throws Exception {
        assertRoleChangeCloseEntersReadDrain(true);
    }

    private void assertReplicatedAckFollowsParkedLocalAck(boolean isClientClose) throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            // The local-fsync frontier covers the commit; replicated uploads lag.
            final AtomicLong replicatedWatermark = new AtomicLong(-1L);
            final AtomicLong localWatermark = new AtomicLong(Long.MAX_VALUE);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            final String tableName = isClientClose ? "tab_local_client_close" : "tab_local_fatal_close";

            execute("CREATE TABLE " + tableName + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            try (CairoEngine engine = newEngineWithRegistry(readOnly, replicatedWatermark, null, localWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage(tableName, 100L, 1_000_000L));
                byte[] closeTrigger = isClientClose
                        ? createMaskedFrame(WebSocketOpcode.CLOSE, new byte[]{0x03, (byte) 0xE8})
                        : createMaskedFrame(WebSocketOpcode.TEXT, new byte[]{'h', 'i'});
                byte[] wire = concat(frame0, closeTrigger);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, buffers.recvBuffer, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, engine);
                    state.setDurableAckTiers(DurabilityTier.LOCAL | DurabilityTier.REPLICATED);

                    // Send call 1 is the cumulative ACK, call 2 the LOCAL frame.
                    rawSocket.throwSlowToReadOnCall = 2;
                    nf.release(wire.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (close deferred behind the parked LOCAL frame)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "test setup: the close must be deferred behind the parked durable-ack frame",
                            isClientClose ? 13 /* RESUME_DURABLE_ACK_THEN_CLOSE_RESPONSE */ : 8 /* RESUME_DURABLE_ACK_THEN_CLOSE */,
                            state.getSendState()
                    );
                    ObjList<byte[]> frames = rawSocket.sentFrames;
                    Assert.assertEquals(
                            "test setup: the parked frame must be the LOCAL durable ack",
                            frames.size() - 1, indexOfLocalDurableAckFrame(frames)
                    );
                    Assert.assertEquals(
                            "test setup: no replicated ack may be sent before replicated coverage exists",
                            -1, indexOfDurableAckFrame(frames)
                    );

                    replicatedWatermark.set(Long.MAX_VALUE);
                    try {
                        processor.resumeSend(context);
                        Assert.fail("Expected ServerDisconnectException after the deferred close");
                    } catch (ServerDisconnectException expected) {
                    }

                    assertFinalDurableAckPrecedesClose(frames, isClientClose ? 1000 /* NORMAL_CLOSURE */ : 1003 /* UNSUPPORTED_DATA */);
                    Assert.assertTrue(
                            "the LOCAL durable ack must precede the replicated durable ack",
                            indexOfLocalDurableAckFrame(frames) < indexOfDurableAckFrame(frames)
                    );
                    assertCloseIsFinalFrame(frames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * @param durableAck when true, drives the grace-expired durable-ack close;
     *                   when false, the never-opted-in close
     */
    private void assertRoleChangeCloseEntersReadDrain(boolean durableAck) throws Exception {
        final String table = durableAck ? "tabdr1" : "tabdr0";
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table " + table + " (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage(table, 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage(table, 200L, 2_000_000L));
                // Deferral completion is recv-driven: the durable-ack variant
                // needs one more inbound event after the grace expires.
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage(table, 300L, 3_000_000L));
                byte[] wire = concat(frame0, frame1, frame2);

                PhasedNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);
                    state.setDurableAckEnabled(durableAck);

                    // Phase A: PRIMARY. seq=0 commits.
                    drive(processor, context, nf, frame0.length);

                    // Phase B: in-place demote. For the durable-ack variant the
                    // registry watermark lags, so the close defers; jumping the
                    // clock past the grace budget makes the next re-entry take
                    // the grace-expired exit. For the non-durable-ack variant
                    // the close completes on the first rejected frame.
                    readOnly.set(true);
                    boolean disconnected = false;
                    nf.release(frame1.length);
                    try {
                        processor.resumeRecv(context);
                    } catch (ServerDisconnectException e) {
                        disconnected = true;
                    } catch (PeerIsSlowToWriteException e) {
                        // all released bytes consumed; dispatcher would re-arm for read
                    }

                    if (durableAck) {
                        Assert.assertTrue(
                                "test setup: the durable-ack close must defer awaiting upload coverage",
                                state.isRoleChangeCloseDeferred()
                        );
                        Assert.assertFalse("test setup: no CLOSE before the deferral completes", disconnected);
                        // Grace expires with the registry still lagging: the
                        // "client replay may duplicate" exit.
                        nowMicros[0] += QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS + 1;
                        Assert.assertTrue("test setup: grace must be expired", state.isRoleChangeCloseGraceExpired());
                        nf.release(frame2.length);
                        try {
                            processor.resumeRecv(context);
                        } catch (ServerDisconnectException e) {
                            disconnected = true;
                        } catch (PeerIsSlowToWriteException e) {
                            // parked for read
                        }
                    }

                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("test setup: a role-change CLOSE must be on the wire", closeIdx >= 0);
                    Assert.assertEquals(
                            "test setup: the close must be the reconnect-eligible role-change close",
                            WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */,
                            closeCode(rawSocket.sentFrames.getQuick(closeIdx))
                    );
                    Assert.assertFalse(
                            "test setup: this close must not be echo-eligible",
                            state.isAwaitingCloseEcho()
                    );

                    Assert.assertTrue(
                            "ABORTIVE CLOSE: the role-change CLOSE was sent but the connection did not enter the"
                                    + " post-CLOSE read-drain (durableAck=" + durableAck + "). A demoted primary's"
                                    + " producer is still streaming, so its in-flight frames stay unread in our"
                                    + " receive queue and the fd close emits RST, destroying the client's unread"
                                    + " [ack][CLOSE] tail -- its trim watermark never advances and it replays its"
                                    + " whole corpus to the promoted replica",
                            state.isCloseDraining()
                    );
                    Assert.assertFalse(
                            "the drain must park the connection, not disconnect it on the spot",
                            disconnected
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Mirror of
     * {@link #testCloseEchoWaitDiscardsProtocolViolatingFramesWithoutSecondClose},
     * for the window BEFORE the CLOSE rather than after it: a protocol
     * violation that lands while the role-change close is merely DEFERRED must
     * close as its own protocol error, with none of the role-change close's
     * semantics.
     * <p>
     * The deferral gate ({@code handleBinaryMessage}) only guards BINARY data
     * frames. A TEXT, CONTINUATION, fragmented or oversized frame arriving in
     * the up-to-10s upload grace window routes straight to
     * {@code sendFatalClose} with its own code -- here PROTOCOL_ERROR from a
     * fragmenting intermediary, the case {@code rejectFragmentedFrame}'s own
     * diagnostic anticipates. If the role-change mark were set when the
     * deferral armed rather than when the role-change CLOSE frame is emitted, it
     * would still be true here (it survives every per-message clear, resetting
     * only on disconnect) and this unrelated close would inherit the
     * exactly-once machinery it never earned:
     * <ul>
     *   <li>{@code beginCloseEchoWaitIfEligible} would arm the five-second
     *       echo wait on a 1002 close, so a protocol-error teardown would be
     *       reported as a completed role-change handshake and would linger for
     *       the five-second wait on a connection with no data-loss risk
     *       whatsoever;</li>
     *   <li>with pending durable work instead, {@code finishServerFatalClose}
     *       would take the role-change prompt-teardown branch and skip the
     *       fatal-close drain that keeps the fd close from turning abortive.</li>
     * </ul>
     * Pins the boundary fix-shape-agnostically: during the deferral the
     * connection is NOT yet a role-change close, and an unrelated fatal close
     * must take the ordinary drain path with its own close code.
     */
    @Test
    public void testDeferralWindowFatalCloseMustNotInheritRoleChangeSemantics() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabg (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 200L, 2_000_000L));
                // One data frame as a fragmenting proxy delivers it: a FIN=0
                // BINARY leader. It never reaches the deferral gate -- the FIN
                // check precedes it -- so it routes to rejectFragmentedFrame.
                byte[] fragLeader = createMaskedFragmentFrame(WebSocketOpcode.BINARY, new byte[]{1, 2, 3});
                byte[] wire = concat(frame0, frame1, fragLeader);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close defers awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );
                    Assert.assertEquals(
                            "test setup: the deferral must not have put a CLOSE on the wire",
                            -1, indexOfCloseFrame(rawSocket.sentFrames)
                    );

                    // A deferral is a PROMISE of a role-change close, not one:
                    // no role-change CLOSE frame exists yet, and the clock never
                    // moves off zero, so this window stays open for the whole
                    // grace budget. Nothing in it may be treated as a
                    // role-change close.
                    Assert.assertFalse(
                            "the role-change close mark must not be set while the close is only deferred:"
                                    + " it survives every per-message clear (reset only on disconnect), so an early"
                                    + " set leaks role-change semantics across the whole upload grace window --"
                                    + " onto any unrelated fatal close that lands in it",
                            state.isRoleChangeCloseInitiated()
                    );

                    // Phase C: the uploader catches up inside the grace
                    // window, so durable coverage is complete -- exactly the
                    // condition that makes the echo wait eligible IF the
                    // connection is a role-change close. It is not.
                    durableWatermark.set(Long.MAX_VALUE);
                    Assert.assertFalse(
                            "test setup: grace budget must NOT be exhausted -- the deferral is still live",
                            state.isRoleChangeCloseGraceExpired()
                    );

                    // Phase D: a fragmenting intermediary splits the next data
                    // frame. This is a protocol error, not a role change: it
                    // must close with PROTOCOL_ERROR and take the ordinary
                    // fatal-close teardown.
                    capture.start();
                    try {
                        nf.release(fragLeader.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail(
                                    "the protocol-error close must tear the connection down, not linger in a"
                                            + " close-echo wait it can never complete"
                            );
                        } catch (ServerDisconnectException expected) {
                            // the general fatal-close path: half-close, then drain
                        }
                        drainLogQueue(capture, "sentinel: deferral-window protocol error closed");

                        capture.assertNotLogged("role-change CLOSE sent, awaiting client close echo");
                        capture.assertNotLogged("client CLOSE crossed role-change CLOSE");
                    } finally {
                        capture.stop();
                    }

                    int closeIdx = indexOfCloseFrame(rawSocket.sentFrames);
                    Assert.assertTrue("the protocol violation must emit a CLOSE", closeIdx >= 0);
                    Assert.assertEquals(
                            "the CLOSE must carry the protocol error's own code, not the role-change code",
                            WebSocketCloseCode.PROTOCOL_ERROR /* 1002 */,
                            closeCode(rawSocket.sentFrames.getQuick(closeIdx))
                    );
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                    Assert.assertFalse(
                            "a protocol-error close must not enter the role-change close-echo wait: it"
                                    + " delivers no final durable ack, so the wait would report a completed"
                                    + " role-change handshake that never happened, or linger five seconds"
                                    + " on a dead connection",
                            state.isAwaitingCloseEcho()
                    );

                    // INVARIANT B still holds: nothing after seq=0 committed.
                    readOnly.set(false);
                    drainWalQueue(demotableEngine);
                    try (TableReader reader = demotableEngine.getReader("tabg")) {
                        Assert.assertEquals(
                                "frames refused during the deferral must not commit",
                                1, reader.size()
                        );
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Echo-eligibility gap: the exactly-once guard must depend on WHAT the
     * close delivers, not on WHETHER the close was ever deferred. Here the
     * uploader catches up in the gap between the last committed batch and
     * the demote's first gate-rejected frame, so
     * {@code roleChangeCloseWithUploadGrace} finds coverage already complete
     * and never arms the deferral. The final durable ack still goes out only
     * now -- durable acks are recv-driven, so no send opportunity existed
     * between the registry advance and the rejected frame -- and
     * {@code sendFatalClose} emits [durable ack][CLOSE] exactly like the
     * deferred path. Skipping the echo wait
     * ({@code beginCloseEchoWaitIfEligible} requires
     * {@code isRoleChangeCloseDeferred}) tears the fd down against a client
     * that is still streaming: unread in-flight frames make the close
     * abortive (RST) and destroy the client's unread [durable ack][CLOSE]
     * tail -- full-corpus replay, duplicates on tables without DEDUP UPSERT
     * KEYS. Same delivery contract, same wait: upload completion a moment
     * before the first rejection must not be weaker than a moment after.
     */
    @Test
    public void testCloseEchoWaitMustArmWhenCoverageCompletesBeforeFirstRejectedFrame() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabq (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabq", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabq", 200L, 2_000_000L));
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, closeEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; the cumulative ACK
                    // drains, but the durable ack stays pending -- the
                    // registry watermark still lags at -1.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());
                    Assert.assertTrue(
                            "test setup: seq=0's durable ack must still be pending",
                            state.hasPendingDurableWork()
                    );

                    // Phase B: the uploader catches up BEFORE the demote's
                    // first rejected frame. Durable acks are recv-driven, so
                    // the client has still not seen the durable ack when the
                    // next frame arrives.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase C: in-place demote. seq=1 is gate-rejected;
                    // coverage is already complete, so the close completes
                    // immediately: sendFatalClose flushes the FIRST durable
                    // ack, then the CLOSE. Delivery of that ack is only
                    // provable via the close-echo handshake -- the connection
                    // must enter the echo wait exactly as the deferred path
                    // does, not tear down.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo: the durable ack sent just before"
                                    + " the CLOSE is unconfirmed, whether or not the close was ever deferred",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase D: the client's CLOSE echo completes the handshake.
                    completeCloseEcho(processor, context, nf, closeEcho.length);

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Arming the echo wait must half-close the write side, exactly like every
     * other close path in this processor ({@code gracefulCloseAndDrain},
     * {@code gracefulCloseAndDisconnect}) and like the single pre-echo-wait
     * teardown this branch replaced.
     * <p>
     * The half-close is the ONLY signal the peer gets that our CLOSE is final.
     * The echo grace budget ({@code CLOSE_ECHO_WAIT_GRACE_MICROS}) is polled
     * exclusively on inbound recv re-entry, so a peer that reads our CLOSE and
     * then simply stops talking -- no echo, no data, no PING -- generates no
     * further event and the budget is never evaluated again: the connection
     * (fd, dispatcher slot, recv/send buffers, the state's native buffer and,
     * critically, every WAL writer pinned by {@code tudCache} until
     * {@code onDisconnected}) is held until the transport idle reaper fires at
     * {@code http.net.connection.timeout} (default 300_000 ms). At a mass
     * demote every ingress connection enters this state at once. FIN turns
     * that silence into an event: a conformant peer answers EOF with its own
     * close, and the wait ends on the next dispatch.
     * <p>
     * Phase C also pins the ORDER: the half-close must follow the CLOSE
     * frame's send. FIN ahead of it makes the CLOSE write fail with EPIPE on a
     * real socket, so the peer would read neither the role-change close code nor the
     * final durable ack -- and no fixture would notice, because every one of
     * them writes through {@code BlockingRecordingRawSocket}, which never
     * touches a socket.
     * <p>
     * Phase D pins that FIN response path, and pins that the FIN-detected
     * teardown adds no second half-close. That is a claim about THIS path only:
     * the peer's FIN bare-throws {@code ServerDisconnectException} out of
     * {@code resumeRecv}, so it cannot reach a shutdown. A wait that the
     * client's CLOSE ends instead routes through
     * {@code gracefulCloseAndDisconnect}, whose unconditional half-close
     * legitimately repeats on the already half-closed socket -- see
     * {@link #testCloseEchoWaitDiscardsInboundAndCompletesOnEcho}, which
     * asserts that second shutdown.
     */
    @Test
    public void testCloseEchoWaitArmingHalfClosesWriteSide() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabhc (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabhc", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabhc", 200L, 2_000_000L));
                byte[] wire = concat(frame0, frame1);

                // ShutdownableNetworkFacade, not the plain one: the assertions
                // below observe shutdown(SHUT_WR), which the plain facade would
                // fail on the synthetic fd.
                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                // Order the two observables against each other: the facade
                // snapshots the outbound frame log at the first SHUT_WR.
                nf.observeSends(rawSocket);
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits and the uploader catches
                    // up, so the demote's first rejected frame finds coverage
                    // complete and the close completes on its first attempt.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase B: in-place demote. seq=1 is gate-rejected;
                    // sendFatalClose flushes the final durable ack, emits the
                    // role-change CLOSE, and arms the echo wait.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase C: the observable that bounds the wait.
                    Assert.assertEquals(
                            "UNBOUNDED HOLD: arming the close-echo wait must half-close the write side. Without"
                                    + " FIN a peer that stops talking after our CLOSE never generates another recv"
                                    + " event, the grace budget is never polled again, and the fd, buffers and"
                                    + " tudCache WAL writers are pinned until the transport idle reaper fires"
                                    + " (http.net.connection.timeout, default 300s) instead of ~5s",
                            1, nf.shutdownWriteCalls()
                    );
                    // ... and it must come AFTER the CLOSE frame has left. On a
                    // real socket a half-close first makes the CLOSE send fail
                    // with EPIPE; here every send goes to a recording double,
                    // so only this ordering assertion can catch a reordering.
                    Assert.assertEquals(
                            "TRUNCATED CLOSE: the arming half-close must follow the CLOSE frame's send. Reversed,"
                                    + " the CLOSE write fails with EPIPE on a real socket and the peer reads neither"
                                    + " the role-change close code nor the final durable ack this wait exists to deliver",
                            WebSocketOpcode.CLOSE, nf.lastSentOpcodeAtFirstShutdownWrite()
                    );
                    Assert.assertEquals(
                            "TRUNCATED CLOSE: every frame of the [final durable ack][CLOSE] tail must be on the"
                                    + " wire before FIN",
                            rawSocket.sentFrames.size(), nf.sentFramesAtFirstShutdownWrite()
                    );

                    // Phase D: the peer never echoes; it answers our EOF with
                    // its own close. The FIN is an inbound event, so the next
                    // dispatch tears the connection down at once -- and, on
                    // THIS path, issues no second half-close: resumeRecv
                    // bare-throws on the peer's FIN and never reaches a
                    // teardown helper. The echo path legitimately costs a
                    // second, repeated shutdown (see
                    // testCloseEchoWaitDiscardsInboundAndCompletesOnEcho).
                    nf.closePeer();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException on the peer's FIN");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertEquals(
                            "the FIN-detected teardown must not add a second write-side half-close",
                            1, nf.shutdownWriteCalls()
                    );

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * A teardown taken while the arming half-close is still DEFERRED behind a
     * pending TLS write half-closes anyway -- the documented trade, pinned here
     * so a future change cannot flip it silently.
     * <p>
     * {@code halfCloseWriteSide} declines the FIN while the socket still owes
     * the peer ciphertext of the CLOSE record, because the later {@code tlsIO}
     * flush would fail with EPIPE and truncate the very record the wait exists
     * to deliver. {@code gracefulCloseAndDisconnect} shuts the write side down
     * unconditionally, so a crossed client CLOSE arriving with the deferral
     * still outstanding performs exactly the truncation arming refused.
     * <p>
     * That is the intended trade, and the difference is that this path is
     * terminal: the fd close that follows discards the socket's unflushed
     * userspace ciphertext regardless, so the peer reads a truncated TLS stream
     * with or without the FIN, and FIN is what keeps the close from turning
     * abortive over the concurrent writer's unread bytes. The crossed-close
     * branch has already reported the final durable ack as unconfirmed, and
     * before the half-close existed it RST the peer outright. Expiry
     * ({@code checkCloseEchoWaitExpiry}) reaches the same helper on the same
     * terms.
     */
    @Test
    public void testCloseEchoWaitCrossedCloseTearsDownWithHalfCloseDeferralOutstanding() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabtdt (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtdt", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtdt", 200L, 2_000_000L));
                // the client's VOLUNTARY close, kernel-queued before our
                // role-change CLOSE went out: it crosses ours on the wire and
                // carries no delivery proof
                byte[] crossedClientClose = clientCloseFrame();
                byte[] wire = concat(frame0, frame1, crossedClientClose);

                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE, true)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);
                    PendingTlsWriteSocket socket = context.pendingTlsWriteSocket();

                    // Phase A: PRIMARY. seq=0 commits and the uploader catches up.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase B: the CLOSE record's ciphertext tail is still
                    // inside the TLS socket when the demote's rejected frame
                    // arms the wait, so the half-close defers.
                    socket.setPendingTlsWrite(true);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertTrue(
                            "test setup: the arming half-close must be deferred behind the pending TLS write",
                            state.hasPendingCloseEchoHalfClose()
                    );
                    Assert.assertEquals(
                            "test setup: arming must not half-close while the ciphertext tail is pending",
                            0, nf.shutdownWriteCalls()
                    );

                    // Phase C: the tail is STILL pending when the crossed
                    // client CLOSE surfaces. The teardown half-closes anyway --
                    // it is terminal, so the fd close would discard that
                    // ciphertext in any case, and FIN is what keeps the close
                    // from RSTing the peer's unread [ack][CLOSE] tail.
                    nf.release(crossedClientClose.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException on the crossed client CLOSE");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertTrue(
                            "test setup: the teardown must not have drained the TLS tail",
                            socket.wantsTlsWrite()
                    );
                    Assert.assertEquals(
                            "ABORTIVE CLOSE: a teardown taken with the half-close deferral outstanding must still"
                                    + " put FIN ahead of the fd close. This path is terminal -- the fd close discards"
                                    + " the socket's unflushed ciphertext either way -- so declining the shutdown"
                                    + " here buys no TLS integrity and costs an RST over the peer's unread"
                                    + " [final durable ack][CLOSE] tail",
                            1, nf.shutdownWriteCalls()
                    );
                    Assert.assertTrue(
                            "the teardown bypasses halfCloseWriteSide, so the deferral flag stays set until"
                                    + " onDisconnected clears it",
                            state.hasPendingCloseEchoHalfClose()
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The arming half-close must not truncate the CLOSE it exists to deliver.
     * <p>
     * Arming is NOT a terminal point: an encrypted socket reports a complete
     * {@code send} while the tail of the CLOSE record still sits in its internal
     * buffer, and only a later {@code tlsIO} on a writable socket flushes it
     * (which is why {@code IODispatcherLinux.epollOp} ORs EPOLLOUT in on
     * {@code wantsTlsWrite()}). FIN ahead of that tail makes the flush fail with
     * EPIPE, the dispatcher disconnects with {@code DISCONNECT_SRC_TLS_ERROR},
     * and the peer reads a truncated TLS stream instead of the role-change close code
     * and the final durable ack -- the exact delivery this wait exists to
     * guarantee.
     * <p>
     * So the half-close waits for the pending TLS write to drain (phase B) and
     * the next recv-driven re-entry issues it (phase C): the connection still
     * gets its FIN rather than silently keeping the 300s transport-reaper
     * exposure. A plain socket never reports a pending TLS write, so it keeps the
     * unconditional half-close asserted by
     * {@link #testCloseEchoWaitArmingHalfClosesWriteSide}.
     */
    @Test
    public void testCloseEchoWaitDefersHalfCloseBehindPendingTlsWrite() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabtls (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtls", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtls", 200L, 2_000_000L));
                byte[] wire = concat(frame0, frame1);

                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE, true)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);
                    PendingTlsWriteSocket socket = context.pendingTlsWriteSocket();

                    // Phase A: PRIMARY. seq=0 commits and the uploader catches up.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase B: the peer reads slowly, so the CLOSE record's
                    // ciphertext tail is still inside the TLS socket when the
                    // demote's rejected frame arms the wait.
                    socket.setPendingTlsWrite(true);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "TRUNCATED CLOSE: FIN must not overtake the CLOSE record's unflushed ciphertext."
                                    + " The later tlsIO write would fail with EPIPE and the peer would read a"
                                    + " truncated TLS stream instead of the role-change close code and the final"
                                    + " durable ack -- destroying the delivery this wait exists to confirm",
                            0, nf.shutdownWriteCalls()
                    );
                    Assert.assertTrue(
                            "the deferred half-close must be recorded, or this connection never gets FIN"
                                    + " and keeps the 300s transport-reaper exposure",
                            state.hasPendingCloseEchoHalfClose()
                    );

                    // Phase C: the dispatcher flushed the tail on EPOLLOUT before
                    // it published this read, so the re-entry must issue the FIN.
                    // No new client bytes: recv returns 0 and the dispatcher
                    // re-arms for read.
                    socket.setPendingTlsWrite(false);
                    drive(processor, context, nf, 0);
                    Assert.assertEquals(
                            "UNBOUNDED HOLD: the deferred half-close must be retried once the ciphertext"
                                    + " drained, or the peer never learns our CLOSE is final",
                            1, nf.shutdownWriteCalls()
                    );
                    Assert.assertFalse(
                            "the retry must clear the deferral, so no later dispatch repeats the syscall",
                            state.hasPendingCloseEchoHalfClose()
                    );

                    // Phase D: the peer answers the EOF with its own close. The
                    // FIN-detected teardown adds no second half-close -- it
                    // bare-throws out of resumeRecv without reaching a teardown
                    // helper. (A wait the client's CLOSE ends does repeat the
                    // shutdown; that is the echo path, not this one.)
                    nf.closePeer();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException on the peer's FIN");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertEquals(
                            "the FIN-detected teardown must not add a second write-side half-close",
                            1, nf.shutdownWriteCalls()
                    );

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Pins the close-echo wait window itself: after the coverage-complete
     * CLOSE goes out, the connection stays up but inert -- in-flight client
     * data frames are read and DISCARDED (no engine work, or an in-place
     * re-promote inside the window would commit them and advance the
     * cumulative ack past the refused frame that armed the deferral), and
     * nothing is sent after our CLOSE (no pong for a stray PING, no close
     * response for the echo -- RFC 6455 allows no frames after CLOSE).
     * Reading-and-dropping is the point: an unread inbound frame at fd-close
     * time makes the close abortive (RST) and destroys the client's unread
     * [durable ack][CLOSE] tail -- the exact loss the echo wait exists to
     * prevent (SqlFailoverQwpDeferredCloseExactlyOnceTest failure mode:
     * full-corpus replay, count &gt; appended on a dedup-free table).
     * <p>
     * Phase F pins the teardown the echo routes to as well: the wait ends
     * through {@code gracefulCloseAndDisconnect} -- one
     * {@code shutdown(SHUT_WR)} plus the bounded pre-close drain -- so a
     * client still pumping data behind its echo cannot leave unread bytes
     * that turn the fd close into an RST.
     */
    @Test
    public void testCloseEchoWaitDiscardsInboundAndCompletesOnEcho() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabg (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 300L, 3_000_000L));
                byte[] frame3 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabg", 400L, 4_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[]{7});
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, frame2, frame3, ping, closeEcho);

                // ShutdownableNetworkFacade, not the plain one: the teardown
                // assertions in phase F observe shutdown(SHUT_WR), which the
                // plain facade would fail on the synthetic fd.
                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase D: the data-frame re-entry completes the CLOSE and
                    // enters the close-echo wait.
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the coverage-complete close",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase E: the client has not processed our CLOSE yet and
                    // keeps pumping -- a data frame and a keepalive PING land.
                    // Both must be read and discarded: the wait survives, no
                    // engine work happens, and NOTHING goes out after CLOSE.
                    drive(processor, context, nf, frame3.length + ping.length);
                    Assert.assertTrue(
                            "echo wait must survive in-flight client frames",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "no frame may be sent after our CLOSE (RFC 6455)",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Phase F: the echo completes the handshake and is
                    // reported as delivery confirmation. This pins the CLOSE
                    // exemption from the echo-wait unmask skip: the close code
                    // must still be readable for the operator log line, so a
                    // CLOSE whose masked payload went unread would report a
                    // garbage code on every clean demote. The flood models the client that
                    // keeps pumping data behind its echo: every recv after the
                    // echo returns a full buffer, so our receive queue is
                    // non-empty at teardown time and only a draining teardown
                    // can keep the fd close from turning abortive. The 64-read
                    // allowance keeps an unbounded drain failing the count
                    // assertion below instead of hanging the suite.
                    nf.startFlood(64, null, 0);
                    final int floodReadsBeforeEcho = nf.floodReadsObserved();
                    final int shutdownWritesBeforeEcho = nf.shutdownWriteCalls();
                    capture.start();
                    try {
                        completeCloseEcho(processor, context, nf, closeEcho.length);
                        // waitFor polls the capture sink directly, so the
                        // INFO-level confirmation needs no same-level
                        // sentinel; the ERROR sentinel then guarantees the
                        // ERROR queue -- the crossed-close alarm's level --
                        // is drained before the negative assert.
                        capture.waitFor("role-change close handshake complete");
                        drainLogQueue(capture, "sentinel: echo confirm done");
                        capture.assertNotLogged("client replay may duplicate");
                    } finally {
                        capture.stop();
                    }

                    // The teardown ROUTING behind the confirmation: the echo
                    // ends the wait through gracefulCloseAndDisconnect, which
                    // half-closes and then drains what the still-pumping
                    // client left queued. A bare ServerDisconnectException
                    // does neither, and close(2) over unread inbound bytes
                    // emits RST -- destroying the close response and the
                    // [final durable ack][CLOSE] tail in the peer's own unread
                    // receive queue, the very delivery the echo just proved.
                    Assert.assertEquals(
                            "ABORTIVE CLOSE: the echo-completed close tore the connection down without a"
                                    + " write-side half-close, so the fd close cannot put FIN ahead of it",
                            1, nf.shutdownWriteCalls() - shutdownWritesBeforeEcho
                    );
                    Assert.assertEquals(
                            "ABORTIVE CLOSE: the echo-completed teardown must run the complete bounded pre-close"
                                    + " drain over the client's trailing bytes; 0 reads mean the fd closes with"
                                    + " unread inbound data still queued and the peer gets RST instead of FIN",
                            QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_READ_BUDGET,
                            nf.floodReadsObserved() - floodReadsBeforeEcho
                    );

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);

                    // Only seq=0's row may exist: the refused frame that armed
                    // the deferral, the re-entry frame that completed the
                    // close, and the echo-window frame were all refused or
                    // discarded. (The gate is engine-role-agnostic by then, so
                    // flip the read-only flag back for the WAL apply.)
                    readOnly.set(false);
                    drainWalQueue(demotableEngine);
                    try (TableReader reader = demotableEngine.getReader("tabg")) {
                        Assert.assertEquals(
                                "frames refused during the deferral or discarded during the echo wait must not commit",
                                1, reader.size()
                        );
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The echo wait's availability escape: a peer that never echoes (wedged
     * client, half-open connection) must not hold the demoted node's
     * connection forever. The bounded budget
     * ({@link QwpIngressProcessorState#CLOSE_ECHO_WAIT_GRACE_MICROS}) is
     * polled on inbound re-entry -- here the keepalive PING -- and on expiry
     * the close proceeds without delivery confirmation, logging the
     * duplicate-risk diagnostic (the same availability-over-duplicate-guard
     * trade the upload grace makes).
     */
    @Test
    public void testCloseEchoWaitExpiryTearsDownWithoutEcho() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabh (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabh", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabh", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabh", 300L, 3_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] wire = concat(frame0, frame1, frame2, ping);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes; the data-frame
                    // re-entry completes the CLOSE and enters the echo wait.
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the coverage-complete close",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase D: the echo never arrives; the budget expires. The
                    // next inbound event -- the keepalive PING -- polls the
                    // deadline and the close proceeds without confirmation.
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                    Assert.assertTrue(
                            "test setup: echo grace budget must be exhausted",
                            state.isCloseEchoWaitExpired()
                    );
                    capture.start();
                    try {
                        nf.release(ping.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException (echo wait expired)");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: echo-wait expiry close done");
                    } finally {
                        capture.stop();
                    }

                    // The operator-visible diagnostic: closing without
                    // delivery confirmation exposes the client to replay
                    // duplicates.
                    capture.assertLogged("close echo wait expired");
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The echo-wait discard gate must cover protocol-violating opcodes too.
     * TEXT and fragmented BINARY/CONTINUATION frames route to
     * {@code sendFatalClose}, whose contract changed with the echo wait: it
     * RETURNS (rather than throwing) once the wait is armed. Ungated, a
     * fragmenting intermediary's frame landing inside the echo window (the
     * reject path's own diagnostic documents proxies/LBs splitting frames as
     * a real occurrence) would emit a SECOND CLOSE frame after the
     * role-change CLOSE -- RFC 6455 allows none -- skip the expiry poll, and
     * silently re-enter the wait: one extra CLOSE per inbound frame. Pins:
     * violating frames are discarded exactly like data frames (no second
     * CLOSE, the wait survives), the client's echo still completes the
     * handshake, and the engine stays untouched.
     */
    @Test
    public void testCloseEchoWaitDiscardsProtocolViolatingFramesWithoutSecondClose() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabi (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabi", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabi", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabi", 300L, 3_000_000L));
                // What a fragmenting proxy makes of one data frame -- a FIN=0
                // BINARY leader and its CONTINUATION tail -- plus a stray TEXT
                // frame. Outside the echo window all three are fatal protocol
                // violations; inside it they must be discarded.
                byte[] fragLeader = createMaskedFragmentFrame(WebSocketOpcode.BINARY, new byte[]{1, 2, 3});
                byte[] fragTail = createMaskedFrame(WebSocketOpcode.CONTINUATION, new byte[]{4, 5, 6});
                byte[] textFrame = createMaskedFrame(WebSocketOpcode.TEXT, new byte[]{'h', 'i'});
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, frame2, fragLeader, fragTail, textFrame, closeEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase D: the data-frame re-entry completes the CLOSE and
                    // enters the close-echo wait.
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the coverage-complete close",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase E: the protocol violations land inside the echo
                    // window. Each one must be read and DISCARDED: no reject
                    // CLOSE may follow our CLOSE, and the wait must survive
                    // (a second CLOSE plus a silent re-arm is exactly the
                    // ungated-sendFatalClose failure shape).
                    drive(processor, context, nf, fragLeader.length + fragTail.length + textFrame.length);
                    Assert.assertTrue(
                            "echo wait must survive protocol-violating frames in the echo window",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "no frame may be sent after our CLOSE (RFC 6455): a rejected TEXT/fragmented"
                                    + " frame must not emit a second CLOSE",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Phase F: the echo completes the handshake.
                    completeCloseEcho(processor, context, nf, closeEcho.length);

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);

                    // Only seq=0's row may exist: everything after the CLOSE
                    // was refused or discarded without touching the engine.
                    readOnly.set(false);
                    drainWalQueue(demotableEngine);
                    try (TableReader reader = demotableEngine.getReader("tabi")) {
                        Assert.assertEquals(
                                "frames refused during the deferral or discarded during the echo wait must not commit",
                                1, reader.size()
                        );
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The expiry poll must fire on the protocol-violating re-entry path too:
     * when a wedged peer's only inbound events are frames that would
     * otherwise route to {@code sendFatalClose}, they must observe the
     * exhausted echo budget and tear the connection down with the
     * duplicate-risk diagnostic, not emit a second CLOSE and keep the wait
     * alive forever. The poll that covers this is {@code
     * processWebSocketFrames}' entry poll, which runs once per receive
     * re-entry ahead of the parse loop; the discard gate in {@code
     * handleWebSocketFrame} deliberately does not add a per-frame poll of its
     * own, so this test also pins that the entry poll alone is sufficient.
     */
    @Test
    public void testCloseEchoWaitExpiryPolledOnProtocolViolatingFrame() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabj (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabj", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabj", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabj", 300L, 3_000_000L));
                byte[] textFrame = createMaskedFrame(WebSocketOpcode.TEXT, new byte[]{'h', 'i'});
                byte[] wire = concat(frame0, frame1, frame2, textFrame);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes; the data-frame
                    // re-entry completes the CLOSE and enters the echo wait.
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the coverage-complete close",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase D: no echo; the budget expires. The next inbound
                    // event is a protocol-violating TEXT frame -- it must
                    // poll the deadline and the close proceeds without
                    // confirmation.
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                    Assert.assertTrue(
                            "test setup: echo grace budget must be exhausted",
                            state.isCloseEchoWaitExpired()
                    );
                    capture.start();
                    try {
                        nf.release(textFrame.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException (echo wait expired)");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: echo-wait expiry via violating frame done");
                    } finally {
                        capture.stop();
                    }

                    capture.assertLogged("close echo wait expired");
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    // Even on the expiry path the rejected frame must not
                    // have emitted a reject CLOSE of its own.
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The defense-in-depth full-buffer branch in resumeRecv: when the recv
     * buffer is completely full mid-frame during the echo wait, the trailing
     * frame can never complete and frame sync is lost. In production
     * geometry the header-parse too-big check fires first (the configured
     * recv buffer size and the context's buffer are the same), so this
     * branch is reached only when the two sizes diverge -- this test keeps
     * the default (larger) configured size so the header check stays quiet
     * and the buffer genuinely fills. Pins: the branch enters the sync-lost
     * discard mode instead of returning normally without consuming socket
     * bytes -- the pre-fix behavior that left the jammed frame's tail unread
     * in the kernel buffer and spun the dispatcher's edge-triggered oneshot
     * re-arm until the grace expired.
     */
    @Test
    public void testCloseEchoWaitFullBufferJamEntersDiscardMode() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabo (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabo", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabo", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabo", 300L, 3_000_000L));
                // Declared payload (2000 bytes) exceeds the context's recv
                // buffer (1024) but not the configured recv buffer size (the
                // 128K default), so the header-parse too-big check stays
                // quiet and the frame jams the buffer at full capacity.
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] oversizedBody = new byte[RECV_BUFFER_SIZE - oversizedHeader.length];
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader, oversizedBody);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes; the data-frame
                    // re-entry completes the CLOSE and enters the echo wait.
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase D: header and body fill the recv buffer to
                    // capacity; the frame can never complete.
                    drive(processor, context, nf, oversizedHeader.length);
                    drive(processor, context, nf, oversizedBody.length);
                    Assert.assertEquals(
                            "test setup: the jammed frame must fill the recv buffer",
                            RECV_BUFFER_SIZE, state.getRecvBufferLen()
                    );
                    Assert.assertFalse(
                            "test setup: the full buffer, not the header check, must detect the jam in this geometry",
                            state.hasLostCloseEchoSync()
                    );

                    // Phase E: the next readable event hits the full-buffer
                    // branch, which must enter the sync-lost discard mode:
                    // drop the unparseable bytes and re-arm for read.
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("resumeRecv must throw PeerIsSlowToWriteException after entering discard mode");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertTrue(
                            "the full-buffer jam must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );
                    Assert.assertEquals(
                            "sync loss must drop the unparseable buffered bytes",
                            0, state.getRecvBufferLen()
                    );
                    Assert.assertTrue(
                            "echo wait must survive the full-buffer jam",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "the full-buffer branch must not emit a CLOSE during the echo wait",
                            framesAtClose, rawSocket.sentFrames.size()
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    @Test
    public void testCloseEchoWaitMalformedHeaderEntersDiscardMode() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabmh (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabmh", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabmh", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabmh", 300L, 3_000_000L));
                byte[] malformedHeader = {
                        (byte) 0xC2, // FIN | RSV1 | BINARY
                        (byte) 0x80, // MASK | zero payload
                        0x12, 0x34, 0x56, 0x78
                };
                byte[] trailingGarbage = new byte[64];
                byte[] wire = concat(frame0, frame1, frame2, malformedHeader, trailingGarbage);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue("test setup: connection must await the client's close echo", state.isAwaitingCloseEcho());
                    int framesAtClose = rawSocket.sentFrames.size();

                    drive(processor, context, nf, malformedHeader.length);
                    Assert.assertTrue(
                            "a malformed header must enter raw-discard mode instead of disconnecting immediately",
                            state.hasLostCloseEchoSync()
                    );
                    Assert.assertEquals("malformed buffered bytes must be dropped", 0, state.getRecvBufferLen());
                    Assert.assertTrue("echo wait must survive until peer FIN or expiry", state.isAwaitingCloseEcho());
                    Assert.assertEquals("no frame may follow the server CLOSE", framesAtClose, rawSocket.sentFrames.size());

                    nf.release(trailingGarbage.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("raw-discard mode must re-arm after draining malformed-frame garbage");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertEquals("raw-discard mode must drain the unread tail", 0, nf.pendingBytes());

                    nf.closePeer();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("peer FIN must end the close-echo wait");
                    } catch (ServerDisconnectException expected) {
                    }
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * A legal frame that fits the recv buffer must NOT be throttled during
     * the echo wait: one worker turn admits the whole frame and the CLOSE
     * echo queued behind it in the same TCP stream, because the read cap is
     * the fixed byte budget and not a frame-count-derived 6 KiB. Under the
     * count-derived cap this same 32 KiB frame cost three dispatcher turns
     * (header, boundary-extended remainder, echo) and a default-sized 2 MiB
     * frame cost ~342 -- turns the client's echo, and the delivery
     * confirmation it carries, waits out.
     */
    @Test
    public void testCloseEchoWaitLegalLargeFrameAdmittedInOneTurn() throws Exception {
        assertMemoryLeak(() -> {
            byte[] largeFrame = createMaskedLargeFrame(32 * 1024);
            byte[] closeEcho = closeEchoFrame();
            byte[] stream = concat(largeFrame, closeEcho);
            // headroom above the frame size so the echo queued behind it fits
            // the same recv buffer: a second turn would then be the read cap's
            // doing, not the buffer running out
            final int recvBufferSize = largeFrame.length + 1024;
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return recvBufferSize;
                }
            };
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            PhasedNetworkFacade nf = new PhasedNetworkFacade(stream);
            NativeSocketBuffers buffers = new NativeSocketBuffers(recvBufferSize);
            long recvBuf = buffers.recvBuffer;
            BlockingRecordingRawSocket rawSocket = buffers.socket;
            try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, recvBufferSize)) {
                QwpIngressProcessorState state = setupState(httpConfig, context, engine);
                state.beginCloseEchoWait();
                nf.release(stream.length);

                // ONE turn: the frame is discarded unread and the echo behind
                // it completes the close handshake in the same dispatch.
                try {
                    processor.resumeRecv(context);
                    Assert.fail("Expected ServerDisconnectException on the client's close echo");
                } catch (ServerDisconnectException expected) {
                }
                Assert.assertEquals(
                        "one turn must consume the whole legal frame and the echo queued behind it",
                        0,
                        nf.pendingBytes()
                );
                Assert.assertEquals(
                        "the parse loop must leave nothing buffered once the echo has been parsed",
                        0,
                        state.getRecvBufferLen()
                );
            } finally {
                buffers.close();
            }
        });
    }

    /**
     * One echo-wait worker turn must read at most
     * {@link QwpIngressUpgradeProcessor#CLOSE_ECHO_FRAME_BYTE_BUDGET} bytes,
     * whatever the configured recv buffer allows, and then yield: the budget
     * is what keeps the drain's per-dispatch cost fixed instead of scaling
     * with {@code http.recv.buffer.size}. A frame larger than the budget is
     * therefore admitted across turns, leaving an INCOMPLETE frame buffered
     * at each yield -- the remainder that genuinely needs more socket bytes.
     */
    @Test
    public void testCloseEchoWaitParserValidFloodBoundedByByteBudget() throws Exception {
        assertMemoryLeak(() -> {
            final int byteBudget = QwpIngressUpgradeProcessor.CLOSE_ECHO_FRAME_BYTE_BUDGET;
            // one header's worth beyond the budget, so the yield is the
            // budget's doing and not the frame running out
            byte[] largeFrame = createMaskedLargeFrame(byteBudget);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return largeFrame.length;
                }
            };
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            PhasedNetworkFacade nf = new PhasedNetworkFacade(largeFrame);
            NativeSocketBuffers buffers = new NativeSocketBuffers(largeFrame.length);
            long recvBuf = buffers.recvBuffer;
            BlockingRecordingRawSocket rawSocket = buffers.socket;
            try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, largeFrame.length)) {
                QwpIngressProcessorState state = setupState(httpConfig, context, engine);
                state.beginCloseEchoWait();
                nf.release(largeFrame.length);

                try {
                    processor.resumeRecv(context);
                    Assert.fail("an echo-wait receive must yield when its byte budget is exhausted");
                } catch (PeerIsSlowToWriteException expected) {
                }
                Assert.assertEquals(
                        "one worker turn must not read beyond the echo-wait byte budget",
                        largeFrame.length - byteBudget,
                        nf.pendingBytes()
                );
                Assert.assertEquals("the partial frame must remain buffered", byteBudget, state.getRecvBufferLen());
                Assert.assertTrue("the byte-budget yield must preserve the echo wait", state.isAwaitingCloseEcho());
            } finally {
                buffers.close();
            }
        });
    }

    /**
     * The complete-frame counterpart of
     * {@link #testCloseEchoWaitParserValidFloodBoundedByByteBudget}, which
     * bounds a single oversized frame: a peer
     * flooding COMPLETE minimum-size frames must still be cut off at
     * {@link QwpIngressUpgradeProcessor#CLOSE_ECHO_FRAME_BYTE_BUDGET} bytes
     * per worker turn -- at six bytes a masked frame that is 43_690 header
     * parses, each with no payload unmask and no engine work -- and the turn
     * must yield so the other connections on this worker get service.
     * <p>
     * It also pins the invariant that makes the receive the right place for
     * the bound: what the parse loop leaves behind is always an INCOMPLETE
     * frame. Were a COMPLETE frame parked in the user-space buffer instead,
     * nothing would re-parse it -- both exits of
     * {@code HttpConnectionContext.handleProtocolSwitchedRecv} re-register an
     * edge-triggered oneshot READ, which a peer gone quiet after pipelining
     * never re-fires -- and the echo behind it would be lost until the idle
     * reaper collected the connection.
     */
    @Test
    public void testCloseEchoWaitCompleteFrameFloodBoundedByByteBudget() throws Exception {
        assertMemoryLeak(() -> {
            final int byteBudget = QwpIngressUpgradeProcessor.CLOSE_ECHO_FRAME_BYTE_BUDGET;
            byte[] emptyPing = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
            // one frame more than the budget admits, so the yield is the
            // budget's doing and not the flood running out
            final int floodFrames = byteBudget / emptyPing.length + 1;
            byte[] pingFlood = new byte[emptyPing.length * floodFrames];
            for (int i = 0; i < floodFrames; i++) {
                System.arraycopy(emptyPing, 0, pingFlood, i * emptyPing.length, emptyPing.length);
            }
            byte[] closeEcho = closeEchoFrame();
            byte[] flood = concat(pingFlood, closeEcho);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return flood.length;
                }
            };
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            PhasedNetworkFacade nf = new PhasedNetworkFacade(flood);
            NativeSocketBuffers buffers = new NativeSocketBuffers(flood.length);
            long recvBuf = buffers.recvBuffer;
            BlockingRecordingRawSocket rawSocket = buffers.socket;
            try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, flood.length)) {
                QwpIngressProcessorState state = setupState(httpConfig, context, engine);
                state.beginCloseEchoWait();
                nf.release(flood.length);

                try {
                    processor.resumeRecv(context);
                    Assert.fail("an echo-wait receive must yield when its byte budget is exhausted");
                } catch (PeerIsSlowToWriteException expected) {
                }
                Assert.assertEquals(
                        "the first turn must read exactly the byte budget",
                        flood.length - byteBudget,
                        nf.pendingBytes()
                );
                Assert.assertEquals(
                        "STALL RISK: the parse loop must park only the incomplete tail of the last admitted"
                                + " frame; a COMPLETE frame left in user space never gets re-parsed",
                        byteBudget % emptyPing.length,
                        state.getRecvBufferLen()
                );
                Assert.assertTrue("the byte-budget yield must preserve the echo wait", state.isAwaitingCloseEcho());

                completeCloseEcho(processor, context, nf, flood.length - byteBudget);
            } finally {
                buffers.close();
            }
        });
    }

    /**
     * A control frame arriving ahead of the data frame must not consume the
     * receive's durable poll: with a PING pipelined in front of a BINARY
     * message, the BINARY commit must still poll its pending table exactly
     * once and emit its durable ACK in the same receive. Gating the poll on
     * "first frame of the turn" rather than "a message was committed" would
     * let a zero-payload PING absorb it and defer the ACK by a dispatch.
     * <p>
     * The complement is {@link #testPartialFrameTrickleDoesNotPollDurableRegistry}:
     * frames that make no durable progress must NOT poll.
     */
    @Test
    public void testPingBeforeBinaryDoesNotSuppressDurablePoll() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(Long.MAX_VALUE);
            final AtomicInteger registryLookups = new AtomicInteger();
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabpb (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark, registryLookups)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] frame = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabpb", 100L, 1_000_000L));
                byte[] wire = concat(ping, frame);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    setupState(httpConfig, context, demotableEngine);

                    drive(processor, context, nf, wire.length);

                    Assert.assertEquals(
                            "the BINARY commit after PING must poll its pending table once",
                            1,
                            registryLookups.get()
                    );
                    Assert.assertTrue(
                            "the BINARY commit after PING must emit its durable ACK in the same receive",
                            indexOfDurableAckFrame(rawSocket.sentFrames) >= 0
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    @Test
    public void testPartialFrameTrickleDoesNotPollDurableRegistry() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final AtomicInteger registryLookups = new AtomicInteger();
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabtr (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark, registryLookups)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtr", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabtr", 200L, 2_000_000L));
                byte[] wire = concat(frame0, frame1);
                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    setupState(httpConfig, context, demotableEngine);

                    // Commit frame0 while the next frame's first byte is also
                    // buffered. The trailing cumulative ACK must remain
                    // available even though the recv ends on a partial frame.
                    drive(processor, context, nf, frame0.length + 1);
                    Assert.assertTrue(
                            "a completed frame must flush its cumulative ACK even when the recv ends mid-frame",
                            indexOfCumulativeAckFrame(rawSocket.sentFrames) >= 0
                    );
                    int lookupsAfterCommittedFrame = registryLookups.get();
                    Assert.assertTrue("test setup: committed durable work must poll the registry", lookupsAfterCommittedFrame > 0);

                    // The next ten receives only extend the incomplete frame.
                    // They make no durable progress and must not rescan every
                    // pending table in the registry.
                    for (int i = 0; i < 10; i++) {
                        drive(processor, context, nf, 1);
                    }
                    Assert.assertEquals(
                            "partial-frame trickle must not poll durable progress",
                            lookupsAfterCommittedFrame,
                            registryLookups.get()
                    );

                    // Completing the frame is a meaningful progress event and
                    // must make durable progress observable again.
                    drive(processor, context, nf, frame1.length - 11);
                    Assert.assertEquals(
                            "a completed frame must poll durable progress once",
                            lookupsAfterCommittedFrame + 1,
                            registryLookups.get()
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Slowloris during the echo wait: a peer trickling a LEGAL-size frame
     * (declared payload within recv buffer capacity) byte-by-byte re-enters
     * the frame loop on every recv without ever completing a frame. Both
     * incomplete-frame exits (STATE_NEED_PAYLOAD within capacity,
     * STATE_NEED_MORE) used to break out without polling the echo deadline,
     * so the nominally five-second wait stayed alive indefinitely while the
     * active socket also dodged the idle reaper. The expiry must be polled on
     * every receive re-entry: the first re-entry past the deadline tears the
     * connection down.
     */
    @Test
    public void testCloseEchoWaitPartialFrameSlowlorisBoundedByEchoGrace() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabsl (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabsl", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabsl", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabsl", 300L, 3_000_000L));
                // A LEGAL-size frame the peer never completes: declared
                // payload (100 bytes; total 106) fits the recv buffer, so
                // neither too-big branch fires and frame sync is NOT lost --
                // the parser just keeps reporting an incomplete frame.
                byte[] partialFrame = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 100),  // MASK | payload length 100
                        0x12, 0x34, 0x56, 0x78, // mask key
                        0x01, 0x02, 0x03      // 3 of the 100 payload bytes; the rest never arrives
                };
                byte[] wire = concat(frame0, frame1, frame2, partialFrame);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Arm the echo wait: commit, demote, cover uploads, close.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Trickle the partial frame: header first, then single
                    // payload bytes. Every drive is a receive re-entry that
                    // breaks out on an incomplete frame; the wait must
                    // survive while the deadline has not passed.
                    drive(processor, context, nf, 6);   // header + mask key
                    drive(processor, context, nf, 1);   // payload byte 1
                    drive(processor, context, nf, 1);   // payload byte 2
                    Assert.assertTrue(
                            "test setup: echo wait must survive pre-deadline partial-frame re-entries",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertFalse(
                            "test setup: a legal-size partial frame must not trip the sync-lost mode",
                            state.hasLostCloseEchoSync()
                    );

                    // The peer keeps trickling past the grace budget. The
                    // next receive re-entry MUST poll the deadline and tear
                    // down -- pre-fix, the incomplete-frame exit skipped the
                    // poll and the wait (plus the connection, its buffers and
                    // the worker's attention) lived for as long as the peer
                    // cared to trickle.
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS + 1;
                    nf.release(1);       // payload byte 3
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("SLOWLORIS RETENTION: a partial-frame receive re-entry past the "
                                + "close-echo deadline must tear the connection down; without the "
                                + "per-re-entry expiry poll a trickling peer keeps the wait alive "
                                + "forever and dodges the idle reaper");
                    } catch (ServerDisconnectException expected) {
                    } catch (PeerIsSlowToWriteException e) {
                        Assert.fail("SLOWLORIS RETENTION: re-entry past the deadline re-armed for read "
                                + "instead of disconnecting -- the expiry poll did not run");
                    }
                    Assert.assertEquals(
                            "no frame may be emitted during the echo wait teardown",
                            framesAtClose, rawSocket.sentFrames.size()
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Discarded frames during the echo wait must not be unmasked: every
     * inbound frame in that window is either dropped without its payload
     * being read (the discard gate) or is the CLOSE echo whose payload
     * handleClose ignores. The pre-fix code unmasked EVERY parsed frame
     * before the gate ran -- an O(payload) XOR/write pass per frame, with
     * payloads up to the receive-buffer size (2 MiB by default), repeatable
     * for the lifetime of the wait: free CPU for a wedged-but-chatty peer.
     * The masked bytes still sitting in the recv buffer after the frame is
     * consumed are the observable: unmasking mutates them in place.
     */
    @Test
    public void testCloseEchoWaitDiscardedFrameIsNotUnmasked() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabum (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabum", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabum", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabum", 300L, 3_000_000L));
                // A complete masked BINARY frame with a 600-byte payload
                // (16-bit extended length) -- large enough that an unmask
                // pass is a real payload-sized write, small enough to fit
                // the recv buffer and parse to completion.
                int bigLen = 600;
                byte[] bigMasked = new byte[8 + bigLen];
                bigMasked[0] = (byte) 0x82;          // FIN | BINARY
                bigMasked[1] = (byte) (0x80 | 126);  // MASK | 16-bit extended length
                bigMasked[2] = (byte) (bigLen >> 8);
                bigMasked[3] = (byte) (bigLen & 0xFF);
                System.arraycopy(DEFAULT_MASK_KEY, 0, bigMasked, 4, 4);
                for (int i = 0; i < bigLen; i++) {
                    // masked bytes of a non-trivial plaintext pattern
                    bigMasked[8 + i] = (byte) (((i * 31) & 0xFF) ^ DEFAULT_MASK_KEY[i % 4]);
                }
                byte[] closeEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, frame2, bigMasked, closeEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Arm the echo wait: commit, demote, cover uploads, close.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // The wedged-but-chatty peer sends a full masked data
                    // frame. It lands at recv buffer offset 0 (everything
                    // before it was consumed), is parsed, and is discarded by
                    // the echo-wait gate without its payload being read.
                    drive(processor, context, nf, bigMasked.length);
                    Assert.assertTrue(
                            "test setup: frame must be discarded, wait must survive",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "test setup: the discarded frame must be fully consumed",
                            0, state.getRecvBufferLen()
                    );
                    Assert.assertEquals(
                            "the discard gate must not answer a discarded data frame",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Consuming the frame does not zero the buffer: the frame
                    // bytes still sit at their original offsets. If the
                    // discarded payload was unmasked, the in-place XOR pass
                    // rewrote these bytes to plaintext.
                    for (int i = 0; i < bigLen; i++) {
                        if (Unsafe.getByte(recvBuf + 8 + i) != bigMasked[8 + i]) {
                            Assert.fail("WASTED UNMASK PASS: discarded frame payload was unmasked in "
                                    + "place during the close-echo wait (first divergence at payload "
                                    + "offset " + i + "); no data payload may be touched while waiting -- "
                                    + "discarded frames are dropped unread (only the CLOSE echo's "
                                    + "2-byte code is unmasked and read)");
                        }
                    }

                    // The unmask skip exempts CLOSE frames: the echo's code
                    // must be readable for the operator log line, so the
                    // client's masked CLOSE echo still completes the
                    // handshake.
                    completeCloseEcho(processor, context, nf, closeEcho.length);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The oversized-frame paths during the echo wait: a frame whose declared
     * payload exceeds the recv buffer can never be parsed, so the CLOSE echo
     * behind it is unreachable -- frame sync is lost for good. Two pre-fix
     * failure modes are pinned here. First, ungated, the too-big branches
     * routed to sendFatalClose and each inbound event emitted another
     * MESSAGE_TOO_BIG CLOSE after our role-change CLOSE. Second, gated but
     * without consuming socket bytes, resumeRecv returned normally while the
     * jammed frame's tail sat unread in the kernel buffer: the dispatcher's
     * edge-triggered oneshot re-arm re-fired on the stale readiness
     * immediately, spinning dispatcher and worker at full speed until the
     * grace expired. Pins: the sync-lost paths send nothing, drop the
     * unparseable buffered bytes, read-and-discard every subsequent socket
     * byte (empty kernel buffer = no stale-readiness re-fire), re-arm via
     * PeerIsSlowToWriteException, and stay bounded by
     * CLOSE_ECHO_WAIT_GRACE_MICROS -- the first re-entry past the deadline
     * tears down with the duplicate-risk diagnostic.
     */
    @Test
    public void testCloseEchoWaitOversizedFrameBoundedByEchoGrace() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            // Production geometry: the processor's configured recv buffer
            // size (the header-parse too-big threshold) must equal the
            // context's actual recv buffer, as it does in a real server.
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return RECV_BUFFER_SIZE;
                }
            };

            execute("create table tabk (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabk", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabk", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabk", 300L, 3_000_000L));
                // A frame whose declared payload (2000 bytes) exceeds the
                // recv buffer (1024): the header alone trips the too-big
                // branch at parse time and flips the connection into the
                // sync-lost discard mode; the body then streams into the
                // discard gate.
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] oversizedBody = new byte[RECV_BUFFER_SIZE - oversizedHeader.length];
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader, oversizedBody);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes; the data-frame
                    // re-entry completes the CLOSE and enters the echo wait.
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "connection must await the client's close echo after the coverage-complete close",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase D: the oversized header lands inside the echo
                    // window -- the too-big branch fires at header parse and
                    // declares frame sync lost. No CLOSE may go out; the
                    // wait must survive; the unparseable buffered bytes must
                    // be dropped, not retained for a later misparse.
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "echo wait must survive the too-big frame header",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertTrue(
                            "the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );
                    Assert.assertEquals(
                            "sync loss must drop the unparseable buffered bytes",
                            0, state.getRecvBufferLen()
                    );
                    Assert.assertEquals(
                            "the too-big branch must not emit a CLOSE during the echo wait",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Phase E: the body streams in behind the jammed header.
                    // The sync-lost gate must read-and-discard every byte --
                    // an empty kernel buffer is what stops the edge-triggered
                    // oneshot re-arm from re-firing on stale readiness and
                    // spinning until the grace expires -- and re-arm for read
                    // via PeerIsSlowToWriteException. Still nothing may go
                    // out.
                    nf.release(oversizedBody.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("resumeRecv must throw PeerIsSlowToWriteException after discarding the jammed bytes");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertEquals(
                            "the sync-lost gate must consume every pending socket byte",
                            0, nf.pendingBytes()
                    );
                    Assert.assertEquals(
                            "discarded bytes must not accumulate in the recv buffer",
                            0, state.getRecvBufferLen()
                    );
                    Assert.assertTrue(
                            "echo wait must survive the discard re-entries",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "the discard gate must not emit a CLOSE during the echo wait",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Phase F: the cycle must be bounded by the echo grace,
                    // not by peer death or the idle reaper: the first
                    // re-entry past the deadline tears the connection down
                    // with the duplicate-risk diagnostic.
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                    capture.start();
                    try {
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException (echo wait expired)");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: echo-wait expiry via oversized frame done");
                    } finally {
                        capture.stop();
                    }

                    capture.assertLogged("close echo wait expired");
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The sync-lost drain must be bounded per dispatch. Pre-fix,
     * {@code discardInboundBytes} looped until recv() returned zero with the
     * echo deadline polled only BEFORE the loop: a peer that keeps the
     * kernel receive buffer non-empty (flooding garbage behind the oversized
     * frame that killed frame sync) keeps recv() positive indefinitely,
     * pinning the HTTP worker, starving every other connection dispatched to
     * it, and never re-polling the deadline. Pins: one dispatch consumes at
     * most CLOSE_ECHO_DISCARD_READ_BUDGET reads then yields via
     * PeerIsSlowToWriteException with the wait still armed (the leftover
     * readiness re-fires the dispatcher, so the drain continues next
     * dispatch with a fresh budget); and a dispatch entered past the grace
     * deadline tears down promptly even against a still-flooding peer, its
     * pre-close best-effort drain bounded by GRACEFUL_CLOSE_DRAIN_READ_BUDGET
     * rather than delegated to HttpConnectionContext.drainRecvBuffer's
     * unbounded {@code while (recv() > 0)} loop.
     */
    @Test
    public void testCloseEchoWaitSyncLostDrainYieldsWithinReadBudgetAgainstFloodingPeer() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return RECV_BUFFER_SIZE;
                }
            };

            execute("create table tabr (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabr", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabr", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabr", 300L, 3_000_000L));
                // Declared payload (2000) exceeds the recv buffer (1024): the
                // header alone kills frame sync inside the echo wait.
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phases A-C: commit, demote, coverage complete; the
                    // role-change CLOSE goes out and the echo wait arms.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase D: the oversized header kills frame sync inside
                    // the wait; the connection is now in discard mode.
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "test setup: the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );

                    // Phase E: the peer floods -- every recv returns a full
                    // buffer of garbage. One dispatch must consume exactly
                    // the read budget, then yield the worker.
                    nf.startFlood(64, null, 0);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("resumeRecv must yield via PeerIsSlowToWriteException when the discard read budget is exhausted");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertEquals(
                            "one dispatch must drain exactly the per-dispatch read budget from a flooding peer, then yield the worker",
                            QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_READ_BUDGET, nf.floodReadsObserved()
                    );
                    Assert.assertTrue(
                            "echo wait must survive the budget-bounded dispatch",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase F: the dispatcher re-fires on the leftover
                    // readiness; the next dispatch continues with a FRESH
                    // budget -- progress without monopolization.
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("resumeRecv must yield via PeerIsSlowToWriteException when the discard read budget is exhausted");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertEquals(
                            "the drain must continue on the next dispatch with a fresh budget",
                            2 * QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_READ_BUDGET, nf.floodReadsObserved()
                    );
                    Assert.assertEquals(
                            "nothing may be sent while discarding flood bytes",
                            framesAtClose, rawSocket.sentFrames.size()
                    );

                    // Phase G: grace expires. The teardown must be prompt
                    // even though the peer keeps flooding: the pre-close
                    // best-effort drain is bounded, not "until recv() == 0".
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                    int floodReadsBeforeExpiry = nf.floodReadsObserved();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException (echo wait expired)");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertEquals(
                            "the continuously readable fixture must drive the complete bounded pre-teardown drain",
                            QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_READ_BUDGET,
                            nf.floodReadsObserved() - floodReadsBeforeExpiry
                    );
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Connection reuse across the LocalValue slot: the state instance
     * survives disconnect, so onDisconnected() must reset the close-echo
     * flags or the NEXT connection on this HttpConnectionContext inherits a
     * terminal shape. Two independent regressions on the SAME reused
     * context:
     * <ul>
     *   <li>with {@code hasLostCloseEchoSync} left set, the reused
     *       connection's resumeRecv gate discards every valid receive -- the
     *       new client's frames never reach the engine;</li>
     *   <li>with {@code roleChangeCloseInitiated} left set, an unrelated
     *       fatal CLOSE (here: a protocol-violating TEXT frame) on the
     *       reused durable-ack connection arms a close-echo wait instead of
     *       disconnecting -- a wait for an echo contract the new connection
     *       never entered.</li>
     * </ul>
     */
    @Test
    public void testConnectionReuseAfterCloseEchoWaitStartsClean() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return RECV_BUFFER_SIZE;
                }
            };

            execute("create table tabru (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                // Connection 1: arm the echo wait, then kill frame sync.
                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabru", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabru", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabru", 300L, 3_000_000L));
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                // Connection 2: a valid data frame, then a protocol-violating
                // TEXT frame that triggers an unrelated fatal CLOSE.
                byte[] reuseFrame = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabru", 400L, 4_000_000L));
                byte[] textFrame = createMaskedFrame(WebSocketOpcode.TEXT, new byte[]{'h', 'i'});
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader, reuseFrame, textFrame);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Connection 1, phases A-D: commit, demote, coverage,
                    // CLOSE + echo wait, then sync loss.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "test setup: the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );

                    // Transport teardown: the framework fires
                    // onConnectionClosed, which resets per-connection state
                    // but leaves the instance in the LocalValue slot for the
                    // next connection on this context.
                    processor.onConnectionClosed(context);

                    // Connection 2 on the SAME context. The node is PRIMARY
                    // again (the demote reverted) and the new client
                    // negotiates durable acks like the previous one did.
                    readOnly.set(false);
                    state.of(-1, AllowAllSecurityContext.INSTANCE);
                    state.setDurableAckEnabled(true);
                    int framesBeforeReuse = rawSocket.sentFrames.size();

                    // Reset #1 under test: a valid frame on the reused
                    // connection must be ingested, not read-and-discarded by
                    // a stale sync-lost gate.
                    drive(processor, context, nf, reuseFrame.length);
                    Assert.assertEquals(
                            "STALE SYNC-LOST GATE: the reused connection discarded a valid frame "
                                    + "instead of ingesting it -- hasLostCloseEchoSync was not reset on "
                                    + "disconnect, so the new client can never ingest anything",
                            0, state.getHighestProcessedSequence()
                    );
                    Assert.assertTrue(
                            "the reused connection must ack the committed frame",
                            rawSocket.sentFrames.size() > framesBeforeReuse
                    );

                    // Reset #2 under test: an unrelated fatal CLOSE on the
                    // reused durable-ack connection (pending durable maps
                    // empty -- the watermark covers everything) must
                    // disconnect, NOT arm a close-echo wait off the previous
                    // connection's stale role-change mark.
                    nf.release(textFrame.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("STALE ROLE-CHANGE MARK: the unrelated fatal CLOSE on the reused "
                                + "connection did not disconnect -- roleChangeCloseInitiated was not "
                                + "reset, so beginCloseEchoWaitIfEligible armed a close-echo wait for "
                                + "an echo contract this connection never entered");
                    } catch (ServerDisconnectException expected) {
                    } catch (PeerIsSlowToWriteException e) {
                        Assert.fail("STALE ROLE-CHANGE MARK: resumeRecv re-armed for read after the "
                                + "fatal CLOSE instead of disconnecting -- an erroneous close-echo "
                                + "wait holds the connection open");
                    }
                    Assert.assertFalse(
                            "no close-echo wait may be armed by a non-role-change fatal CLOSE",
                            state.isAwaitingCloseEcho()
                    );
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The structural "no ack after CLOSE" guarantee: while the close-echo
     * wait is armed, {@code flushPendingAck}'s awaiting-close-echo gate must
     * refuse to emit anything through BOTH recv-driven vectors -- the
     * trailing flush after a discarded inbound frame and the
     * {@code onConnectionClosed} teardown flush. Normal flows arm the wait
     * only after the pending maps drain, so the gate is unobservable unless
     * pending cumulative-ack state exists DURING the wait: this test
     * recreates that state directly (the situation the gate exists to make
     * impossible-by-construction rather than empty-by-coincidence) and pins
     * that no frame follows our CLOSE. Removing the gate makes both vectors
     * emit a post-CLOSE ACK and fails this test.
     */
    @Test
    public void testAwaitingCloseEchoGateBlocksPendingAckFlush() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabng (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabng", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabng", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabng", 300L, 3_000_000L));
                byte[] strayPing = createMaskedFrame(WebSocketOpcode.PING, new byte[]{7});
                byte[] wire = concat(frame0, frame1, frame2, strayPing);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Arm the echo wait: commit, demote, cover uploads, close.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertTrue("test setup: send side must be READY", state.isSendReady());
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Recreate pending cumulative-ack state during the wait
                    // by regressing the acked watermark below the processed
                    // one. No legitimate flow leaves the maps in this shape
                    // once the wait is armed -- which is exactly why the gate
                    // must be structural, not reliant on that coincidence.
                    state.onAckSent(-1L);
                    Assert.assertTrue(
                            "test scaffolding: pending cumulative-ack state must exist during the wait",
                            state.hasPendingAck()
                    );

                    // Vector 1: the trailing flush after a discarded inbound
                    // frame (the stray PING gets no pong during the wait, but
                    // processWebSocketFrames still runs its chunk-end flush).
                    drive(processor, context, nf, strayPing.length);
                    Assert.assertEquals(
                            "STRUCTURAL GUARANTEE BROKEN: the discarded-frame trailing flush emitted a"
                                    + " frame after our CLOSE (RFC 6455 forbids any frame after CLOSE; a late"
                                    + " cumulative ack could also cover sequences the client must replay)",
                            framesAtClose, rawSocket.sentFrames.size()
                    );
                    Assert.assertTrue(
                            "test setup: wait must survive the discarded frame",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertTrue(
                            "test scaffolding: pending-ack state must persist for the teardown vector",
                            state.hasPendingAck()
                    );

                    // Vector 2: the onConnectionClosed teardown flush.
                    processor.onConnectionClosed(context);
                    Assert.assertEquals(
                            "STRUCTURAL GUARANTEE BROKEN: onConnectionClosed's teardown flush emitted a"
                                    + " frame after our CLOSE",
                            framesAtClose, rawSocket.sentFrames.size()
                    );
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The drain budgets must bound BYTES, not only recv() call count: a
     * count-only budget permits {@code reads x recvBufferSize} bytes of
     * copying per dispatch -- 16 MiB at the default 2 MiB HTTP buffer, more
     * for larger configured buffers. With a 48 KiB recv buffer the byte
     * budget (256 KiB) binds BEFORE the 8-read count budget: the dispatch
     * must yield after ~6 reads / exactly 256 KiB, and the grace-expiry
     * teardown's pre-close drain must be byte-bounded the same way.
     */
    @Test
    public void testCloseEchoWaitSyncLostDrainBoundedByByteBudgetAgainstFloodingPeer() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final int bigRecvSize = 48 * 1024;
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return bigRecvSize;
                }
            };

            execute("create table tabbb (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabbb", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabbb", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabbb", 300L, 3_000_000L));
                // Declared payload (60000) exceeds the 48 KiB recv buffer:
                // the header alone kills frame sync inside the echo wait.
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        (byte) 0xEA, 0x60,    // payload length 60000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers(bigRecvSize);
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, bigRecvSize)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phases A-C: commit, demote, coverage complete; the
                    // role-change CLOSE goes out and the echo wait arms.
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase D: the oversized header kills frame sync inside
                    // the wait; the connection is now in discard mode.
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "test setup: the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );

                    // Phase E: the peer floods with the big recv buffer in
                    // play. The byte budget (256 KiB) binds before the 8-read
                    // count budget: the dispatch must yield after exactly the
                    // byte budget's worth of copy work.
                    nf.startFlood(64, null, 0);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("resumeRecv must yield when the discard byte budget is exhausted");
                    } catch (PeerIsSlowToWriteException expected) {
                    }
                    Assert.assertTrue(
                            "UNBOUNDED DRAIN WORK: one dispatch drained " + nf.floodBytesServed()
                                    + " bytes from a flooding peer; the per-dispatch drain must be byte-bounded ("
                                    + QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_BYTE_BUDGET
                                    + ") independently of the configured recv buffer size, not just capped at "
                                    + QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_READ_BUDGET + " reads",
                            nf.floodBytesServed() <= QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_BYTE_BUDGET
                    );
                    Assert.assertTrue(
                            "the byte budget must bind before the read-count budget in this geometry",
                            nf.floodReadsObserved() < QwpIngressUpgradeProcessor.CLOSE_ECHO_DISCARD_READ_BUDGET
                    );
                    Assert.assertTrue(
                            "echo wait must survive the byte-budget-bounded dispatch",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase F: grace expires; the teardown's pre-close drain
                    // must be byte-bounded the same way.
                    nowMicros[0] += QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                    long floodBytesBeforeExpiry = nf.floodBytesServed();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException (echo wait expired)");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertTrue(
                            "UNBOUNDED TEARDOWN DRAIN: the grace-expiry pre-close drain consumed "
                                    + (nf.floodBytesServed() - floodBytesBeforeExpiry)
                                    + " bytes; it must be bounded by the byte budget ("
                                    + QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_BYTE_BUDGET
                                    + ") plus at most one deadline-crossing discard read",
                            nf.floodBytesServed() - floodBytesBeforeExpiry
                                    <= QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_BYTE_BUDGET + bigRecvSize
                    );
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The echo deadline must be observable WHILE the drain runs, not only on
     * dispatch entry. The flood advances the test clock per read, modeling
     * wall-clock time passing while the worker drains a peer that keeps the
     * kernel buffer non-empty: the deadline is crossed mid-drain and the
     * SAME dispatch must tear the connection down with the duplicate-risk
     * diagnostic. Pre-fix the loop never re-checked the deadline: the
     * dispatch consumed the entire flood (bounded by the facade here so the
     * suite cannot hang; unbounded in production) and returned with the
     * connection still alive arbitrarily far past its grace.
     */
    @Test
    public void testCloseEchoWaitSyncLostDrainPollsDeadlineAgainstFloodingPeer() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final long[] nowMicros = {0L};
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return RECV_BUFFER_SIZE;
                }
            };

            execute("create table tabs (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabs", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabs", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabs", 300L, 3_000_000L));
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupClockedState(httpConfig, context, demotableEngine, nowMicros);

                    // Phases A-C: commit, demote, coverage complete; the
                    // role-change CLOSE goes out and the echo wait arms at
                    // clock 0 (deadline = CLOSE_ECHO_WAIT_GRACE_MICROS).
                    drive(processor, context, nf, frame0.length);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );

                    // Phase D: the oversized header kills frame sync inside
                    // the wait; the connection is now in discard mode.
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "test setup: the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );

                    // Phase E: the peer floods and the clock advances by a
                    // generous grace-quarter per read: the fourth read
                    // crosses the deadline MID-DRAIN, well inside the read
                    // budget -- only an in-loop poll can observe it.
                    nf.startFlood(64, nowMicros, QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS / 4 + 1);
                    capture.start();
                    try {
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("deadline crossed mid-drain must tear the connection down in the same dispatch");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: flooding-peer deadline poll done");
                    } finally {
                        capture.stop();
                    }

                    capture.assertLogged("close echo wait expired");
                    Assert.assertEquals(
                            "four deadline-crossing reads must be followed by the complete bounded pre-close drain",
                            4 + QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_READ_BUDGET,
                            nf.floodReadsObserved()
                    );
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * Peer FIN during the sync-lost phase of the echo wait: the
     * read-and-discard loop observes recv < 0 and tears the connection down.
     * During the echo wait the FIN is delivery confirmation -- the client
     * consumed the [durable ack][CLOSE] tail and closed its end -- so this
     * teardown is the success path, not an error: the wait must not linger
     * for the rest of the grace budget once the peer is gone.
     */
    @Test
    public void testCloseEchoWaitSyncLostPeerFinEndsWait() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            // Production geometry: configured recv buffer size == context
            // recv buffer, so the header-parse too-big branch declares the
            // sync loss (see testCloseEchoWaitOversizedFrameBoundedByEchoGrace).
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return RECV_BUFFER_SIZE;
                }
            };

            execute("create table tabn (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabn", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabn", 200L, 2_000_000L));
                byte[] frame2 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabn", 300L, 3_000_000L));
                // Declared payload (2000 bytes) exceeds the recv buffer
                // (1024): the header alone trips the too-big branch and
                // flips the connection into sync-lost discard mode.
                byte[] oversizedHeader = {
                        (byte) 0x82,          // FIN | BINARY
                        (byte) (0x80 | 126),  // MASK | 16-bit extended length
                        0x07, (byte) 0xD0,    // payload length 2000, big-endian
                        0x12, 0x34, 0x56, 0x78 // mask key
                };
                byte[] wire = concat(frame0, frame1, frame2, oversizedHeader);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes; the data-frame
                    // re-entry completes the CLOSE and enters the echo wait.
                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, frame2.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    int framesAtClose = rawSocket.sentFrames.size();

                    // Phase D: the oversized header lands; frame sync is lost.
                    drive(processor, context, nf, oversizedHeader.length);
                    Assert.assertTrue(
                            "test setup: the too-big header must flip the connection into the sync-lost discard mode",
                            state.hasLostCloseEchoSync()
                    );

                    // Phase E: the peer closes its end. The discard loop must
                    // treat the FIN as the end of the close handshake and
                    // tear down -- not park for the rest of the grace budget.
                    nf.closePeer();
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected ServerDisconnectException (peer FIN ends the sync-lost echo wait)");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertEquals(
                            "no frame may follow the role-change CLOSE",
                            framesAtClose, rawSocket.sentFrames.size()
                    );
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * A role-change CLOSE parks mid-send with a parser-valid suffix already
     * buffered from the recv that initiated it. Those bytes necessarily
     * predate the server CLOSE, so they cannot contain its echo. The resume
     * path must discard the suffix without parsing it, then recognize only a
     * genuinely post-CLOSE echo from a later receive.
     */
    @Test
    public void testParkedRoleChangeCloseResumeDiscardsPreCloseBufferedSuffix() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabl (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabl", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabl", 200L, 2_000_000L));
                byte[] ping = createMaskedFrame(WebSocketOpcode.PING, new byte[0]);
                byte[] preClose = closeEchoFrame();
                byte[] preCloseFlood = new byte[100 * ping.length];
                for (int i = 0; i < 100; i++) {
                    System.arraycopy(ping, 0, preCloseFlood, i * ping.length, ping.length);
                }
                byte[] preCloseSuffix = concat(preClose, preCloseFlood);
                byte[] postCloseEcho = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, ping, preCloseSuffix, postCloseEcho);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains
                    // (send call 1).
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase D: the keepalive PING and parser-valid suffix land
                    // in one recv. The PING re-entry flushes the final durable
                    // ack (send call 2) and exits the deferral into
                    // sendFatalClose, whose CLOSE (send call 3) parks. The
                    // pre-CLOSE suffix remains compacted and unprocessed.
                    rawSocket.throwSlowToReadOnCall = 3;
                    nf.release(ping.length + preCloseSuffix.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (parked role-change CLOSE)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertFalse(
                            "test setup: echo wait must not be armed while the CLOSE tail is parked",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "test setup: the pre-CLOSE suffix must be buffered, unprocessed",
                            preCloseSuffix.length, state.getRecvBufferLen()
                    );

                    // Phase E: resumeSend flushes the CLOSE tail and arms the
                    // echo wait. Parsing the buffered suffix would both exceed
                    // the worker budget and falsely accept its leading CLOSE as
                    // an echo, even though recv returned it before the server
                    // sent CLOSE. The resume must discard the whole suffix.
                    processor.resumeSend(context);
                    Assert.assertTrue("the resumed server CLOSE must arm the echo wait", state.isAwaitingCloseEcho());
                    Assert.assertEquals("the pre-CLOSE buffered suffix must be discarded", 0, state.getRecvBufferLen());

                    // Phase F: only a CLOSE received after the server CLOSE can
                    // complete the handshake.
                    completeCloseEcho(processor, context, nf, postCloseEcho.length);

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The OTHER frame kind that can park into a resume-close state: the close
     * RESPONSE to a client-initiated CLOSE, blocked mid-send while a
     * role-change close deferral happens to be armed. The client's CLOSE is
     * already consumed, so the RFC 6455 handshake is complete the moment the
     * response tail flushes: the resume path must tear the connection down
     * immediately (s5.5.1: the server closes TCP first) and must NOT arm the
     * close-echo wait -- no echo can ever arrive. The pre-fix code parked
     * both frame kinds in one state (RESUME_CLOSE), and the resume branch's
     * eligibility flags (durable-ack mode, deferral armed, uploads covered)
     * could not tell them apart: it armed a wait for a handshake that was
     * already complete, stranding the connection until the idle reaper.
     */
    @Test
    public void testParkedCloseResponseResumeMustDisconnectWithoutEchoWait() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabm (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabm", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabm", 200L, 2_000_000L));
                // the client's VOLUNTARY close (Sender.close() during
                // failover), not an echo -- the server has sent no CLOSE yet
                byte[] clientClose = clientCloseFrame();
                byte[] wire = concat(frame0, frame1, clientClose);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                long sendBuf = buffers.sendBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains
                    // (send call 1).
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: in-place demote. seq=1 is gate-rejected; the
                    // role-change close is deferred awaiting upload coverage.
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: role-change close must be deferred awaiting durable upload coverage",
                            state.isRoleChangeCloseDeferred()
                    );

                    // Phase C: the demote drain completes -- every
                    // eligibility flag the resume branch consults is now
                    // true, which is exactly what made the conflated state
                    // dangerous.
                    durableWatermark.set(Long.MAX_VALUE);

                    // Phase D: the client closes voluntarily. handleClose
                    // flushes the final durable ack (send call 2), then the
                    // close response (send call 3) parks mid-send.
                    rawSocket.throwSlowToReadOnCall = 3;
                    nf.release(clientClose.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException (parked close response)");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertEquals(
                            "test setup: the parked frame must be recorded as a close RESPONSE"
                                    + " (SEND_STATE_RESUME_CLOSE_RESPONSE), distinct from a parked fatal CLOSE",
                            11, state.getSendState()
                    );

                    // Phase E: the dispatcher fires resumeSend; the response
                    // tail flushes and the handshake is complete. The resume
                    // path must disconnect NOW and must not arm the echo
                    // wait: the client's CLOSE was consumed in Phase D, so no
                    // echo can ever arrive, and the recv-driven expiry poll
                    // would never run against a conformant post-close client.
                    try {
                        processor.resumeSend(context);
                        Assert.fail("Expected ServerDisconnectException: the close response tail completes the"
                                + " client-initiated close handshake; arming an echo wait here waits for a"
                                + " frame that can never arrive");
                    } catch (ServerDisconnectException expected) {
                    }
                    Assert.assertFalse(
                            "no close-echo wait may be armed for a client-initiated close",
                            state.isAwaitingCloseEcho()
                    );

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, 1000 /* NORMAL_CLOSURE */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The stale-CLOSE case: a voluntary client CLOSE (NORMAL_CLOSURE, what
     * {@code WebSocketClient.close()} sends before disconnecting) is already
     * queued in the kernel when the demote arms the close-echo wait. The
     * wait-arming discards can only drop bytes already copied into the
     * user-space recv buffer; the older client CLOSE arrives intact on the
     * NEXT recv.
     * <p>
     * KNOWN GAP -- this CLOSE is accepted as the echo even though the client
     * sent it before ever seeing the server's CLOSE, so it proves nothing
     * about delivery of the [final durable ack][CLOSE] tail. The role-change
     * CLOSE carries NORMAL_CLOSURE, which is exactly what a voluntary client
     * close sends, so {@code handleClose} cannot tell the two apart. A
     * private-use code (see design/qwp-nack-policy-v2.md) would
     * restore the distinction, but deployed store-and-forward fleets classify
     * any code outside NORMAL_CLOSURE/GOING_AWAY as a poison strike and
     * quarantine the slot, so the discrimination stays unavailable until a
     * capability negotiation gates it. The residual risk is narrow: it needs
     * the producer to close in the same instant as the demote.
     * <p>
     * What this test still pins is the teardown ROUTING. The crossed CLOSE
     * must route through {@code gracefulCloseAndDisconnect} -- one
     * {@code shutdown(SHUT_WR)} plus the bounded pre-close drain -- and not
     * through a bare {@code ServerDisconnectException} that closes the fd
     * over the concurrent writer's unread bytes and RSTs the peer, which
     * would destroy the very tail whose delivery is already unproven here.
     */
    @Test
    public void testStaleClientCloseQueuedBeforeDemoteTearsDownGracefully() throws Exception {
        final LogCapture capture = new LogCapture();
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tabsc (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabsc", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tabsc", 200L, 2_000_000L));
                // the client's VOLUNTARY close, sent (and kernel-queued)
                // BEFORE the server's role-change CLOSE goes out
                byte[] staleClientClose = clientCloseFrame();
                byte[] wire = concat(frame0, frame1, staleClientClose);

                // ShutdownableNetworkFacade, not the plain one: the teardown
                // assertions in phase C observe shutdown(SHUT_WR), which the
                // plain facade would fail on the synthetic fd.
                ShutdownableNetworkFacade nf = new ShutdownableNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);

                    // Phase A: PRIMARY. seq=0 commits; cumulative ACK drains.
                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue("test setup: cumulative ACK must have drained", state.isSendReady());

                    // Phase B: uploads already caught up; the in-place demote
                    // gate-rejects seq=1 and the role-change close completes
                    // on the first attempt: [durable ack][CLOSE] go out and
                    // the echo wait arms. The stale client CLOSE is NOT in
                    // this recv chunk -- it sits behind, exactly like bytes
                    // still queued in the kernel that the wait-arming
                    // recv-buffer discard cannot reach.
                    durableWatermark.set(Long.MAX_VALUE);
                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(
                            "test setup: connection must await the client's close echo",
                            state.isAwaitingCloseEcho()
                    );
                    Assert.assertEquals(
                            "test setup: the stale client CLOSE must not be in the recv buffer when the wait arms",
                            0, state.getRecvBufferLen()
                    );

                    // Phase C: the next recv surfaces the pre-demote client
                    // CLOSE. The connection must tear down (crossing closes
                    // complete the handshake; the client sends nothing more)
                    // -- but the teardown must NOT claim the client consumed
                    // the durable-ack/CLOSE tail: it never saw either.
                    //
                    // The flood models the concurrent client writer that put
                    // bytes on the wire BEHIND its CLOSE: once the scripted
                    // CLOSE is consumed, every further recv returns a full
                    // buffer, so our receive queue is non-empty at teardown
                    // time -- the only situation in which the fd close turns
                    // abortive. The 64-read allowance keeps an unbounded
                    // server-side drain failing the count assertion below
                    // instead of hanging the suite.
                    nf.startFlood(64, null, 0);
                    final int floodReadsBeforeCrossedClose = nf.floodReadsObserved();
                    final int shutdownWritesBeforeCrossedClose = nf.shutdownWriteCalls();
                    capture.start();
                    try {
                        nf.release(staleClientClose.length);
                        try {
                            processor.resumeRecv(context);
                            Assert.fail("Expected ServerDisconnectException on the crossed client CLOSE");
                        } catch (ServerDisconnectException expected) {
                        }
                        drainLogQueue(capture, "sentinel: stale client close done");
                        // The crossed CLOSE is indistinguishable from a genuine
                        // echo (both carry NORMAL_CLOSURE), so it completes the
                        // wait. Pinned so the KNOWN GAP in the javadoc stays
                        // visible: if a future capability negotiation puts a
                        // distinct role-change code on the wire, this assertion
                        // flips back to assertNotLogged plus a crossed-close
                        // alarm.
                        capture.assertLogged("role-change close handshake complete");
                    } finally {
                        capture.stop();
                    }

                    // The teardown ROUTING, not just its diagnostic: the
                    // crossed close must go through
                    // gracefulCloseAndDisconnect, which half-closes and then
                    // drains what the concurrent writer left queued. A bare
                    // ServerDisconnectException does neither, and close(2)
                    // over unread inbound bytes emits RST -- destroying the
                    // [final durable ack][CLOSE] tail whose delivery this
                    // branch already reports as unconfirmed.
                    Assert.assertEquals(
                            "ABORTIVE CLOSE: the crossed client CLOSE tore the connection down without a"
                                    + " write-side half-close, so the fd close cannot put FIN ahead of it",
                            1, nf.shutdownWriteCalls() - shutdownWritesBeforeCrossedClose
                    );
                    Assert.assertEquals(
                            "ABORTIVE CLOSE: the crossed-close teardown must run the complete bounded pre-close"
                                    + " drain over the concurrent writer's bytes; 0 reads mean the fd closes with"
                                    + " unread inbound data still queued and the peer gets RST instead of FIN",
                            QwpIngressUpgradeProcessor.GRACEFUL_CLOSE_DRAIN_READ_BUDGET,
                            nf.floodReadsObserved() - floodReadsBeforeCrossedClose
                    );

                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE /* 1000 */);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    @Test
    public void testDescribeCompletesDeferredRoleChangeCloseWithDurableAck() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_desc_defer (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_desc_defer", 100L, 1_000_000L));
                byte[] frame1 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_desc_defer", 200L, 2_000_000L));
                byte[] describe = createMaskedFrame(WebSocketOpcode.BINARY, QwpSchemaProtocol.encodeDescribe(7, "tab_desc_defer"));
                byte[] echo = closeEchoFrame();
                byte[] wire = concat(frame0, frame1, describe, echo);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);
                    state.setSchemaEnabled(true);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue(state.isSendReady());

                    readOnly.set(true);
                    drive(processor, context, nf, frame1.length);
                    Assert.assertTrue(state.isRoleChangeCloseDeferred());

                    durableWatermark.set(Long.MAX_VALUE);
                    drive(processor, context, nf, describe.length);
                    Assert.assertTrue(
                            "DESCRIBE must complete deferred role-change close instead of leaving the socket open",
                            state.isAwaitingCloseEcho()
                    );

                    completeCloseEcho(processor, context, nf, echo.length);
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    @Test
    public void testResumedSchemaReplyTriggersRoleChangeCloseAfterInPlaceDemote() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicLong durableWatermark = new AtomicLong(-1L);
            final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);

            execute("create table tab_resume_schema (v long, ts timestamp) timestamp(ts) partition by day wal");

            try (CairoEngine demotableEngine = newEngineWithRegistry(readOnly, durableWatermark)) {
                QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(demotableEngine, httpConfig);

                byte[] frame0 = createMaskedFrame(WebSocketOpcode.BINARY, oneRowMessage("tab_resume_schema", 100L, 1_000_000L));
                byte[] describe = createMaskedFrame(WebSocketOpcode.BINARY, QwpSchemaProtocol.encodeDescribe(9, "tab_resume_schema"));
                byte[] echo = closeEchoFrame();
                byte[] wire = concat(frame0, describe, echo);

                PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
                NativeSocketBuffers buffers = new NativeSocketBuffers();
                long recvBuf = buffers.recvBuffer;
                BlockingRecordingRawSocket rawSocket = buffers.socket;
                try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                    QwpIngressProcessorState state = setupState(httpConfig, context, demotableEngine);
                    state.setSchemaEnabled(true);

                    drive(processor, context, nf, frame0.length);
                    Assert.assertTrue(state.isSendReady());

                    // Call 1 sent the cumulative ACK; block call 2 (the SCHEMA reply) to enter SEND_STATE_RESUME_SCHEMA.
                    rawSocket.throwSlowToReadOnCall = 2;
                    nf.release(describe.length);
                    try {
                        processor.resumeRecv(context);
                        Assert.fail("Expected PeerIsSlowToReadException on blocked SCHEMA reply");
                    } catch (PeerIsSlowToReadException expected) {
                    }
                    Assert.assertFalse(state.isSendReady());

                    readOnly.set(true);
                    durableWatermark.set(Long.MAX_VALUE);

                    processor.resumeSend(context);
                    Assert.assertTrue(
                            "SEND_STATE_RESUME_SCHEMA must trigger role-change close after in-place demote",
                            state.isAwaitingCloseEcho()
                    );

                    completeCloseEcho(processor, context, nf, echo.length);
                    assertFinalDurableAckPrecedesClose(rawSocket.sentFrames, WebSocketCloseCode.NORMAL_CLOSURE);
                    assertCloseIsFinalFrame(rawSocket.sentFrames);
                } finally {
                    buffers.close();
                }
            }
        });
    }

    /**
     * The close-echo handshake's outbound half: after our CLOSE frame nothing
     * else may go out -- not a pong for a stray PING, not a close response
     * for the client's echo, not a late ack (RFC 6455: no frames after
     * CLOSE). The CLOSE must be the last recorded outbound frame.
     */
    private static void assertCloseIsFinalFrame(ObjList<byte[]> frames) {
        int closeIdx = indexOfCloseFrame(frames);
        Assert.assertTrue("CLOSE frame must be sent", closeIdx >= 0);
        Assert.assertEquals(
                "no frame may follow the CLOSE frame (RFC 6455); the close-echo wait must not answer"
                        + " pings, respond to the client's echo, or flush further acks",
                frames.size() - 1, closeIdx
        );
    }

    /**
     * The invariant all tests assert: durable coverage was confirmed at
     * close time, so a {@code STATUS_DURABLE_ACK} frame must precede the
     * CLOSE frame in the outbound frame log.
     */
    private static void assertFinalDurableAckPrecedesClose(ObjList<byte[]> frames, int expectedCloseCode) {
        int closeIdx = indexOfCloseFrame(frames);
        Assert.assertTrue("CLOSE frame must be sent on resume", closeIdx >= 0);
        Assert.assertEquals(
                "CLOSE frame must carry the deferred close code",
                expectedCloseCode, closeCode(frames.getQuick(closeIdx))
        );

        int durableIdx = indexOfDurableAckFrame(frames);
        Assert.assertTrue(
                "STALE REPLAY WATERMARK: the registry's durable-upload watermark covered every"
                        + " committed seqTxn at close time, but no STATUS_DURABLE_ACK frame precedes the"
                        + " CLOSE (durableAckFrameIndex=" + durableIdx + ", closeFrameIndex=" + closeIdx
                        + ", framesSent=" + frames.size() + "); a durable-ack store-and-forward client"
                        + " advances its replay/trim watermark only on STATUS_DURABLE_ACK frames, so on"
                        + " reconnect it replays batches the server already owns -- duplicates on tables"
                        + " without DEDUP UPSERT KEYS",
                durableIdx >= 0 && durableIdx < closeIdx
        );
    }

    private static int closeCode(byte[] closeFrame) {
        // small unmasked server frame: 2-byte header, close code big-endian
        return ((closeFrame[2] & 0xFF) << 8) | (closeFrame[3] & 0xFF);
    }

    /**
     * A client CLOSE echo: the server's role-change close code
     * (NORMAL_CLOSURE, 1000), big-endian payload, masked like every client
     * frame. What {@code WebSocketClient} sends on receipt of the server's
     * CLOSE (RFC 6455 s5.5.1 echoes the received code verbatim), before
     * dispatching the close to its handler.
     * <p>
     * Byte-identical to {@link #clientCloseFrame()} by design: the role-change
     * CLOSE carries the same code a voluntary client close sends, so the
     * server cannot tell them apart. Kept as a separate helper because the
     * call sites mean different things, and because a capability-gated
     * role-change code would make them differ again.
     */
    private static byte[] closeEchoFrame() {
        return createMaskedFrame(WebSocketOpcode.CLOSE, new byte[]{0x03, (byte) 0xE8});
    }

    /**
     * A voluntary client CLOSE: NORMAL_CLOSURE (1000), big-endian payload,
     * masked like every client frame. What {@code WebSocketClient.close()}
     * sends before disconnecting. Carries no delivery proof, but is
     * byte-identical to {@link #closeEchoFrame()} and so completes the
     * close-echo wait anyway -- see the KNOWN GAP on
     * {@code testStaleClientCloseQueuedBeforeDemoteTearsDownGracefully}.
     */
    private static byte[] clientCloseFrame() {
        return createMaskedFrame(WebSocketOpcode.CLOSE, new byte[]{0x03, (byte) 0xE8});
    }

    /**
     * Feeds the client's CLOSE echo and asserts the handshake completes: the
     * dispatch path surfaces {@code ServerDisconnectException}, which is what
     * makes the framework tear the connection down -- now provably after the
     * client consumed the final durable ack that preceded our CLOSE.
     */
    private static void completeCloseEcho(
            QwpIngressUpgradeProcessor processor,
            HttpConnectionContext context,
            PhasedNetworkFacade nf,
            int echoLength
    ) {
        nf.release(echoLength);
        try {
            processor.resumeRecv(context);
            Assert.fail("Expected ServerDisconnectException on the client's close echo");
        } catch (ServerDisconnectException expected) {
        } catch (Exception e) {
            throw new AssertionError("unexpected exception on close echo", e);
        }
    }

    private static byte[] concat(byte[]... arrays) {
        int len = 0;
        for (byte[] a : arrays) {
            len += a.length;
        }
        byte[] out = new byte[len];
        int pos = 0;
        for (byte[] a : arrays) {
            System.arraycopy(a, 0, out, pos, a.length);
            pos += a.length;
        }
        return out;
    }

    /**
     * Like {@link #createMaskedFrame}, but with FIN clear: the leading
     * fragment of a fragmented client message, as produced by a WebSocket
     * intermediary that splits frames.
     */
    private static byte[] createMaskedFragmentFrame(int opcode, byte[] payload) {
        byte[] frame = createMaskedFrame(opcode, payload);
        frame[0] &= 0x7F; // clear FIN
        return frame;
    }

    private static byte[] createMaskedFrame(int opcode, byte[] payload) {
        // all test frames are tiny; single-byte payload length is sufficient
        assert payload.length <= 125;
        byte[] frame = new byte[2 + 4 + payload.length];
        int offset = 0;
        frame[offset++] = (byte) (0x80 | (opcode & 0x0F));
        frame[offset++] = (byte) (0x80 | payload.length);
        System.arraycopy(DEFAULT_MASK_KEY, 0, frame, offset, 4);
        offset += 4;
        for (int i = 0; i < payload.length; i++) {
            frame[offset + i] = (byte) (payload[i] ^ DEFAULT_MASK_KEY[i % 4]);
        }
        return frame;
    }

    private static byte[] createMaskedLargeFrame(int payloadLength) {
        byte[] frame = new byte[14 + payloadLength];
        frame[0] = (byte) (0x80 | WebSocketOpcode.BINARY);
        frame[1] = (byte) (0x80 | 127);
        for (int i = 0; i < Long.BYTES; i++) {
            frame[2 + i] = (byte) ((long) payloadLength >>> (Long.SIZE - Byte.SIZE * (i + 1)));
        }
        System.arraycopy(DEFAULT_MASK_KEY, 0, frame, 10, DEFAULT_MASK_KEY.length);
        return frame;
    }

    /**
     * QuestDB logging is asynchronous: {@code LOG.error()} enqueues and a
     * single writer job drains. Every level the console writer subscribes to
     * shares its one ring, so an ADVISORY sentinel logged AFTER the action
     * queues behind every earlier ERROR record, and waiting for it guarantees
     * the writer has drained them -- making assertLogged/assertNotLogged
     * race-free without a blind timeout. advisory() waits for a ring slot,
     * so the sentinel itself cannot be dropped the way a plain error() can.
     */
    private static void drainLogQueue(LogCapture capture, String sentinel) {
        SENTINEL_LOG.advisory().$(sentinel).$();
        capture.waitFor(sentinel);
    }

    private static void drive(
            QwpIngressUpgradeProcessor processor,
            HttpConnectionContext context,
            PhasedNetworkFacade nf,
            int bytes
    ) throws Exception {
        nf.release(bytes);
        try {
            processor.resumeRecv(context);
        } catch (PeerIsSlowToWriteException e) {
            // all released bytes consumed; the dispatcher would re-arm for read
        }
    }

    @SuppressWarnings("unchecked")
    private static LocalValue<QwpIngressProcessorState> getLV() throws Exception {
        Field lvField = QwpIngressUpgradeProcessor.class.getDeclaredField("LV");
        lvField.setAccessible(true);
        return (LocalValue<QwpIngressProcessorState>) lvField.get(null);
    }

    /**
     * Index of the first CLOSE frame in the outbound log, or -1.
     */
    private static int indexOfCloseFrame(ObjList<byte[]> frames) {
        for (int i = 0, n = frames.size(); i < n; i++) {
            byte[] f = frames.getQuick(i);
            if (f.length >= 4 && (f[0] & 0x0F) == WebSocketOpcode.CLOSE) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Index of the first server-to-client BINARY frame whose payload status
     * byte is {@code STATUS_OK} (a cumulative ACK), or -1. Server frames are
     * unmasked and small in these tests, so the payload starts at offset 2.
     */
    private static int indexOfCumulativeAckFrame(ObjList<byte[]> frames) {
        for (int i = 0, n = frames.size(); i < n; i++) {
            byte[] f = frames.getQuick(i);
            if (f.length >= 3
                    && (f[0] & 0x0F) == WebSocketOpcode.BINARY
                    && (f[1] & 0x80) == 0
                    && (f[1] & 0x7F) < 126
                    && f[2] == QwpConstants.STATUS_OK) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Index of the first server-to-client BINARY frame whose payload status
     * byte is {@code STATUS_DURABLE_ACK}, or -1. Server frames are unmasked
     * and small in these tests, so the payload starts at offset 2.
     */
    private static int indexOfDurableAckFrame(ObjList<byte[]> frames) {
        for (int i = 0, n = frames.size(); i < n; i++) {
            byte[] f = frames.getQuick(i);
            if (f.length >= 3
                    && (f[0] & 0x0F) == WebSocketOpcode.BINARY
                    && (f[1] & 0x80) == 0
                    && (f[1] & 0x7F) < 126
                    && f[2] == QwpConstants.STATUS_DURABLE_ACK) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Index of the first server-to-client BINARY frame whose payload status
     * byte is {@code STATUS_LOCAL_DURABLE_ACK}, or -1. Server frames are
     * unmasked and small in these tests, so the payload starts at offset 2.
     */
    private static int indexOfLocalDurableAckFrame(ObjList<byte[]> frames) {
        for (int i = 0, n = frames.size(); i < n; i++) {
            byte[] f = frames.getQuick(i);
            if (f.length >= 3
                    && (f[0] & 0x0F) == WebSocketOpcode.BINARY
                    && (f[1] & 0x80) == 0
                    && (f[1] & 0x7F) < 126
                    && f[2] == QwpConstants.STATUS_LOCAL_DURABLE_ACK) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Engine whose read-only mode and durable-upload watermark are test-owned
     * knobs. The registry treats the watermark as global: any dir name
     * reports the same durably-uploaded seqTxn, mirroring "uploads lag"
     * ({@code -1}) vs "uploads caught up" ({@code Long.MAX_VALUE}).
     */
    private static CairoEngine newEngineWithRegistry(AtomicBoolean readOnly, AtomicLong durableWatermark) {
        return newEngineWithRegistry(readOnly, durableWatermark, null);
    }

    private static CairoEngine newEngineWithRegistry(
            AtomicBoolean readOnly,
            AtomicLong durableWatermark,
            AtomicInteger registryLookups
    ) {
        return newEngineWithRegistry(readOnly, durableWatermark, registryLookups, null);
    }

    private static CairoEngine newEngineWithCeilingRegistry(
            AtomicBoolean readOnly,
            AtomicLong durableWatermark,
            AtomicLong replicatedCeiling
    ) {
        return new CairoEngine(new DefaultTestCairoConfiguration(root)) {
            private final DurableAckRegistry testRegistry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return -1L;
                }

                @Override
                public long getReplicatedDurableCeiling(CharSequence tableDirName) {
                    return replicatedCeiling.get();
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    return durableWatermark.get();
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return !DurabilityTier.hasLocal(tiers);
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };

            @Override
            public @NotNull DurableAckRegistry getDurableAckRegistry() {
                return testRegistry;
            }

            @Override
            public boolean isReadOnlyMode() {
                return readOnly.get();
            }
        };
    }

    /**
     * {@code localDurableWatermark == null} models a registry without a local
     * tier: it refuses any tier set containing LOCAL and reports no local
     * progress. A non-null watermark grants LOCAL|REPLICATED, as Enterprise's
     * upload-backed registry does on an eligible primary, and reports that
     * global local-fsync frontier for every dir name.
     */
    private static CairoEngine newEngineWithRegistry(
            AtomicBoolean readOnly,
            AtomicLong durableWatermark,
            AtomicInteger registryLookups,
            AtomicLong localDurableWatermark
    ) {
        return new CairoEngine(new DefaultTestCairoConfiguration(root)) {
            private final DurableAckRegistry testRegistry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return localDurableWatermark != null ? localDurableWatermark.get() : -1L;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    if (registryLookups != null) {
                        registryLookups.incrementAndGet();
                    }
                    return durableWatermark.get();
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return localDurableWatermark != null || !DurabilityTier.hasLocal(tiers);
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };

            @Override
            public @NotNull DurableAckRegistry getDurableAckRegistry() {
                return testRegistry;
            }

            @Override
            public boolean isReadOnlyMode() {
                return readOnly.get();
            }
        };
    }

    /**
     * QWP v1 message: one row into {@code tableName}, schema
     * [{@code v} LONG, {@code ""} TIMESTAMP (designated)].
     */
    private static byte[] oneRowMessage(String tableName, long value, long tsMicros) {
        int nameLen = tableName.length();
        byte[] payload = new byte[26 + nameLen];
        int i = 0;
        // table header
        payload[i++] = (byte) nameLen; // table name length (varint)
        for (int c = 0; c < nameLen; c++) {
            payload[i++] = (byte) tableName.charAt(c);
        }
        payload[i++] = 1; // rowCount (varint)
        payload[i++] = 2; // columnCount (varint)
        // schema
        payload[i++] = 1; // column name length (varint)
        payload[i++] = 'v';
        payload[i++] = QwpConstants.TYPE_LONG;
        payload[i++] = 0; // empty name = designated timestamp
        payload[i++] = QwpConstants.TYPE_TIMESTAMP;
        // column data: v
        payload[i++] = 0; // no null bitmap
        i = writeLeLong(payload, i, value);
        // column data: designated timestamp
        payload[i++] = 0; // no null bitmap
        writeLeLong(payload, i, tsMicros);

        byte[] message = new byte[QwpConstants.HEADER_SIZE + payload.length];
        message[0] = 'Q';
        message[1] = 'W';
        message[2] = 'P';
        message[3] = '1';
        message[4] = QwpConstants.VERSION;
        message[5] = 0; // flags
        message[6] = 1; // tableCount lo
        message[7] = 0; // tableCount hi
        message[8] = (byte) payload.length;
        message[9] = 0;
        message[10] = 0;
        message[11] = 0;
        System.arraycopy(payload, 0, message, QwpConstants.HEADER_SIZE, payload.length);
        return message;
    }

    /**
     * Same as {@link #setupState}, but the state's deferral clock is the
     * test-owned {@code nowMicros[0]}, so the grace deadline
     * ({@link QwpIngressProcessorState#ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS})
     * can be crossed deterministically. Clock-override pattern from
     * {@code QwpIngressProcessorStateTest#testRoleChangeCloseDeferralLifecycle}.
     */
    private static QwpIngressProcessorState setupClockedState(
            HttpFullFatServerConfiguration httpConfig,
            TestableContext context,
            CairoEngine engine,
            long[] nowMicros
    ) throws Exception {
        LineHttpProcessorConfiguration lineConfig =
                new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> nowMicros[0];
                    }
                };
        QwpIngressProcessorState state = new QwpIngressProcessorState(
                RECV_BUFFER_SIZE,
                httpConfig.getSendBufferSize(),
                engine,
                lineConfig
        );
        state.of(-1, AllowAllSecurityContext.INSTANCE);
        // durable-ack opt-in, as negotiated via X-QWP-Request-Durable-Ack
        state.setDurableAckEnabled(true);
        // This harness's registry (newEngineWithRegistry) models only the
        // uploaded tier (getReplicatedDurableSeqTxn), with no local tracking,
        // so the connection must negotiate REPLICATED for
        // collectDurableProgress to read that tier. The harness builds the
        // state directly, bypassing the handshake in
        // QwpIngressUpgradeProcessor, and pins the tier that negotiation of
        // the X-QWP-Request-Durable-Ack header would resolve.
        state.setDurableAckTiers(DurabilityTier.REPLICATED);
        getLV().set(context, state);
        return state;
    }

    private static QwpIngressProcessorState setupState(
            HttpFullFatServerConfiguration httpConfig,
            TestableContext context,
            CairoEngine engine
    ) throws Exception {
        QwpIngressProcessorState state = new QwpIngressProcessorState(
                RECV_BUFFER_SIZE,
                httpConfig.getSendBufferSize(),
                engine,
                httpConfig.getLineHttpProcessorConfiguration()
        );
        state.of(-1, AllowAllSecurityContext.INSTANCE);
        // durable-ack opt-in, as negotiated via X-QWP-Request-Durable-Ack
        state.setDurableAckEnabled(true);
        // This harness's registry (newEngineWithRegistry) models only the
        // uploaded tier (getReplicatedDurableSeqTxn), with no local tracking,
        // so the connection must negotiate REPLICATED for
        // collectDurableProgress to read that tier. The harness builds the
        // state directly, bypassing the handshake in
        // QwpIngressUpgradeProcessor, and pins the tier that negotiation of
        // the X-QWP-Request-Durable-Ack header would resolve.
        state.setDurableAckTiers(DurabilityTier.REPLICATED);
        getLV().set(context, state);
        return state;
    }

    private static int writeLeLong(byte[] buf, int offset, long value) {
        for (int i = 0; i < 8; i++) {
            buf[offset++] = (byte) (value >>> (i * 8));
        }
        return offset;
    }

    /**
     * Owns the paired native receive/send buffers and recording raw socket
     * shared by the integration fixtures. Constructor rollback and close keep
     * allocation error paths identical across every test.
     * <p>
     * The rollback matters because {@code Unsafe.malloc} is fallible: a failed
     * second malloc (or scaffolding construction) must not strand the first --
     * {@code assertMemoryLeak} can detect but not free an address lost by setup.
     * Tests needing a recv buffer other than {@link #RECV_BUFFER_SIZE} pass the
     * size rather than hand-inlining the same guard.
     */
    private static final class NativeSocketBuffers implements AutoCloseable {
        private final long recvBuffer;
        private final int recvBufferSize;
        private final BlockingRecordingRawSocket socket;
        private final long sendBuffer;

        private NativeSocketBuffers() {
            this(RECV_BUFFER_SIZE);
        }

        private NativeSocketBuffers(int recvBufferSize) {
            this.recvBufferSize = recvBufferSize;
            long recv = 0L;
            long send = 0L;
            try {
                recv = Unsafe.malloc(recvBufferSize, MemoryTag.NATIVE_DEFAULT);
                send = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                recvBuffer = recv;
                sendBuffer = send;
                socket = new BlockingRecordingRawSocket(send, SEND_BUFFER_SIZE);
            } catch (Throwable t) {
                if (recv != 0L) {
                    Unsafe.free(recv, recvBufferSize, MemoryTag.NATIVE_DEFAULT);
                }
                if (send != 0L) {
                    Unsafe.free(send, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
                throw t;
            }
        }

        @Override
        public void close() {
            Unsafe.free(recvBuffer, recvBufferSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sendBuffer, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Captures every frame the server sends, in order, and can simulate a
     * slow client by throwing {@link PeerIsSlowToReadException} on the Nth
     * send. The blocked frame is still recorded BEFORE the throw: in the real
     * framework, {@code PeerIsSlowToReadException} from
     * {@code HttpRawSocket.send} means the bytes are queued in the framework
     * buffer and WILL be delivered by {@code resumeResponseSend} — the frame
     * is delayed, not dropped. Recording before the throw therefore models the
     * final outbound frame sequence after all continuations resume.
     */
    private static class BlockingRecordingRawSocket implements HttpRawSocket {
        final ObjList<byte[]> sentFrames = new ObjList<>();
        private final long bufferAddress;
        private final int bufferSize;
        // When set, the observed send of a server CLOSE frame flips this
        // watermark to Long.MAX_VALUE. The CLOSE leaves sendFatalClose AFTER
        // the final durable-ack flush (T1) and BEFORE the eligibility check
        // (T2), so this reproduces the (T1, T2] registry-advance race
        // deterministically -- no fragile call-counting.
        AtomicLong flipWatermarkToMaxOnCloseSend;
        int sendCallCount;
        int throwSlowToReadOnCall = -1;
        int throwSlowToReadOnSecondCall = -1;

        BlockingRecordingRawSocket(long bufferAddress, int bufferSize) {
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
        public void send(int size) throws PeerDisconnectedException, PeerIsSlowToReadException {
            byte[] copy = new byte[size];
            for (int i = 0; i < size; i++) {
                copy[i] = Unsafe.getByte(bufferAddress + i);
            }
            sentFrames.add(copy);
            if (flipWatermarkToMaxOnCloseSend != null
                    && size >= 1
                    && (copy[0] & 0x0F) == WebSocketOpcode.CLOSE) {
                flipWatermarkToMaxOnCloseSend.set(Long.MAX_VALUE);
            }
            if (++sendCallCount == throwSlowToReadOnCall
                    || sendCallCount == throwSlowToReadOnSecondCall) {
                throw PeerIsSlowToReadException.INSTANCE;
            }
        }
    }

    /**
     * {@link PhasedNetworkFacade} whose {@code shutdown(SHUT_WR)} succeeds.
     * <p>
     * The plain facade inherits {@link NetworkFacadeImpl#shutdown}, which fails
     * on the fixtures' synthetic {@code fd=-1}. That failure makes
     * {@code gracefulCloseAndDrain} throw {@code ServerDisconnectException}
     * before it can arm the drain -- rendering it INDISTINGUISHABLE from
     * {@code gracefulCloseAndDisconnect}, which throws unconditionally. Any
     * test asserting which teardown a close takes must use this facade, or it
     * silently passes for both. ({@code beginCloseEchoWaitIfEligible}'s arming
     * half-close is deliberately best-effort, so the echo-wait fixtures on the
     * plain facade still enter the wait.)
     * <p>
     * It also counts the write-side half-closes, the other half of the
     * observable teardown boundary: a teardown that closes the fd without a
     * {@code shutdown(SHUT_WR)} cannot put FIN ahead of the close.
     * <p>
     * {@link #observeSends} additionally ORDERS the half-close against the
     * outbound frame log: it snapshots what the recording raw socket had
     * already sent at the first {@code shutdown(SHUT_WR)}. Nothing else can
     * pin that order, because the fixtures send through a recording double
     * that never touches a socket and therefore cannot fail with EPIPE the way
     * a real half-closed write side would.
     */
    private static class ShutdownableNetworkFacade extends PhasedNetworkFacade {
        private int lastSentOpcodeAtFirstShutdownWrite = -1;
        private BlockingRecordingRawSocket sendObserver;
        private int sentFramesAtFirstShutdownWrite = -1;
        private int shutdownWriteCalls;

        ShutdownableNetworkFacade(byte[] data) {
            super(data);
        }

        @Override
        public int shutdown(long fd, int how) {
            if (how == Net.SHUT_WR) {
                if (shutdownWriteCalls == 0 && sendObserver != null) {
                    ObjList<byte[]> sent = sendObserver.sentFrames;
                    sentFramesAtFirstShutdownWrite = sent.size();
                    lastSentOpcodeAtFirstShutdownWrite = sent.size() > 0 ? (sent.getLast()[0] & 0x0F) : -1;
                }
                shutdownWriteCalls++;
            }
            return 0;
        }

        int lastSentOpcodeAtFirstShutdownWrite() {
            return lastSentOpcodeAtFirstShutdownWrite;
        }

        void observeSends(BlockingRecordingRawSocket sendObserver) {
            this.sendObserver = sendObserver;
        }

        int sentFramesAtFirstShutdownWrite() {
            return sentFramesAtFirstShutdownWrite;
        }

        int shutdownWriteCalls() {
            return shutdownWriteCalls;
        }
    }

    /**
     * Plain socket that can claim a pending TLS write, modeling an encrypted
     * socket whose {@code send} reported completion while the tail of the record
     * is still in its internal buffer (see {@code JavaTlsClientSocket.send},
     * which returns the full plaintext length after a partial
     * {@code writeToSocket}). Server-side TLS sockets are not in this tree, so
     * this is the narrowest double that exercises the one contract the arming
     * half-close depends on: {@code Socket.wantsTlsWrite()}.
     * <p>
     * It deliberately does NOT claim {@code supportsTls()}: the inherited
     * {@code PlainSocket.startTlsSession} throws, and
     * {@code HttpConnectionContext.doInit} calls it on every socket that
     * advertises TLS support. No fixture calls {@code context.init()} today, so
     * the override was inert -- and a landmine for the first one that does.
     */
    private static class PendingTlsWriteSocket extends PlainSocket {
        private boolean hasPendingTlsWrite;

        PendingTlsWriteSocket(NetworkFacade nf, Log log) {
            super(nf, log);
        }

        @Override
        public boolean wantsTlsWrite() {
            return hasPendingTlsWrite;
        }

        void setPendingTlsWrite(boolean hasPendingTlsWrite) {
            this.hasPendingTlsWrite = hasPendingTlsWrite;
        }
    }

    /**
     * Network facade that releases the client's wire bytes in explicit phases
     * so the engine's read-only flag and the registry watermark can be
     * flipped between frames -- the demote/backpressure race distilled to its
     * deterministic core.
     */
    private static class PhasedNetworkFacade extends NetworkFacadeImpl {
        private final byte[] data;
        private long advanceClockPerFloodRead;
        private long[] floodClock;
        private long floodBytesServed;
        private int floodReadsObserved;
        private int floodReadsRemaining;
        private int limit;
        private boolean peerClosed;
        private int pos;

        PhasedNetworkFacade(byte[] data) {
            this.data = data;
        }

        @Override
        public void close(long fd, Log log) {
            // no-op for test
        }

        @Override
        public int recvRaw(long fd, long buffer, int bufferLen) {
            if (pos >= limit) {
                if (floodReadsRemaining > 0) {
                    floodReadsRemaining--;
                    floodReadsObserved++;
                    floodBytesServed += bufferLen;
                    if (floodClock != null) {
                        floodClock[0] += advanceClockPerFloodRead;
                    }
                    // mid-frame garbage: the sync-lost discard gate never
                    // parses these bytes, it only has to keep consuming them
                    for (int i = 0; i < bufferLen; i++) {
                        Unsafe.putByte(buffer + i, (byte) 0x55);
                    }
                    return bufferLen;
                }
                return peerClosed ? -1 : 0; // peer FIN / would block
            }
            int n = Math.min(bufferLen, limit - pos);
            for (int i = 0; i < n; i++) {
                Unsafe.putByte(buffer + i, data[pos++]);
            }
            return n;
        }

        void closePeer() {
            peerClosed = true;
        }

        long floodBytesServed() {
            return floodBytesServed;
        }

        int floodReadsObserved() {
            return floodReadsObserved;
        }

        int pendingBytes() {
            return limit - pos;
        }

        void release(int bytes) {
            limit = Math.min(data.length, limit + bytes);
        }

        /**
         * Flips the facade into "flooding peer" mode once the scripted wire
         * bytes are exhausted: every recvRaw returns a FULL buffer of
         * unparseable garbage, modeling a peer that keeps the kernel receive
         * buffer non-empty faster than the server can drain it -- the
         * continuously readable socket of the review finding. Bounded by
         * {@code maxReads} so an unbounded server-side drain FAILS the
         * test's read-count assertions instead of hanging the suite. Each
         * flood read may advance the test clock by
         * {@code advancePerRead}, modeling wall-clock time passing while
         * the worker is stuck draining.
         */
        void startFlood(int maxReads, long[] clock, long advancePerRead) {
            floodReadsRemaining = maxReads;
            floodClock = clock;
            advanceClockPerFloodRead = advancePerRead;
        }
    }

    /**
     * Same shape as the contexts in
     * {@code QwpIngressUpgradeProcessorResumeRecvTest}: overrides the I/O
     * access points with the test doubles. {@code resumeResponseSend} is a
     * no-op because the blocked frame's bytes were already captured by
     * {@link BlockingRecordingRawSocket} at the original {@code send} call.
     */
    private static class TestableContext extends HttpConnectionContext {
        private final BlockingRecordingRawSocket rawSocket;
        private final long testRecvBuffer;
        private final int testRecvBufferSize;

        TestableContext(
                HttpServerConfiguration config,
                PhasedNetworkFacade nf,
                BlockingRecordingRawSocket rawSocket,
                long recvBuffer,
                int recvBufferSize
        ) {
            this(config, nf, rawSocket, recvBuffer, recvBufferSize, false);
        }

        TestableContext(
                HttpServerConfiguration config,
                PhasedNetworkFacade nf,
                BlockingRecordingRawSocket rawSocket,
                long recvBuffer,
                int recvBufferSize,
                boolean hasPendingTlsWriteSocket
        ) {
            super(config, (_, log) -> hasPendingTlsWriteSocket
                    ? new PendingTlsWriteSocket(nf, log)
                    : new PlainSocket(nf, log));
            this.rawSocket = rawSocket;
            this.testRecvBuffer = recvBuffer;
            this.testRecvBufferSize = recvBufferSize;
        }

        @Override
        public HttpRawSocket getRawResponseSocket() {
            return rawSocket;
        }

        @Override
        public long getRecvBuffer() {
            return testRecvBuffer;
        }

        @Override
        public int getRecvBufferSize() {
            return testRecvBufferSize;
        }

        @Override
        public void resumeResponseSend() {
            // parked bytes already recorded by BlockingRecordingRawSocket
        }

        PendingTlsWriteSocket pendingTlsWriteSocket() {
            return (PendingTlsWriteSocket) getSocket();
        }
    }
}
