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

import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.std.Os;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.qwp.AbstractQwpBootstrapTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.net.ServerSocket;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * End-to-end tests of QWP replicated durable-ACK handling when a table detaches
 * from all replication destinations mid-stream, driven with the real pinned
 * {@link QwpWebSocketSender} against a live server.
 */
public class QwpReplicatedDurableAckDetachTest extends AbstractQwpBootstrapTest {
    private static final long BASE_TS_MICROS = 1_000_000_000_000L;
    private static final String DETACH_ERROR_PREFIX =
            "cannot acknowledge a write as replicated to a table that replicates nowhere [table=";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testDeferredCommitGroupMultiTableAttributesErrorToTablesFirstFrame() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "def_a", "def_b", "def_c");
                final String dirA = serverMain.getEngine().verifyTableName("def_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("def_b").getDirName();
                final String dirC = serverMain.getEngine().verifyTableName("def_c").getDirName();

                // def_a detaches before its first transaction; def_b and def_c upload cleanly.
                registry.setCeiling(dirA, -1L);
                registry.setReplicatedFrontier(dirB, 1L);
                registry.setReplicatedFrontier(dirC, 1L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, null, "replicated", errorFut::complete);
                try {
                    sender.setDeferCommit(true);
                    final long fsn0 = publishRows(sender, "def_a", 1, 0);
                    // Second deferred frame to def_a must keep fsn0 as def_a's first uncommitted sequence.
                    publishRows(sender, "def_a", 1, 1);
                    publishRows(sender, "def_b", 1, 2);
                    sender.setDeferCommit(false);
                    // Closing frame also writes to def_c, which had no prior deferred rows.
                    sender.table("def_b").longColumn("v", 3).at(BASE_TS_MICROS + 3, ChronoUnit.MICROS);
                    sender.table("def_c").longColumn("v", 4).at(BASE_TS_MICROS + 4, ChronoUnit.MICROS);
                    sender.flushAndGetSequence();

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    assertDetachSchemaMismatch(err, "def_a", 0L, fsn0);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testDroppedUnreplicableTableWhileOtherTableUploadingClearsErrorAndTrimsAll() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-drop-unreplicable").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "drop_a", "drop_b");
                final String dirA = serverMain.getEngine().verifyTableName("drop_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("drop_b").getDirName();

                // drop_a upload is still in flight; drop_b detached at ceiling -1.
                registry.setReplicatedFrontier(dirA, 0L);
                registry.setCeiling(dirB, -1L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                try (QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete)) {
                    commitRows(sender, "drop_a", 2, 0);
                    final long fsn1 = commitRows(sender, "drop_b", 2, 10);

                    final int pollsBefore = registry.getPollCount(dirB);
                    Assert.assertTrue("server must poll drop_b while drop_a is uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirB) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must not fire while drop_a is uploading", errorFut.isDone());

                    // Drop drop_b (sets TABLE_GONE) and finish drop_a's upload.
                    serverMain.execute("DROP TABLE drop_b");
                    registry.setReplicatedFrontier(dirA, 1L);

                    Assert.assertTrue("both frames must trim cleanly after drop_b is dropped and drop_a uploads",
                            sender.awaitAckedFsn(fsn1, 15_000));
                    Assert.assertFalse("no SCHEMA_MISMATCH may fire after drop_b became TABLE_GONE", errorFut.isDone());
                }
                assertCount(serverMain, "drop_a", 2);
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("drop_b"));
            }
        });
    }

    @Test
    public void testRecoveredUnreplicableTableAfterRefusedPipelinedFrameReconnectsAndReplaysWithoutError() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-recover-pipelined").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "rec_a", "rec_b", "rec_c");
                final String dirA = serverMain.getEngine().verifyTableName("rec_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("rec_b").getDirName();
                final String dirC = serverMain.getEngine().verifyTableName("rec_c").getDirName();

                // rec_a is still uploading; rec_b is temporarily unreplicable (ceiling -1).
                registry.setReplicatedFrontier(dirA, 0L);
                registry.setCeiling(dirB, -1L);
                registry.setReplicatedFrontier(dirC, 1L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                try (QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete)) {
                    commitRows(sender, "rec_a", 2, 0);
                    commitRows(sender, "rec_b", 2, 10);

                    final int pollsBefore = registry.getPollCount(dirB);
                    Assert.assertTrue("server must poll rec_b while rec_a is uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirB) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must not fire while rec_a is uploading", errorFut.isDone());

                    // Frame 2 to rec_c arrives while rec_b is unreplicable: refused on the server,
                    // setting hasUnresolvedSequence() without emitting an error response.
                    final long fsn2 = publishRows(sender, "rec_c", 3, 20);
                    final int pollsAfterFrame2 = registry.getPollCount(dirA);
                    Assert.assertTrue("server must keep polling after refusing frame 2",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirA) >= pollsAfterFrame2 + 2, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must not fire while rec_a is uploading", errorFut.isDone());

                    // rec_b recovers (ceiling lifted and upload completes) and rec_a finishes uploading.
                    // The server must send STATUS_DURABLE_ACK for rec_a and rec_b, close cleanly so the
                    // client reconnects and replays only rec_c (fsn2), and never emit terminal SCHEMA_MISMATCH.
                    registry.setCeiling(dirB, Long.MAX_VALUE);
                    registry.setReplicatedFrontier(dirB, 1L);
                    registry.setReplicatedFrontier(dirA, 1L);

                    Assert.assertTrue("all frames including replayed fsn2 must trim cleanly after recovery",
                            sender.awaitAckedFsn(fsn2, 15_000));
                    Assert.assertFalse("terminal SCHEMA_MISMATCH must never fire after recovery", errorFut.isDone());
                }
                assertCount(serverMain, "rec_a", 2);
                assertCount(serverMain, "rec_b", 2);
                assertCount(serverMain, "rec_c", 3);
            }
        });
    }

    @Test
    public void testDualTierLocalAndReplicatedDetachWaitsForOtherTableReplicatedAck() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(true);
            final String sfDir = temp.newFolder("sf-dual-tier-detach").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "dual_a", "dual_b");
                final String dirA = serverMain.getEngine().verifyTableName("dual_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("dual_b").getDirName();

                // dual_a is locally durable right away, but its replicated upload lags behind.
                registry.setLocalFrontier(dirA, 1L);
                registry.setReplicatedFrontier(dirA, 0L);
                registry.setLocalFrontier(dirB, 1L);
                registry.setCeiling(dirB, -1L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "local,replicated", errorFut::complete);
                try {
                    final long fsn0 = commitRows(sender, "dual_a", 2, 0);
                    final long fsn1 = commitRows(sender, "dual_b", 2, 10);

                    final CursorWebSocketSendLoop loop = sender.cursorSendLoopForTest();
                    Assert.assertTrue("additive LOCAL durable ACK must arrive while replicated upload lags",
                            waitFor(() -> loop.getTotalLocalDurableAcks() > 0, 10_000));
                    final int pollsBefore = registry.getPollCount(dirA);
                    Assert.assertTrue("keepalive polls must observe dual_a still uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirA) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must wait for dual_a replicated upload", errorFut.isDone());

                    registry.setReplicatedFrontier(dirA, 1L);
                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("dual_a frame must be trimmed before terminal error", fsn0, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "dual_b", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testMultiTableDetachWaitsForOtherTableDurableAckAndRecoveryHasNoDuplicates() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-multi-table-detach").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "mt_a", "mt_b", "mt_c");
                final String dirA = serverMain.getEngine().verifyTableName("mt_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("mt_b").getDirName();

                // mt_a upload is still in flight; mt_b has detached (ceiling -1).
                registry.setReplicatedFrontier(dirA, 0L);
                registry.setCeiling(dirB, -1L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                final long fsn0;
                final long fsn1;
                try {
                    fsn0 = commitRows(sender, "mt_a", 3, 0);
                    fsn1 = commitRows(sender, "mt_b", 2, 100);

                    final int pollsBefore = registry.getPollCount(dirA);
                    Assert.assertTrue("server must poll durable progress while mt_a is still uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirA) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse(
                            "STATUS_SCHEMA_MISMATCH must not fire before mt_a finishes uploading",
                            errorFut.isDone()
                    );

                    // Frame 2 to mt_c arrives after mt_b became unreplicable while mt_a is still uploading.
                    // The server must refuse it without committing so continuous traffic never stalls the error.
                    publishRows(sender, "mt_c", 4, 200);
                    final int pollsAfterFrame2 = registry.getPollCount(dirA);
                    Assert.assertTrue("server must keep polling after refusing frame 2",
                            waitFor(() -> registry.getPollCount(dirA) >= pollsAfterFrame2 + 2, 10_000));
                    Assert.assertFalse("STATUS_SCHEMA_MISMATCH must still wait for mt_a upload", errorFut.isDone());

                    // Complete mt_a upload: STATUS_DURABLE_ACK(mt_a=1) trims fsn0 before SCHEMA_MISMATCH halts sender.
                    registry.setReplicatedFrontier(dirA, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertTrue("client must receive STATUS_DURABLE_ACK for mt_a before halt",
                            sender.cursorSendLoopForTest().getTotalDurableAcks() > 0);
                    Assert.assertTrue("mt_a durable ACK must trim fsn0 before halt",
                            sender.cursorSendLoopForTest().getTotalDurableTrimAdvances() > 0);
                    Assert.assertEquals("fsn0 for non-DEDUP mt_a must be trimmed before terminal error",
                            fsn0, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "mt_b", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }

                // Simulate post-detach state on recovery: mt_b is now known to replicate nowhere.
                // Reopening a sender on the same sf_dir replays only fsn1 (mt_b), never fsn0 (mt_a).
                registry.setReplicatedNowhere(dirB, true);
                final CompletableFuture<SenderError> recoveryErrorFut = new CompletableFuture<>();
                final QwpWebSocketSender recoverySender = replicatedSender(
                        serverMain, sfDir, "replicated", recoveryErrorFut::complete
                );
                try {
                    final SenderError recoveryErr = recoveryErrorFut.get(15, TimeUnit.SECONDS);
                    assertDetachSchemaMismatch(recoveryErr, "mt_b", 0L, fsn1);
                } finally {
                    closeAfterTerminal(recoverySender);
                }

                assertCount(serverMain, "mt_a", 3);
                assertCount(serverMain, "mt_c", 0);
            }
        });
    }

    @Test
    public void testPipelinedMultiTableCommitBatchAttributesErrorToExactFrameSequence() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Unfragmented recv so the two pre-staged frames land in one recv() pass and one commit batch.
            recvChunk = Integer.MAX_VALUE;
            sendChunk = Integer.MAX_VALUE;
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-pipelined-batch").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "pipe_a", "pipe_b");
                final String dirA = serverMain.getEngine().verifyTableName("pipe_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("pipe_b").getDirName();

                // Frame 0 (pipe_a) is unreplicable past ceiling -1; Frame 1 (pipe_b) uploads cleanly.
                registry.setCeiling(dirA, -1L);
                registry.setReplicatedFrontier(dirB, 1L);

                final long[] stagedFsns = stageTwoFrames(sfDir, false);
                final long fsn0 = stagedFsns[0];

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    assertDetachSchemaMismatch(err, "pipe_a", 0L, fsn0);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testPipelinedPlainFollowedByDeferCommitAttributesErrorToExactFrameSequence() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Unfragmented recv so [Frame 0 (plain pipe_a), Frame 1 (FLAG_DEFER_COMMIT pipe_b)]
            // land in one recv() pass: Frame 1 triggers the boundary commit of Frame 0's batch.
            recvChunk = Integer.MAX_VALUE;
            sendChunk = Integer.MAX_VALUE;
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-pipelined-defer").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "pipe_a", "pipe_b");
                final String dirA = serverMain.getEngine().verifyTableName("pipe_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("pipe_b").getDirName();

                // Frame 0 (pipe_a) detaches at ceiling -1; Frame 1 (FLAG_DEFER_COMMIT pipe_b)
                // triggers the boundary commit of Frame 0, then Frame 2 closes pipe_b's group.
                registry.setCeiling(dirA, -1L);
                registry.setReplicatedFrontier(dirB, 1L);

                final long[] stagedFsns = stageTwoFrames(sfDir, true);
                final long fsn0 = stagedFsns[0];

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    assertDetachSchemaMismatch(err, "pipe_a", 0L, fsn0);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testRetiredIncarnationPostDetachAttributesErrorToRetiredFrame() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-retired-detach").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "ret_a");
                final String dir1 = serverMain.getEngine().verifyTableName("ret_a").getDirName();

                // Hold dir1 upload at 0 while two commits land on dir1.
                registry.setReplicatedFrontier(dir1, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    final long fsn0 = commitRows(sender, "ret_a", 1, 0);
                    final long fsn1 = commitRows(sender, "ret_a", 1, 10);

                    // Rename ret_a away and recreate ret_a so dir1 becomes a retired incarnation.
                    serverMain.execute("RENAME TABLE ret_a TO ret_a_old");
                    createTables(serverMain, "ret_a");
                    final String dir2 = serverMain.getEngine().verifyTableName("ret_a").getDirName();
                    registry.setReplicatedFrontier(dir2, 1L);

                    commitRows(sender, "ret_a", 1, 20);

                    // dir1 detaches at ceiling 1 and uploads through seqTxn 1:
                    // fsn0 (seqTxn 1) trims, then fsn1 (seqTxn 2 on retired dir1) triggers SCHEMA_MISMATCH.
                    registry.setCeiling(dir1, 1L);
                    registry.setReplicatedFrontier(dir1, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("pre-detach frame on retired incarnation must trim", fsn0, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "ret_a", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testSameTableMultiplePostDetachCommitsAttributesErrorToFirstPostDetachFrame() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-same-table-multi-post").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "multi_post");
                final String dir = serverMain.getEngine().verifyTableName("multi_post").getDirName();

                registry.setReplicatedFrontier(dir, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    // Frame 0 (seqTxn 1, pre-detach), Frame 1 (seqTxn 2, first post-detach),
                    // Frame 2 (seqTxn 3, second post-detach).
                    final long fsn0 = commitRows(sender, "multi_post", 1, 0);
                    final long fsn1 = commitRows(sender, "multi_post", 1, 10);
                    commitRows(sender, "multi_post", 1, 20);

                    registry.setCeiling(dir, 1L);
                    registry.setReplicatedFrontier(dir, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("pre-detach Frame 0 must trim", fsn0, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "multi_post", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testMultipleFramesForSameTableInSingleCommitBatchAttributesToFirstFrame() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            recvChunk = Integer.MAX_VALUE;
            sendChunk = Integer.MAX_VALUE;
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-same-table-batch").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "pipe_a", "pipe_b");
                final String dirA = serverMain.getEngine().verifyTableName("pipe_a").getDirName();
                final String dirB = serverMain.getEngine().verifyTableName("pipe_b").getDirName();

                registry.setCeiling(dirA, -1L);
                registry.setReplicatedFrontier(dirB, 1L);

                // Stage [Frame 0 (pipe_a), Frame 1 (pipe_b), Frame 2 (pipe_a)] so all 3 land in one commit batch.
                final int closedPort = findUnusedPort();
                final long fsn0;
                final QwpWebSocketSender staging = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                        .address("localhost:" + closedPort)
                        .storeAndForwardDir(sfDir)
                        .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                        .requestDurableAck("replicated")
                        .closeFlushTimeoutMillis(100)
                        .build();
                try {
                    fsn0 = publishRows(staging, "pipe_a", 1, 0);
                    publishRows(staging, "pipe_b", 1, 10);
                    publishRows(staging, "pipe_a", 1, 20);
                } finally {
                    closeAfterTerminal(staging);
                }

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    assertDetachSchemaMismatch(err, "pipe_a", 0L, fsn0);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testPartialDurableAckCompactsCommittedSequenceHistoryBeforeDetach() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-compact-history").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "compact_a");
                final String dir = serverMain.getEngine().verifyTableName("compact_a").getDirName();
                registry.setReplicatedFrontier(dir, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    // Commit 70 sequential frames (seqTxn 1..70) while partially advancing the durable frontier
                    // so TableIncarnation.pruneCommittedUpTo exercises both incremental advance and array compaction.
                    long fsn67 = -1;
                    long fsn68 = -1;
                    for (int i = 0; i < 70; i++) {
                        final long fsn = commitRows(sender, "compact_a", 1, i);
                        if (i == 67) {
                            fsn67 = fsn;
                        } else if (i == 68) {
                            fsn68 = fsn;
                        }
                        if (i == 10) {
                            registry.setReplicatedFrontier(dir, 5L);
                            Assert.assertTrue(sender.awaitAckedFsn(4L, 10_000));
                        }
                    }
                    // Advance frontier to 65 (head = 130 >= 128, 130 * 2 >= 140) to trigger compaction
                    // while seqTxns 66..70 remain un-acked.
                    registry.setReplicatedFrontier(dir, 65L);
                    Assert.assertTrue(sender.awaitAckedFsn(64L, 10_000));

                    // Detach at ceiling 68 and finish upload through 68:
                    // fsn67 (seqTxn 68) trims, then fsn68 (seqTxn 69, wireSeq 68) triggers SCHEMA_MISMATCH.
                    registry.setCeiling(dir, 68L);
                    registry.setReplicatedFrontier(dir, 68L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("pre-detach frame 67 must trim before error", fsn67, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "compact_a", 68L, fsn68);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testRetiredIncarnationFullyCoveredThenNewIncarnationDetaches() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-retired-covered").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "rec_a");
                final String dir1 = serverMain.getEngine().verifyTableName("rec_a").getDirName();
                registry.setReplicatedFrontier(dir1, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    final long fsn0 = commitRows(sender, "rec_a", 1, 0);

                    serverMain.execute("RENAME TABLE rec_a TO rec_a_old");
                    createTables(serverMain, "rec_a");
                    final String dir2 = serverMain.getEngine().verifyTableName("rec_a").getDirName();
                    registry.setCeiling(dir2, -1L);

                    final long fsn1 = commitRows(sender, "rec_a", 1, 10);

                    // While retired dir1 is still uploading, SCHEMA_MISMATCH must not fire for dir2.
                    final int pollsBefore = registry.getPollCount(dir1);
                    Assert.assertTrue("server must poll retired dir1 while uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dir1) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must wait for retired incarnation upload", errorFut.isDone());

                    // Complete retired dir1 upload: releaseReportedIncarnations drops dir1 and trims fsn0,
                    // then dir2 emits SCHEMA_MISMATCH for fsn1.
                    registry.setReplicatedFrontier(dir1, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("retired incarnation frame must trim before error", fsn0, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "rec_a", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testTwoUnreplicableTablesPickEarliestFrameSequence() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-two-unreplicable").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "t_z_early", "t_a_mid", "t_m_late");
                final String dirEarly = serverMain.getEngine().verifyTableName("t_z_early").getDirName();
                final String dirMid = serverMain.getEngine().verifyTableName("t_a_mid").getDirName();
                final String dirLate = serverMain.getEngine().verifyTableName("t_m_late").getDirName();

                // Hold t_z_early pre-detach seqTxn 1 while t_a_mid and t_m_late detach immediately.
                registry.setReplicatedFrontier(dirEarly, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    // Frame 0: t_z_early seqTxn 1 (pre-detach <= 1).
                    // Frame 1: t_z_early seqTxn 2 (post-detach > 1).
                    // Frame 2: t_a_mid seqTxn 1 (post-detach > -1).
                    // Frame 3: t_m_late seqTxn 1 (post-detach > -1).
                    final long fsnPreDetach = commitRows(sender, "t_z_early", 1, 0);
                    final long fsnEarly = commitRows(sender, "t_z_early", 1, 10);
                    commitRows(sender, "t_a_mid", 1, 20);
                    commitRows(sender, "t_m_late", 1, 30);

                    registry.setCeiling(dirEarly, 1L);
                    registry.setCeiling(dirMid, -1L);
                    registry.setCeiling(dirLate, -1L);

                    // Wait for polls while t_z_early seqTxn 1 is still uploading:
                    // t_a_mid and t_m_late are already unreplicable, but error must wait for t_z_early seqTxn 1.
                    final int pollsBefore = registry.getPollCount(dirEarly);
                    Assert.assertTrue("server must poll while t_z_early pre-detach txn is uploading",
                            waitFor(() -> errorFut.isDone() || registry.getPollCount(dirEarly) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must wait for t_z_early pre-detach upload", errorFut.isDone());

                    // Complete t_z_early seqTxn 1 upload: Frame 0 trims, and Frame 1 (t_z_early) replaces
                    // the later unreplicable tables as the earliest unreplicable frame.
                    registry.setReplicatedFrontier(dirEarly, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("t_z_early pre-detach Frame 0 must trim before error",
                            fsnPreDetach, sender.getAckedFsn());
                    assertDetachSchemaMismatch(err, "t_z_early", 1L, fsnEarly);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testSingleTablePostDetachEmitsDurableAckThenSchemaMismatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDir = temp.newFolder("sf-single-table-detach").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "tab_detach");
                final String dir = serverMain.getEngine().verifyTableName("tab_detach").getDirName();

                registry.setReplicatedFrontier(dir, 0L);

                final CompletableFuture<SenderError> errorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = replicatedSender(serverMain, sfDir, "replicated", errorFut::complete);
                try {
                    // Commit Frame 0 (seqTxn 1) and Frame 1 (seqTxn 2) before detach applies.
                    final long fsn0 = commitRows(sender, "tab_detach", 1, 0);
                    final long fsn1 = commitRows(sender, "tab_detach", 1, 10);

                    // Table detaches at ceiling E = 1 while upload watermark is still 0 (< E):
                    // keepalive polls must not emit SCHEMA_MISMATCH yet.
                    registry.setCeiling(dir, 1L);
                    final int pollsBefore = registry.getPollCount(dir);
                    Assert.assertTrue("server must poll tab_detach while frontier < ceiling",
                            waitFor(() -> registry.getPollCount(dir) >= pollsBefore + 3, 10_000));
                    Assert.assertFalse("SCHEMA_MISMATCH must not fire while pre-detach txn <= E has not uploaded",
                            errorFut.isDone());

                    // Upload finishes up to ceiling E = 1: STATUS_DURABLE_ACK(1) trims fsn0,
                    // then terminal STATUS_SCHEMA_MISMATCH fires for post-detach fsn1 (wireSeq 1).
                    registry.setReplicatedFrontier(dir, 1L);

                    final SenderError err = errorFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals("pre-detach Frame 0 must be trimmed before terminal error",
                            fsn0, sender.getAckedFsn());
                    Assert.assertTrue("client must receive STATUS_DURABLE_ACK",
                            sender.cursorSendLoopForTest().getTotalDurableAcks() > 0);
                    assertDetachSchemaMismatch(err, "tab_detach", 1L, fsn1);
                } finally {
                    closeAfterTerminal(sender);
                }
            }
        });
    }

    @Test
    public void testUnreplicableReasonFromRegistrySurfacesInRefusalAndDetachErrors() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ControllableReplicatedDurableAckRegistry registry = new ControllableReplicatedDurableAckRegistry(false);
            final String sfDirRefuse = temp.newFolder("sf-reason-refuse").getAbsolutePath();
            final String sfDirDetach = temp.newFolder("sf-reason-detach").getAbsolutePath();
            try (TestServerMain serverMain = startFragmented()) {
                serverMain.getEngine().setDurableAckRegistry(registry);
                createTables(serverMain, "t_named_only", "t_named_detach");
                final String dirRefuse = serverMain.getEngine().verifyTableName("t_named_only").getDirName();
                final String dirDetach = serverMain.getEngine().verifyTableName("t_named_detach").getDirName();

                registry.setUnreplicableReason(dirRefuse, "does not replicate to default");
                registry.setReplicatedNowhere(dirRefuse, true);

                // 1. Pre-commit refusal surfaces registry reason.
                final CompletableFuture<SenderError> refuseFut = new CompletableFuture<>();
                final QwpWebSocketSender refuseSender = replicatedSender(serverMain, sfDirRefuse, "replicated", refuseFut::complete);
                try {
                    publishRows(refuseSender, "t_named_only", 1, 0);
                    final SenderError err = refuseFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals(SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
                    TestUtils.assertContains(
                            err.getServerMessage(),
                            "cannot acknowledge a write as replicated to a table that does not replicate to default [table=t_named_only]"
                    );
                } finally {
                    closeAfterTerminal(refuseSender);
                }

                // 2. Post-commit detach error surfaces registry reason.
                registry.setUnreplicableReason(dirDetach, "does not replicate to default");
                registry.setCeiling(dirDetach, -1L);
                final CompletableFuture<SenderError> detachFut = new CompletableFuture<>();
                final QwpWebSocketSender detachSender = replicatedSender(serverMain, sfDirDetach, "replicated", detachFut::complete);
                try {
                    publishRows(detachSender, "t_named_detach", 1, 0);
                    final SenderError err = detachFut.get(15, TimeUnit.SECONDS);
                    Assert.assertEquals(SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
                    TestUtils.assertContains(
                            err.getServerMessage(),
                            "cannot acknowledge a write as replicated to a table that does not replicate to default [table=t_named_detach]"
                    );
                } finally {
                    closeAfterTerminal(detachSender);
                }
            }
        });
    }

    private static void assertCount(TestServerMain serverMain, String table, int expected) {
        serverMain.awaitTable(table);
        serverMain.assertSql("SELECT count() FROM " + table, "count\n" + expected + '\n');
    }

    private static void assertDetachSchemaMismatch(
            SenderError err,
            String expectedTable,
            long expectedWireSeq,
            long expectedFsn
    ) {
        Assert.assertNotNull(err);
        Assert.assertEquals(SenderError.Category.SCHEMA_MISMATCH, err.getCategory());
        Assert.assertSame(SenderError.Policy.TERMINAL, err.getAppliedPolicy());
        Assert.assertEquals(QwpConstants.STATUS_SCHEMA_MISMATCH & 0xFF, err.getServerStatusByte());
        Assert.assertEquals("unexpected wire messageSequence in SenderError", expectedWireSeq, err.getMessageSequence());
        Assert.assertEquals("unexpected fromFsn in SenderError", expectedFsn, err.getFromFsn());
        Assert.assertEquals("unexpected toFsn in SenderError", expectedFsn, err.getToFsn());
        TestUtils.assertContains(err.getServerMessage(), DETACH_ERROR_PREFIX + expectedTable + ']');
    }

    private static void closeAfterTerminal(QwpWebSocketSender sender) {
        try {
            sender.close();
        } catch (LineSenderException expected) {
            // Terminal error may also surface on close().
        }
    }

    private static long commitRows(QwpWebSocketSender sender, String table, int rows, long tsOffset) {
        final CursorWebSocketSendLoop before = sender.cursorSendLoopForTest();
        final long okBefore = before == null ? 0 : before.getTotalAcks();
        final long fsn = publishRows(sender, table, rows, tsOffset);
        final CursorWebSocketSendLoop loop = sender.cursorSendLoopForTest();
        Assert.assertNotNull(loop);
        Assert.assertTrue("OK for " + table, waitFor(() -> loop.getTotalAcks() > okBefore, 10_000));
        return fsn;
    }

    private static void createTables(TestServerMain serverMain, String... tables) {
        for (String table : tables) {
            serverMain.execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        }
    }

    private static int findUnusedPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static long publishRows(QwpWebSocketSender sender, String table, int rows, long tsOffset) {
        for (int i = 0; i < rows; i++) {
            sender.table(table).longColumn("v", tsOffset + i).at(BASE_TS_MICROS + tsOffset + i, ChronoUnit.MICROS);
        }
        return sender.flushAndGetSequence();
    }

    private static QwpWebSocketSender replicatedSender(
            TestServerMain serverMain,
            String sfDir,
            String tiers,
            SenderErrorHandler errorHandler
    ) {
        Sender.LineSenderBuilder builder = Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + serverMain.getHttpServerPort())
                .requestDurableAck(tiers)
                .durableAckKeepaliveIntervalMillis(50)
                .closeFlushTimeoutMillis(10_000)
                .errorHandler(errorHandler);
        if (sfDir != null) {
            builder.storeAndForwardDir(sfDir);
        }
        return (QwpWebSocketSender) builder.build();
    }

    // Writes Frame 0 (plain pipe_a) and Frame 1 (pipe_b, optionally FLAG_DEFER_COMMIT)
    // into sfDir before any server connection is established so the live sender coalesces
    // both frames into a single TCP write and the server processes them in one recv() pass.
    private static long[] stageTwoFrames(String sfDir, boolean isSecondFrameDeferred) throws Exception {
        final int closedPort = findUnusedPort();
        final QwpWebSocketSender staging = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + closedPort)
                .storeAndForwardDir(sfDir)
                .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                .requestDurableAck("replicated")
                .closeFlushTimeoutMillis(100)
                .build();
        try {
            final long fsn0 = publishRows(staging, "pipe_a", 1, 0);
            if (isSecondFrameDeferred) {
                staging.setDeferCommit(true);
            }
            final long fsn1 = publishRows(staging, "pipe_b", 1, 10);
            if (isSecondFrameDeferred) {
                // Close the deferred transaction so recovery transmits Frame 1 instead of
                // retiring an uncommitted orphan deferred tail.
                staging.setDeferCommit(false);
                publishRows(staging, "pipe_b", 1, 20);
            }
            return new long[]{fsn0, fsn1};
        } finally {
            closeAfterTerminal(staging);
        }
    }

    private static boolean waitFor(BooleanSupplier condition, long millis) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Os.sleep(10);
        }
        return condition.getAsBoolean();
    }

    private static final class ControllableReplicatedDurableAckRegistry implements DurableAckRegistry {
        private final ConcurrentHashMap<String, AtomicLong> ceilings = new ConcurrentHashMap<>();
        private final boolean isLocalTierSupported;
        private final ConcurrentHashMap<String, AtomicLong> localFrontiers = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicInteger> pollCounts = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicLong> replicatedFrontiers = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicBoolean> replicatedNowhere = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, String> unreplicableReasons = new ConcurrentHashMap<>();

        private ControllableReplicatedDurableAckRegistry(boolean isLocalTierSupported) {
            this.isLocalTierSupported = isLocalTierSupported;
        }

        @Override
        public long getLocalDurableSeqTxn(CharSequence tableDirName) {
            AtomicLong v = localFrontiers.get(tableDirName.toString());
            return v != null ? v.get() : -1L;
        }

        public int getPollCount(String dirName) {
            AtomicInteger c = pollCounts.get(dirName);
            return c != null ? c.get() : 0;
        }

        @Override
        public long getReplicatedDurableCeiling(CharSequence tableDirName) {
            AtomicLong v = ceilings.get(tableDirName.toString());
            return v != null ? v.get() : Long.MAX_VALUE;
        }

        @Override
        public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
            final String key = tableDirName.toString();
            pollCounts.computeIfAbsent(key, _ -> new AtomicInteger()).incrementAndGet();
            AtomicLong v = replicatedFrontiers.get(key);
            return v != null ? v.get() : -1L;
        }

        @Override
        public String getUnreplicableReason(CharSequence tableDirName) {
            return unreplicableReasons.getOrDefault(tableDirName.toString(), "replicates nowhere");
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public boolean isReplicatedNowhere(CharSequence tableDirName) {
            AtomicBoolean v = replicatedNowhere.get(tableDirName.toString());
            return v != null && v.get();
        }

        @Override
        public boolean isTierSetAvailable(int tiers) {
            return isLocalTierSupported || !DurabilityTier.hasLocal(tiers);
        }

        @Override
        public void onTableDropped(TableToken tableToken) {
            setReplicatedFrontier(tableToken.getDirName(), TABLE_GONE);
        }

        public void setCeiling(String dirName, long ceiling) {
            ceilings.computeIfAbsent(dirName, _ -> new AtomicLong(Long.MAX_VALUE)).set(ceiling);
        }

        public void setLocalFrontier(String dirName, long frontier) {
            localFrontiers.computeIfAbsent(dirName, _ -> new AtomicLong(-1L)).set(frontier);
        }

        public void setReplicatedFrontier(String dirName, long frontier) {
            replicatedFrontiers.computeIfAbsent(dirName, _ -> new AtomicLong(-1L)).set(frontier);
        }

        public void setReplicatedNowhere(String dirName, boolean isNowhere) {
            replicatedNowhere.computeIfAbsent(dirName, _ -> new AtomicBoolean(false)).set(isNowhere);
        }

        public void setUnreplicableReason(String dirName, String reason) {
            unreplicableReasons.put(dirName, reason);
        }
    }
}
