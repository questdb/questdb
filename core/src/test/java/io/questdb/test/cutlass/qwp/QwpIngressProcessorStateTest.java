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

package io.questdb.test.cutlass.qwp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.client.cutlass.qwp.client.GlobalSymbolDictionary;
import io.questdb.client.cutlass.qwp.client.QwpBufferWriter;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.ConnectionSymbolCache;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.QwpWalAppender;
import io.questdb.cutlass.line.tcp.TableUpdateDetails;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.qwp.protocol.QwpArrayColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpColumnDef;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpMessageCursor;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpStringColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpSymbolColumnCursor;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpStreamingDecoder;
import io.questdb.cutlass.qwp.server.QwpTudCache;
import io.questdb.griffin.SqlException;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseUtf8SequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.HashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
import java.util.regex.Pattern;

public class QwpIngressProcessorStateTest extends AbstractCairoTest {
    private static final int[] DECIMAL_PRECISIONS = {18, 38, 76};
    private static final byte[] DECIMAL_TYPE_CODES = {
            QwpConstants.TYPE_DECIMAL64, QwpConstants.TYPE_DECIMAL128, QwpConstants.TYPE_DECIMAL256
    };
    // base max 12:00 and REFRESH LIMIT 1 HOUR put the view's boundary bucket floor at 11:00
    private static final String MANAGED_ZONE_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=v, "
            + "maxRowTs=2024-09-10T12:45:00.000000Z, rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    // the failed remap of a WAL page of Files.PAGE_SIZE that RollbackFaultFacade injects, as the WAL writer reports it
    private static final String MMAP_FAULT_REGEX = "io\\.questdb\\.cairo\\.CairoException: \\[-?\\d+] could not mmap column \\[fd=\\d+, size="
            + Files.PAGE_SIZE + ']';
    private static final String SERVER_TIMESTAMP_MESSAGE = "backfill row without a designated timestamp takes the server's time, "
            + "which falls in or past the managed zone of materialized view [view=v]";
    // The flags of a frame a strict client sends before its commit frame.
    private static final byte STRICT_DEFERRED = (byte) (QwpConstants.FLAG_DEFER_COMMIT | QwpConstants.FLAG_STRICT);

    @Test
    public void testArrayColumnFramesJoinCommitBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arrays (arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int frame = 0; frame < 3; frame++) {
                    final double value = frame;
                    prepareArrayBlock(state, column -> column.addDoubleArray(new double[]{value, value + 0.5}), 1_000_000L + frame);
                    // Phase 1 re-validates array dimensions on every block, but an
                    // array column that exists settles the schema like any other.
                    Assert.assertTrue(state.joinCommitBatch(frame));
                    Assert.assertTrue(state.getErrorText(), state.isOk());
                    state.clearMessageState();
                }
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(2, state.getHighestProcessedSequence());
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM arrays").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
        });
    }

    @Test
    public void testArrayDimensionalityChangeOnWarmConnectionRejected() throws Exception {
        // Array dimensions travel in the column data, not the schema section, so a 2-D
        // frame after a 1-D one reuses the cached schema and would hit the Phase-1 cache;
        // only Phase 1 checks dimensions. Covers the standalone and the joining path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arrays (arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                prepareArrayBlock(state, column -> column.addDoubleArray(new double[]{1.0, 2.0}), 1_000_000L);
                state.processPreparedMessage();
                state.commit();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.clear();
                prepareArrayBlock(state, column -> column.addDoubleArray(new double[][]{{3.0, 4.0}, {5.0, 6.0}}), 2_000_000L);
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                TestUtils.assertContains(state.getErrorText(), "array dimensionality mismatch");
                state.clear();

                prepareArrayBlock(state, column -> column.addDoubleArray(new double[]{7.0, 8.0}), 3_000_000L);
                Assert.assertTrue(state.joinCommitBatch(2));
                state.clearMessageState();
                prepareArrayBlock(state, column -> column.addDoubleArray(new double[][]{{9.0, 10.0}, {11.0, 12.0}}), 4_000_000L);
                // Phase 1 refuses the block before it writes a row, so the batch can commit as it stands.
                Assert.assertFalse(state.joinCommitBatch(3));
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                TestUtils.assertContains(state.getErrorText(), "array dimensionality mismatch");
                Assert.assertTrue(state.isCommitBatchPending());
                state.clearFrameErrorForBatchCommit();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(2, state.getHighestProcessedSequence());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT arr, ts FROM arrays")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            arr\tts
                            [1.0,2.0]\t1970-01-01T00:00:01.000000Z
                            [7.0,8.0]\t1970-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testCommitBatchCapIsTheQwpMaxUncommittedRows() throws Exception {
        assertMemoryLeak(() -> {
            // The table's own maxUncommittedRows of 1 has no effect; see lineConfigWithCap.
            execute("CREATE TABLE capped (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL WITH maxUncommittedRows=1");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(3))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareLongBlocks(state, 1, "capped");
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                prepareLongBlocks(state, 1, "capped");
                Assert.assertTrue("1 + 1 rows stay below the cap of 3", state.joinCommitBatch(1));
                state.clearMessageState();
                prepareLongBlocks(state, 1, "capped");
                Assert.assertFalse("2 + 1 rows would reach the cap", state.joinCommitBatch(2));
                Assert.assertTrue(state.isOk());
                state.clearMessageState();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(1, state.getHighestProcessedSequence());
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM capped").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testNonStrictFramesStillCommitAtCap() throws Exception {
        // Frames without FLAG_STRICT, as a transaction=on client sends, keep the cap's
        // documented behaviour: the appender commits a table on its own at the cap.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int frame = 0; frame < 3; frame++) {
                    Assert.assertTrue(processDeferredFrame(state, QwpConstants.FLAG_DEFER_COMMIT, 4, "t"));
                }
                // A single frame that reaches the cap on its own commits at the cap too.
                addLongRows(state, (byte) 0, 10, "t");
                state.prepareMessage();
                Assert.assertFalse("10 rows reach the cap of 10", state.joinCommitBatch(3));
                state.processPreparedMessage();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.commit();
                state.clear();
            }
            drainWalQueue();
            // 12 rows went at the third frame, at 12 >= 10, and the last frame's 10 at the cap.
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n22\n");
            Assert.assertEquals(2, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("t")));
        });
    }

    @Test
    public void testStrictCommitFrameRefusedAtCap() throws Exception {
        // The frame that closes a strict transaction counts too: 5 deferred rows and a
        // commit frame with 5 more reach the cap of 10, so the commit frame is refused.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                // 9 rows, one below the cap, commit as one transaction.
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 5, "t"));
                Assert.assertTrue(processCommitFrame(state, 1, 4, "t"));
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 5, "t"));
                Assert.assertFalse(processCommitFrame(state, 3, 5, "t"));
                Assert.assertEquals(QwpIngressProcessorState.Status.TRANSACTION_TOO_LARGE, state.getStatus());
                TestUtils.assertEquals(strictCapError("t", 10, 10), state.getErrorText());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n9\n");
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("t")));
        });
    }

    @Test
    public void testStrictDeferredFrameRefusedAtCap() throws Exception {
        // The appender commits a table on its own once qwp.max.uncommitted.rows of its
        // rows are uncommitted. A strict frame that would get there is refused instead,
        // and the error path's clear() discards the group, so nothing of it commits.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 4, "t"));
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 4, "t"));
                Assert.assertFalse("8 + 4 rows reach the cap", processDeferredFrame(state, STRICT_DEFERRED, 4, "t"));
                Assert.assertEquals(QwpIngressProcessorState.Status.TRANSACTION_TOO_LARGE, state.getStatus());
                TestUtils.assertEquals(strictCapError("t", 12, 10), state.getErrorText());
                state.clear();
                // The connection goes on: the next strict transaction commits.
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 9, "t"));
                Assert.assertTrue(processCommitFrame(state, 4, 0, "t"));
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n9\n");
            Assert.assertEquals(1, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("t")));
        });
    }

    @Test
    public void testStrictRefusalDiscardsEveryTableOfTheGroup() throws Exception {
        // The refused frame's earlier block of another table appended rows, and so did
        // the group's earlier frames: the error path rolls back all of them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE b (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 3, "a", "b"));
                // One frame: a's block takes a to 6, then b's block of 8 takes b to 11.
                addLongRowsPerTable(state, STRICT_DEFERRED, new String[]{"a", "b"}, new int[]{3, 8});
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.TRANSACTION_TOO_LARGE, state.getStatus());
                TestUtils.assertEquals(strictCapError("b", 11, 10), state.getErrorText());
                state.clear();
                Assert.assertTrue(processCommitFrame(state, 2, 2, "a"));
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM a").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertQuery("SELECT count() FROM b").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testStrictSingleFrameRefusedAtCap() throws Exception {
        // A strict transaction of one frame takes the commit batch path. A frame below
        // the cap joins the batch; one that reaches the cap cannot join, and the normal
        // path refuses it instead of committing at the cap.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                addLongRows(state, QwpConstants.FLAG_STRICT, 9, "t");
                state.prepareMessage();
                Assert.assertTrue("9 rows stay below the cap", state.joinCommitBatch(0));
                state.clearMessageState();
                Assert.assertTrue(state.commitBatch());
                addLongRows(state, QwpConstants.FLAG_STRICT, 10, "t");
                state.prepareMessage();
                Assert.assertFalse("10 rows reach the cap", state.joinCommitBatch(1));
                Assert.assertTrue(state.isOk());
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.TRANSACTION_TOO_LARGE, state.getStatus());
                TestUtils.assertEquals(strictCapError("t", 10, 10), state.getErrorText());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n9\n");
        });
    }

    @Test
    public void testStrictSpellingsOfOneTableCountTogether() throws Exception {
        // The server writes names the engine resolves to one table, "t" and "T", or the
        // non-ASCII "t\u00e4" and "t\u00c4", through one writer, so their rows count
        // together toward the cap whichever spelling a client uses.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE 't\u00e4' (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(10))) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (String[] spellings : new String[][]{{"t", "T"}, {"t\u00e4", "t\u00c4"}}) {
                    Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 5, spellings[0]));
                    Assert.assertFalse(processDeferredFrame(state, STRICT_DEFERRED, 5, spellings[1]));
                    Assert.assertEquals(QwpIngressProcessorState.Status.TRANSACTION_TOO_LARGE, state.getStatus());
                    TestUtils.assertEquals(strictCapError(spellings[1], 10, 10), state.getErrorText());
                    state.clear();
                }
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM 't\u00e4'").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testCommitBatchRefusesManagedZoneBlockAtJoin() throws Exception {
        // A view block in the managed zone is refused as it joins the batch, with what the view's commit would refuse
        // it with. The frame's other blocks leave with it and the frames before it commit, so a replay, which starts
        // after them, commits nothing twice. Refreshes, base rows and the clock move the boundary on, so the refusal
        // is a write error the client retries.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final long viewSeqTxn = seqTxn("v");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareLongBlocks(state, 1, "t");
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                prepareViewFrame(state, "t", parseFloorPartialTimestamp("2024-09-10T12:45"));
                Assert.assertFalse(state.joinCommitBatch(1));
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                TestUtils.assertEquals(MANAGED_ZONE_MESSAGE, state.getErrorText());
                Assert.assertTrue(state.isCommitBatchIntact());
                Assert.assertEquals("the view did not join", 1, state.getCommitBatchTableCount());
                Assert.assertEquals("the frame's row left t's writer", 1, state.getCommitBatchWriter(0).getUncommittedRowCount());
                state.clearFrameErrorForBatchCommit();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(0, state.getHighestProcessedSequence());
                state.clear();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertViewRowsUnchanged();
        });
    }

    @Test
    public void testCommitBatchRefusesStraddlingViewBlockAtJoin() throws Exception {
        // A view block's newest row decides: a block whose older rows sit in the frozen zone and whose newest row
        // sits in the managed zone is refused as it joins the batch, naming that row, before the plain table ahead
        // of it in the frame can commit.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareViewFrame(
                        state,
                        "t",
                        parseFloorPartialTimestamp("2024-09-10T09:00"),
                        parseFloorPartialTimestamp("2024-09-10T10:00"),
                        parseFloorPartialTimestamp("2024-09-10T12:45")
                );
                Assert.assertFalse(state.joinCommitBatch(0));
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                TestUtils.assertEquals(MANAGED_ZONE_MESSAGE, state.getErrorText());
                Assert.assertTrue(state.isCommitBatchIntact());
                Assert.assertEquals("t left the batch with the frame", 0, state.getCommitBatchTableCount());
                Assert.assertFalse(state.isCommitBatchPending());
                state.clear();
            }
            Assert.assertEquals(tSeqTxn, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertViewRowsUnchanged();
        });
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitIsPendingAfterJoin() throws Exception {
        // under the suite's ADAPTIVE mode the batch prepares each table's commit first, and the prepare refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertCommitBatchRefusesViewWhoseLimitIsPendingAfterJoin("commit batch prepare failed [table=v]: cannot modify materialized view until its REFRESH LIMIT applies [view=v]");
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitIsPendingAfterJoinNosync() throws Exception {
        // under NOSYNC the batch commits table by table, and the view's commit refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertCommitBatchRefusesViewWhoseLimitIsPendingAfterJoin("cannot modify materialized view until its REFRESH LIMIT applies [view=v]");
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoin() throws Exception {
        // under the suite's ADAPTIVE mode the batch prepares each table's commit first, and the prepare refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoin("commit batch prepare failed [table=v]: cannot modify materialized view [view=v]");
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinNosync() throws Exception {
        // under NOSYNC the batch commits table by table, and the view's commit refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoin("cannot modify materialized view [view=v]");
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinRollbackFault() throws Exception {
        // under the suite's ADAPTIVE mode the batch prepares each table's commit first, and the prepare refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinRollbackFault(
                "commit batch prepare failed [table=v]: cannot modify materialized view [view=v]",
                "commit batch prepare error"
        );
    }

    @Test
    public void testCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinRollbackFaultNosync() throws Exception {
        // under NOSYNC the batch commits table by table, and the view's commit refuses
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinRollbackFault(
                "cannot modify materialized view [view=v]",
                "commit batch error"
        );
    }

    @Test
    public void testViewBlockAuthorizedBeforeFrozenZoneCheck() throws Exception {
        // A view block is checked against the frozen zone as it appends, after the insert is authorized, as the
        // commit does: an identity without INSERT on the view gets its authorization refusal, not the managed-zone
        // message, which carries the base table's latest bucket.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final SecurityContext refusingContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeInsert(TableToken tableToken) {
                    if (tableToken.getTableName().equals("v")) {
                        throw CairoException.authorization().put("insert refused [table=v]");
                    }
                }
            };
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, refusingContext);
                prepareViewFrame(state, "t", parseFloorPartialTimestamp("2024-09-10T12:45"));
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SECURITY_ERROR, state.getStatus());
                TestUtils.assertEquals("insert refused [table=v]", state.getErrorText());
                state.clear();
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertViewRowsUnchanged();
        });
    }

    @Test
    public void testViewBlockWithoutTimestampAuthorizesFirst() throws Exception {
        // A view block without the designated timestamp column takes the server's time for every row, which lies past
        // every floor of the frozen zone by at least the REFRESH LIMIT, at every replay. The block is refused as it
        // appends, as a SCHEMA_MISMATCH that names the cause, which the client does not retry, and the frame's plain
        // block leaves with it. The insert is authorized first, as the commit does: an identity without INSERT on the
        // view gets its authorization refusal instead.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final long tSeqTxn = seqTxn("t");
            final long viewSeqTxn = seqTxn("v");
            final SecurityContext refusingContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeInsert(TableToken tableToken) {
                    if (tableToken.getTableName().equals("v")) {
                        throw CairoException.authorization().put("insert refused [table=v]");
                    }
                }
            };
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, refusingContext);
                prepareViewFrameWithoutTimestamp(state);
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SECURITY_ERROR, state.getStatus());
                TestUtils.assertEquals("insert refused [table=v]", state.getErrorText());
                state.clear();
            }
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareViewFrameWithoutTimestamp(state);
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                TestUtils.assertEquals(SERVER_TIMESTAMP_MESSAGE, state.getErrorText());
                state.clear();
            }
            Assert.assertEquals(tSeqTxn, seqTxn("t"));
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertViewRowsUnchanged();
        });
    }

    @Test
    public void testViewBlockValidatedOnceAsItAppends() throws Exception {
        // Each view block runs the view's validator once as it appends, and the batch's commit runs it once more.
        // A plain table's block meets only its commit's validator.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            final TableToken plainToken = engine.verifyTableName("t");
            final AtomicInteger validationCount = new AtomicInteger();
            final AtomicInteger plainValidationCount = new AtomicInteger();
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
            // the pool hands these tenants to the connection's writers
            try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    validationCount.incrementAndGet();
                    validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                });
            }
            // the pool gives a plain table's writer no validator; this one counts the checks of its rows
            try (WalWriter plainWriter = engine.getWalWriter(plainToken)) {
                plainWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> plainValidationCount.incrementAndGet());
            }
            try {
                LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    for (int frame = 0; frame < 3; frame++) {
                        prepareViewFrame(state, null, parseFloorPartialTimestamp("2024-09-10T0" + (5 + frame) + ":00"));
                        Assert.assertTrue(state.joinCommitBatch(frame));
                        state.clearMessageState();
                    }
                    prepareLongBlocks(state, 1, "t");
                    Assert.assertTrue(state.joinCommitBatch(3));
                    state.clearMessageState();
                    Assert.assertEquals(3, validationCount.get());
                    Assert.assertEquals(0, plainValidationCount.get());
                    Assert.assertTrue(state.commitBatch());
                    Assert.assertEquals(4, validationCount.get());
                    Assert.assertEquals(1, plainValidationCount.get());
                    state.clear();
                }
            } finally {
                try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                    viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                }
                try (WalWriter plainWriter = engine.getWalWriter(plainToken)) {
                    plainWriter.setPreCommitValidator(null);
                }
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    price\tts
                    5.0\t2024-09-10T05:00:00.000000Z
                    5.0\t2024-09-10T06:00:00.000000Z
                    5.0\t2024-09-10T07:00:00.000000Z
                    1.0\t2024-09-10T09:00:00.000000Z
                    2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    /**
     * A row added to a batch table's writer behind the batch's back stops the commit at that table.
     */
    @Test
    public void testCommitBatchStopsAtTableWhoseRowsChanged() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE first_t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE second_t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                final String[] frames = {"first_t", "second_t", "first_t"};
                for (int seq = 0; seq < frames.length; seq++) {
                    prepareLongBlocks(state, 1, frames[seq]);
                    Assert.assertTrue(state.joinCommitBatch(seq));
                    state.clearMessageState();
                }
                final TableWriter.Row row = state.getCommitBatchWriter(1).newRow(5_000_000L);
                row.putLong(0, 99);
                row.append();
                Assert.assertFalse(state.commitBatch());
                Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                TestUtils.assertContains(state.getErrorText(), "commit batch rows are not intact");
                Assert.assertEquals("the NACK names second_t's first frame", 1, state.getCommitBatchFailureSequence());
                Assert.assertEquals("the watermark covers the frame before it", 0, state.getHighestProcessedSequence());
                state.abandonCommitBatch();
                Assert.assertTrue(state.hasUnresolvedSequence());
                state.clear();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM first_t").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertQuery("SELECT count() FROM second_t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testDecimalScaleAbovePrecisionRejectedOnColumnAdd() throws Exception {
        // A decimal's scale cannot exceed the digits its type holds. No correct
        // client sends such a block, so the frames carry a patched scale byte.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dec_add (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("dec_add");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            long ts = 1_000_000L;
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int t = 0; t < DECIMAL_TYPE_CODES.length; t++) {
                    final byte typeCode = DECIMAL_TYPE_CODES[t];
                    final int precision = DECIMAL_PRECISIONS[t];
                    final String column = "d" + precision;
                    // 127 and 128 sit either side of the scale byte's sign bit
                    for (int wireScale : new int[]{precision + 1, 127, 128, 255}) {
                        prepareDecimalBlock(state, "dec_add", column, typeCode, 2, wireScale, ts++);
                        state.processPreparedMessage();
                        Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                        TestUtils.assertContains(
                                state.getErrorText(),
                                "decimal scale exceeds " + QwpConstants.getTypeName(typeCode)
                                        + " precision [column=" + column + ", scale=" + wireScale + ", maxScale=" + precision + ']'
                        );
                        try (TableRecordMetadata metadata = engine.getSequencerMetadata(token)) {
                            Assert.assertEquals(-1, metadata.getColumnIndexQuiet(column));
                        }
                        state.clear();
                    }

                    prepareDecimalBlock(state, "dec_add", column, typeCode, 2, 2, ts++);
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.getErrorText(), state.isOk());
                    state.clear();

                    // the column exists now: the value does not fit its scale
                    prepareDecimalBlock(state, "dec_add", column, typeCode, 2, precision + 1, ts++);
                    state.processPreparedMessage();
                    Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                    TestUtils.assertContains(
                            state.getErrorText(),
                            "decimal value causes precision loss converting to DECIMAL(" + precision + ",2) [column=" + column
                    );
                    state.clear();

                    prepareDecimalBlock(state, "dec_add", column, typeCode, 2, 2, ts++);
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.getErrorText(), state.isOk());
                    state.clear();
                }
            }
            drainWalQueue();
            assertQuery("SELECT d18, d38, d76 FROM dec_add ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d18\td38\td76
                            1.23\t\t
                            1.23\t\t
                            \t1.23\t
                            \t1.23\t
                            \t\t1.23
                            \t\t1.23
                            """);
            try (TableReader reader = engine.getReader(token)) {
                for (int precision : DECIMAL_PRECISIONS) {
                    Assert.assertEquals(
                            "DECIMAL(" + precision + ",2)",
                            ColumnType.nameOf(reader.getMetadata().getColumnType(reader.getMetadata().getColumnIndex("d" + precision)))
                    );
                }
            }
        });
    }

    @Test
    public void testDecimalScaleAbovePrecisionRejectedOnTableCreate() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            long ts = 1_000_000L;
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int t = 0; t < DECIMAL_TYPE_CODES.length; t++) {
                    final byte typeCode = DECIMAL_TYPE_CODES[t];
                    final int precision = DECIMAL_PRECISIONS[t];
                    final String table = "dec_create_" + precision;
                    for (int wireScale : new int[]{precision + 1, 127, 128, 255}) {
                        prepareDecimalBlock(state, table, "d", typeCode, 2, wireScale, ts++);
                        state.processPreparedMessage();
                        Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                        TestUtils.assertContains(
                                state.getErrorText(),
                                "decimal scale exceeds " + QwpConstants.getTypeName(typeCode)
                                        + " precision [column=d, scale=" + wireScale + ", maxScale=" + precision + ']'
                        );
                        Assert.assertNull(engine.getTableTokenIfExists(table));
                        state.clear();
                    }

                    // the largest scale the type holds creates the table
                    prepareDecimalBlock(state, table, "d", typeCode, precision, precision, ts++);
                    state.processPreparedMessage();
                    state.commit();
                    Assert.assertTrue(state.getErrorText(), state.isOk());
                    state.clear();
                }
            }
            drainWalQueue();
            for (int precision : DECIMAL_PRECISIONS) {
                // 123 at scale p is 0.00...0123 with p fractional digits
                assertQuery("SELECT d FROM dec_create_" + precision)
                        .noLeakCheck()
                        .expectSize()
                        .returns("d\n0." + "0".repeat(precision - 3) + "123\n");
                try (TableReader reader = engine.getReader("dec_create_" + precision)) {
                    Assert.assertEquals(
                            "DECIMAL(" + precision + "," + precision + ")",
                            ColumnType.nameOf(reader.getMetadata().getColumnType(reader.getMetadata().getColumnIndex("d")))
                    );
                }
            }
        });
    }

    /**
     * A frame that fails before or after appending leaves the batch rows as they were, so the batch commits.
     */
    @Test
    public void testFailedFrameLeavesCommitBatchAsItStood() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE b (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE c (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareVarcharBlocks(state, "a", "1");
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                prepareVarcharBlocks(state, "a", "2");
                Assert.assertTrue(state.joinCommitBatch(1));
                state.clearMessageState();

                prepareVarcharBlocks(state, "a", "not-a-long");
                Assert.assertFalse("a batch table's block that fails on a value", state.joinCommitBatch(2));
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                Assert.assertTrue(state.isCommitBatchPending());
                Assert.assertTrue(state.isCommitBatchIntact());
                state.clearMessageState();
                prepareVarcharBlocks(state, "b", "not-a-long");
                Assert.assertFalse("a new table's block that fails on a value", state.joinCommitBatch(3));
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                Assert.assertTrue(state.isCommitBatchPending());
                Assert.assertEquals("the failed table did not join", 1, state.getCommitBatchTableCount());
                state.clearMessageState();
                state.prepareMessage();
                Assert.assertFalse("a frame without a payload", state.joinCommitBatch(4));
                Assert.assertTrue(state.getErrorText(), state.isOk());
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals("the watermark covers the batch", 1, state.getHighestProcessedSequence());
                state.clearMessageState();

                prepareVarcharBlocks(state, "a", "3");
                Assert.assertTrue(state.joinCommitBatch(5));
                state.clearMessageState();
                prepareVarcharBlocks(state, "a", "4", "c", "4", "b", "not-a-long");
                Assert.assertFalse("a block that fails after the frame's first blocks appended", state.joinCommitBatch(6));
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                Assert.assertTrue(state.isCommitBatchIntact());
                Assert.assertEquals("the table the frame brought in left the batch", 1, state.getCommitBatchTableCount());
                Assert.assertEquals("the frame's row left a's writer", 1, state.getCommitBatchWriter(0).getUncommittedRowCount());
                state.clearFrameErrorForBatchCommit();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(5, state.getHighestProcessedSequence());
                state.clear();

                prepareVarcharBlocks(state, "a", "5");
                Assert.assertTrue(state.joinCommitBatch(7));
                state.clearMessageState();
                prepareVarcharBlocks(state, "a", null, "b", "not-a-long");
                Assert.assertFalse("a block that fails after the frame's first block, which had no rows", state.joinCommitBatch(8));
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                Assert.assertTrue(state.isCommitBatchIntact());
                state.clearFrameErrorForBatchCommit();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(7, state.getHighestProcessedSequence());
                state.clear();
                Assert.assertFalse(state.isCommitBatchPending());
            }
            drainWalQueue();
            assertQuery("SELECT val FROM a").noLeakCheck().expectSize().returns("val\n1\n2\n3\n5\n");
            assertQuery("SELECT val FROM b").noLeakCheck().expectSize().returns("val\n");
            assertQuery("SELECT val FROM c").noLeakCheck().expectSize().returns("val\n");
        });
    }

    /**
     * A failure that distresses the cache loses the batch; one that touched no writer keeps it.
     */
    @Test
    public void testFailedFrameInDistressedCacheLosesCommitBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (s SYMBOL, val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE b (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicBoolean isLookupFailing = new AtomicBoolean();
            final AtomicBoolean isGateFailing = new AtomicBoolean();
            try (CairoEngine hookEngine = new CairoEngine(new DefaultTestCairoConfiguration(root)) {
                @Override
                public WalWriter getWalWriter(TableToken tableToken) {
                    if (isLookupFailing.get() && tableToken.getTableName().equals("b")) {
                        throw new IllegalStateException("test: unexpected writer failure");
                    }
                    return super.getWalWriter(tableToken);
                }

                @Override
                public boolean isReadOnlyMode() {
                    if (isGateFailing.compareAndSet(true, false)) {
                        throw new IllegalStateException("test: unexpected live gate failure");
                    }
                    return false;
                }
            }) {
                LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, hookEngine, config)) {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    final GlobalSymbolDictionary dict = new GlobalSymbolDictionary();
                    prepareSymbolBlock(state, dict, -1, "x");
                    Assert.assertTrue(state.joinCommitBatch(0));
                    state.clearMessageState();

                    isLookupFailing.set(true);
                    prepareLongBlocks(state, 1, "b");
                    Assert.assertFalse("an unexpected error in the first block's lookup", state.joinCommitBatch(1));
                    Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                    Assert.assertFalse(state.isCommitBatchIntact());
                    state.clearFrameErrorForBatchCommit();
                    Assert.assertFalse("a distressed table cache commits nothing", state.commitBatch());
                    Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                    TestUtils.assertContains(state.getErrorText(), "commit batch rows are not intact");
                    // The upgrade processor would abandon the batch here, which pins this
                    // connection's watermark below it; the clear() alone lets the test go on.
                    state.clear();
                    Assert.assertFalse(state.isCommitBatchPending());
                    Assert.assertTrue("the clear frees the distressed cache", state.isCommitBatchIntact());

                    prepareSymbolBlock(state, dict, 0, "x");
                    Assert.assertTrue(state.joinCommitBatch(2));
                    state.clearMessageState();
                    isGateFailing.set(true);
                    prepareSymbolBlock(state, dict, 0, "x");
                    Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                    Assert.assertFalse("an unexpected error in the preparation, before the decode", state.joinCommitBatch(3));
                    Assert.assertFalse(state.isCommitBatchIntact());
                    state.clear();

                    prepareSymbolBlock(state, dict, 0, "x");
                    Assert.assertTrue(state.joinCommitBatch(4));
                    state.clearMessageState();
                    addNativeData(state, new byte[]{'Q', 'W', 'P'});
                    state.prepareMessage();
                    Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                    Assert.assertFalse("a malformed frame", state.joinCommitBatch(5));
                    Assert.assertTrue(state.isCommitBatchIntact());
                    state.clearMessageState();

                    final GlobalSymbolDictionary otherDict = new GlobalSymbolDictionary();
                    prepareSymbolBlock(state, otherDict, -1, "y");
                    Assert.assertTrue(state.getErrorText(), state.isOk());
                    Assert.assertTrue("a frame that redefines id 0", state.joinCommitBatch(6));
                    state.clearMessageState();

                    // Adds id 1 and then fails in its first table header: the table name's
                    // length runs past the frame.
                    final int zId = otherDict.getOrAddSymbol("z");
                    try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                         QwpTableBuffer table = new QwpTableBuffer("s")) {
                        table.getOrCreateColumn("s", QwpConstants.TYPE_SYMBOL, false).addSymbolWithGlobalId("z", zId);
                        table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(7);
                        table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(7_000_000L);
                        table.nextRow();
                        encoder.beginMessage(1, otherDict, 0, zId);
                        encoder.addTable(table);
                        final int length = encoder.finishMessage();
                        final long address = encoder.getBuffer().getBufferPtr();
                        Unsafe.putByte(address + encoder.getDeltaEntriesStart() + encoder.getDeltaEntriesLen(), (byte) 0x7F);
                        state.addData(address, address + length);
                    }
                    state.prepareMessage();
                    Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                    Assert.assertFalse("a frame that fails in its first table header after a delta that adds ids", state.joinCommitBatch(7));
                    Assert.assertTrue(state.isCommitBatchPending());
                    Assert.assertTrue(state.isCommitBatchIntact());
                    state.clearFrameErrorForBatchCommit();
                    Assert.assertTrue(state.commitBatch());
                    Assert.assertEquals(6, state.getHighestProcessedSequence());
                    state.clear();
                }
                drainWalQueue(hookEngine);
                assertQuery("SELECT s, val FROM s")
                        .withEngine(hookEngine)
                        .withContext(TestUtils.createSqlExecutionCtx(hookEngine))
                        .noLeakCheck()
                        .expectSize()
                        .returns("s\tval\nx\t1\ny\t1\n");
            }
        });
    }

    @Test
    public void testFrameAddingColumnIsCommitBatchBoundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE evolving (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareLongBlocks(state, 1, "evolving");
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                prepareEvolvedBlock(state, "evolving");
                Assert.assertFalse("a schema the writer has not settled cannot join", state.joinCommitBatch(1));
                Assert.assertTrue(state.isOk());
                Assert.assertTrue(state.commitBatch());
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM evolving").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery("SELECT \"column\" FROM table_columns('evolving')").noLeakCheck()
                    .noRandomAccess().returns("column\nval\nts\n");
        });
    }

    @Test
    public void testInterleavedTablesAllocateNothingOnceWarm() throws Exception {
        assertMemoryLeak(() -> {
            final String[] tables = {"alloc_a", "alloc_b", "alloc_c"};
            final long[] messages = new long[tables.length];
            final int[] messageSizes = new int[tables.length];
            try {
                for (int t = 0; t < tables.length; t++) {
                    execute("CREATE TABLE " + tables[t] + " (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                         QwpTableBuffer table = new QwpTableBuffer(tables[t])) {
                        table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(t);
                        table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                        table.nextRow();
                        messageSizes[t] = encoder.encode(table);
                        messages[t] = Unsafe.malloc(messageSizes[t], MemoryTag.NATIVE_DEFAULT);
                        Unsafe.getUnsafe().copyMemory(encoder.getBuffer().getBufferPtr(), messages[t], messageSizes[t]);
                    }
                }
                LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    // The first rounds create each table's writer, caches and batch entry,
                    // grow the batch's frame record to its full size and let the JIT compile
                    // the frame path.
                    long seq = ingestInterleaved(state, messages, messageSizes, 0, 3_000);
                    try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
                        final long threadId = Thread.currentThread().threadId();
                        final long before = threadMXBean.getThreadAllocatedBytes(threadId);
                        // HotSpot charges one-off JIT work to this thread: queueing a method for
                        // C2 resolves its class's string constants. The bound absorbs that, while
                        // one 16-byte object per frame adds 480,000 bytes over 30,000 frames.
                        seq = ingestInterleaved(state, messages, messageSizes, seq, 30_000);
                        final long allocated = threadMXBean.getThreadAllocatedBytes(threadId) - before;
                        Assert.assertTrue("30,000 interleaved frames allocated " + allocated + " bytes", allocated < 64 * 1024);
                    }
                    Assert.assertEquals(seq - 1, state.getHighestProcessedSequence());
                }
            } finally {
                for (int t = 0; t < tables.length; t++) {
                    if (messages[t] != 0) {
                        Unsafe.free(messages[t], messageSizes[t], MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
            drainWalQueue();
            for (String table : tables) {
                assertQuery("SELECT count() FROM " + table).noLeakCheck().noRandomAccess().expectSize().returns("count\n11000\n");
            }
        });
    }

    @Test
    public void testInterleavedNonAsciiSpellingsAllocateNothingOnceWarm() throws Exception {
        // A lookup that misses the entry found last folds a non-ASCII table name to its key,
        // and interleaved spellings always miss it. The fold reuses its scratch.
        assertMemoryLeak(() -> {
            final String[] spellings = {"alloc_ä", "ALLOC_Ä", "alloc_ж", "ALLOC_Ж"};
            final long[] messages = new long[spellings.length];
            final int[] messageSizes = new int[spellings.length];
            try {
                execute("CREATE TABLE alloc_ä (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE alloc_ж (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int t = 0; t < spellings.length; t++) {
                    try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                         QwpTableBuffer table = new QwpTableBuffer(spellings[t])) {
                        table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(t);
                        table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                        table.nextRow();
                        messageSizes[t] = encoder.encode(table);
                        messages[t] = Unsafe.malloc(messageSizes[t], MemoryTag.NATIVE_DEFAULT);
                        Unsafe.getUnsafe().copyMemory(encoder.getBuffer().getBufferPtr(), messages[t], messageSizes[t]);
                    }
                }
                LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    long seq = ingestInterleaved(state, messages, messageSizes, 0, 3_000);
                    Assert.assertEquals("a writer per table, not per spelling", 2, state.getCachedTableCount());
                    try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
                        final long threadId = Thread.currentThread().threadId();
                        final long before = threadMXBean.getThreadAllocatedBytes(threadId);
                        // The bound absorbs one-off JIT work, as in the test above.
                        seq = ingestInterleaved(state, messages, messageSizes, seq, 30_000);
                        final long allocated = threadMXBean.getThreadAllocatedBytes(threadId) - before;
                        Assert.assertTrue("30,000 interleaved frames allocated " + allocated + " bytes", allocated < 64 * 1024);
                    }
                    Assert.assertEquals(seq - 1, state.getHighestProcessedSequence());
                }
            } finally {
                for (int t = 0; t < spellings.length; t++) {
                    if (messages[t] != 0) {
                        Unsafe.free(messages[t], messageSizes[t], MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
            drainWalQueue();
            assertQuery("SELECT count(), sum(val) FROM ALLOC_Ä").noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n16500\t8250\n");
            assertQuery("SELECT count(), sum(val) FROM ALLOC_Ж").noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n16500\t41250\n");
        });
    }

    @Test
    public void testPreparedMessageConsumesEachBlockOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prepared (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int pass = 0; pass < 2; pass++) {
                    prepareLongBlocks(state, 1, "prepared", "prepared");
                    state.processPreparedMessage();
                    Assert.assertTrue(state.isOk());
                    state.processPreparedMessage(); // the prepared first cursor cannot be consumed twice
                    state.commit();
                    Assert.assertTrue(state.isOk());
                    state.clearMessageState();
                }
                prepareLongBlocks(state, 1, "prepared");
                state.clearMessageState();
                state.processPreparedMessage();
                prepareLongBlocks(state, 1, "prepared");
                state.clear();
                state.processPreparedMessage();
                prepareLongBlocks(state, 1, "prepared");
                state.onDisconnected();
                state.processPreparedMessage();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM prepared").noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
        });
    }

    /**
     * Frames without tables or rows, of several tables, or of new tables join; each table commits once.
     */
    @Test
    public void testPreparedMessageJoinsWhateverItsTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prepared (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE other (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long preparedTxn = engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("prepared"));
            final long otherTxn = engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("other"));
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                // An empty frame opens the batch.
                prepareLongBlocks(state, 0);
                Assert.assertTrue(state.joinCommitBatch(0));
                Assert.assertEquals(0, state.getCommitBatchTableCount());
                state.clearMessageState();
                // A rowless block joins no table.
                prepareLongBlocks(state, 0, "prepared");
                Assert.assertTrue(state.joinCommitBatch(1));
                Assert.assertEquals(0, state.getCommitBatchTableCount());
                state.clearMessageState();
                prepareLongBlocks(state, 1, "prepared");
                Assert.assertTrue(state.joinCommitBatch(2));
                Assert.assertEquals(1, state.getCommitBatchTableCount());
                state.clearMessageState();
                // A rowless block of a batch table and a frame of two blocks of it.
                prepareLongBlocks(state, 0, "prepared");
                Assert.assertTrue(state.joinCommitBatch(3));
                state.clearMessageState();
                prepareLongBlocks(state, 1, "prepared", "prepared");
                Assert.assertTrue(state.joinCommitBatch(4));
                Assert.assertEquals(1, state.getCommitBatchTableCount());
                state.clearMessageState();
                // Another table joins, alone and next to the batch's first table.
                prepareLongBlocks(state, 1, "other");
                Assert.assertTrue(state.joinCommitBatch(5));
                Assert.assertEquals(2, state.getCommitBatchTableCount());
                state.clearMessageState();
                prepareLongBlocks(state, 1, "prepared", "other");
                Assert.assertTrue(state.joinCommitBatch(6));
                Assert.assertEquals(2, state.getCommitBatchTableCount());
                state.clearMessageState();
                Assert.assertTrue(state.commitBatch());
                Assert.assertEquals(6, state.getHighestProcessedSequence());
                Assert.assertFalse(state.isCommitBatchPending());
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM prepared").noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
            assertQuery("SELECT count() FROM other").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            Assert.assertEquals("one commit per table", preparedTxn + 1,
                    engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("prepared")));
            Assert.assertEquals("one commit per table", otherTxn + 1,
                    engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("other")));
        });
    }

    @Test
    public void testPreparedSingletonDropAfterAdmissionLosesBatch() throws Exception {
        assertBatchLostToReplacement(true, true);
    }

    @Test
    public void testPreparedSingletonDropBeforeAdmissionCutsBatch() throws Exception {
        assertBatchLostToReplacement(true, false);
    }

    @Test
    public void testPreparedSingletonReplacementAfterAdmissionLosesBatch() throws Exception {
        assertBatchLostToReplacement(false, true);
    }

    @Test
    public void testPreparedSingletonReplacementBeforeAdmissionCutsBatch() throws Exception {
        assertBatchLostToReplacement(false, false);
    }

    /**
     * Connection-reuse resets in {@code onDisconnected()}. The state instance
     * stays in the HttpConnectionContext's LocalValue slot across reconnects,
     * so every close-echo-wait flag must be reset or the NEXT connection on
     * this context inherits it:
     * <ul>
     *   <li>{@code hasLostCloseEchoSync} left set makes the reused
     *       connection's resumeRecv gate discard every valid receive;</li>
     *   <li>{@code roleChangeCloseInitiated} left set lets an unrelated
     *       fatal CLOSE on the reused durable-ack connection arm an
     *       erroneous close-echo wait (beginCloseEchoWaitIfEligible keys on
     *       this mark);</li>
     *   <li>{@code closeEchoDeadline} left set makes the reused connection
     *       believe a close handshake is already in progress.</li>
     * </ul>
     */
    @Test
    public void testOnDisconnectedResetsCloseEchoWaitState() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);

                // Drive the connection into the terminal close-echo shape:
                // role-change close initiated, echo wait armed, frame sync
                // lost behind an unparseable jammed frame.
                state.initiateRoleChangeClose();
                state.beginCloseEchoWait();
                state.onCloseEchoSyncLost();
                Assert.assertTrue("test scaffolding", state.isRoleChangeCloseInitiated());
                Assert.assertTrue("test scaffolding", state.isAwaitingCloseEcho());
                Assert.assertTrue("test scaffolding", state.hasLostCloseEchoSync());

                state.onDisconnected();

                Assert.assertFalse(
                        "hasLostCloseEchoSync must reset on disconnect: left set, the reused "
                                + "connection's resumeRecv gate reads-and-discards every valid receive "
                                + "and the next client on this context can never ingest anything",
                        state.hasLostCloseEchoSync()
                );
                Assert.assertFalse(
                        "roleChangeCloseInitiated must reset on disconnect: left set, an unrelated "
                                + "fatal CLOSE on the reused durable-ack connection satisfies "
                                + "beginCloseEchoWaitIfEligible and arms a close-echo wait for an echo "
                                + "contract that connection never entered",
                        state.isRoleChangeCloseInitiated()
                );
                Assert.assertFalse(
                        "closeEchoDeadline must reset on disconnect",
                        state.isAwaitingCloseEcho()
                );
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testAddDataIgnoresZeroLengthInput() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // lo == hi → len=0 → early return
                long ptr = Unsafe.malloc(64, MemoryTag.NATIVE_HTTP_CONN);
                try {
                    state.addData(ptr, ptr);
                    Assert.assertTrue(state.isOk());
                } finally {
                    Unsafe.free(ptr, 64, MemoryTag.NATIVE_HTTP_CONN);
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testAddDataRejectsWhenExceedingMaxBufferSize() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                        @Override
                        public long getMaxRecvBufferSize() {
                            return 256;
                        }
                    };
            QwpIngressProcessorState state = new QwpIngressProcessorState(64, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Add 200 bytes — should succeed (200 <= 256)
                long ptr = Unsafe.malloc(200, MemoryTag.NATIVE_HTTP_CONN);
                try {
                    state.addData(ptr, ptr + 200);
                    Assert.assertTrue("first addData should succeed", state.isOk());
                } finally {
                    Unsafe.free(ptr, 200, MemoryTag.NATIVE_HTTP_CONN);
                }

                // Add 100 more bytes — total 300 > 256, should reject
                ptr = Unsafe.malloc(100, MemoryTag.NATIVE_HTTP_CONN);
                try {
                    state.addData(ptr, ptr + 100);
                    Assert.assertFalse("should reject when exceeding max buffer size", state.isOk());
                } finally {
                    Unsafe.free(ptr, 100, MemoryTag.NATIVE_HTTP_CONN);
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testAlterColumnTypeWithBufferedRowsAppliesOnNextLookup() throws Exception {
        // C4: an ALTER COLUMN TYPE that lands while the cached writer still
        // holds buffered uncommitted rows exercises goActive()'s hardest path --
        // rollUncommittedToNewSegment converts the buffered column data into the
        // new type. The buffered row must survive the refresh and commit with
        // the new column type.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alter_buf (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("alter_buf"), null, null, 1
                );
                Assert.assertNotNull(tud);
                TableWriter.Row row = tud.getWriter().newRow(1_000_000L);
                row.putLong(1, 42);
                row.append();
                Assert.assertFalse(tud.isFirstRow());

                execute("ALTER TABLE alter_buf ALTER COLUMN v TYPE DOUBLE");
                drainWalQueue();

                // The cache hit applies the pending structure change; the entry
                // survives (same identity, same token).
                WalTableUpdateDetails again = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("alter_buf"), null, null, 1
                );
                Assert.assertSame(tud, again);

                // A second row, written through the SAME writer right after the
                // cache-hit lookup, using the new column type and an index
                // re-resolved from the writer's own (possibly refreshed)
                // metadata -- exactly as a real caller would after a lookup.
                // WalWriter.commit() has its own last-resort structure-version
                // check, so a lookup that skips applyPendingStructureChanges
                // would still self-heal for a row buffered entirely before the
                // ALTER -- but it cannot retroactively fix a row whose bytes
                // were written under stale metadata: putDouble() writes straight
                // into the column's memory without a type check, so this row
                // only survives the eventual conversion correctly if the
                // writer's metadata was already DOUBLE at the moment it was
                // written.
                int vIndex = again.getWriter().getMetadata().getColumnIndex("v");
                TableWriter.Row row2 = again.getWriter().newRow(2_000_000L);
                row2.putDouble(vIndex, 84.5);
                row2.append();

                again.commit(false);
                drainWalQueue();
                assertQuery("SELECT v FROM alter_buf")
                        .noLeakCheck()
                        .expectSize()
                        .returns("v\n42.0\n84.5\n");
            }
        });
    }

    @Test
    public void testCommitReleasesDeferredWatermarkClamp() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Deferred rows buffered -> clamp armed.
                state.markUncommittedDeferredRows();
                Assert.assertTrue(state.hasUncommittedDeferredRows());

                // The group-closing commit (commitAll) releases the clamp and
                // the watermark may then cover the whole deferred group.
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.commit();
                Assert.assertTrue(state.isOk());
                Assert.assertFalse(state.hasUncommittedDeferredRows());

                state.setHighestProcessedSequence(7);
                Assert.assertEquals(7, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredClampResetOnClearAndDisconnect() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // clear() rolls the deferred rows back -> clamp released (the
                // frames were never acked; the client replays them).
                state.markUncommittedDeferredRows();
                state.clear();
                Assert.assertFalse(state.hasUncommittedDeferredRows());
                state.setHighestProcessedSequence(3);
                Assert.assertEquals(3, state.getHighestProcessedSequence());

                // clearMessageState() (between deferred frames of one group)
                // must NOT release the clamp -- the rows are still uncommitted.
                state.markUncommittedDeferredRows();
                state.clearMessageState();
                Assert.assertTrue(state.hasUncommittedDeferredRows());

                // onDisconnected() resets everything.
                state.onDisconnected();
                Assert.assertFalse(state.hasUncommittedDeferredRows());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    /**
     * Every path that frees an entry drops its QWP caches, also when closing its writer throws.
     */
    @Test
    public void testEntryFreedByFailingWriterCloseKeepsNoQwpCache() throws Exception {
        // Closing a WAL writer msyncs its column files only when the commit mode is not NOSYNC,
        // and the suite runs either mode, so pin one whose msync failure does not stop the engine.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "async");
        final AtomicBoolean isMsyncFailing = new AtomicBoolean();
        final AtomicInteger failedMsyncCount = new AtomicInteger();
        final AtomicBoolean isChangeLogOpenFailing = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (isMsyncFailing.get()) {
                    failedMsyncCount.incrementAndGet();
                    throw CairoException.critical(5).put("could not msync");
                }
                super.msync(addr, len, async);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_txnlog.meta.d") && isChangeLogOpenFailing.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(() -> {
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration));
            final QwpTudCache.CommittedTxnConsumer consumer = (tableName, tableDirName, seqTxn) -> {
            };
            final Utf8String gone = new Utf8String("gone");
            final String[] removals = {
                    "reset", "distressed clear", "releaseIdleWriters", "stale lookup", "failed lookup",
                    "commitAll", "commitIfMaxUncommittedRowsReached", "commitAllBestEffort", "commitWalTables"
            };
            for (String removal : removals) {
                execute("CREATE TABLE gone (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // The cache creates no tables, so a lookup of the dropped table opens no writer. A max
                // of one uncommitted row: the appender commits the row of its block.
                try (
                        QwpTudCache cache = new QwpTudCache(engine, true, false, defaultColumnTypes, PartitionBy.DAY, -1, 1);
                        QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                        QwpStreamingDecoder decoder = new QwpStreamingDecoder()
                ) {
                    decoder.setSchemaCache(cache);
                    final WalTableUpdateDetails tud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                    final ObjList<QwpColumnDef> schema = appendOneRow(decoder, appender, tud, "gone", null, true);
                    Assert.assertTrue(removal + ": the entry keeps the column mapping", appender.isSchemaSettled(schema, tud));
                    Assert.assertSame(removal + ": the entry keeps the parse", schema, tud.getQwpSchemaCacheEntry().getColumns());
                    tud.setQwpCommitBatchSlot(0);
                    if (removal.equals("commitAll") || removal.equals("commitIfMaxUncommittedRowsReached")) {
                        // A buffered row at the cap makes the commit find the table dropped.
                        appendRow(tud);
                    }
                    if (removal.equals("failed lookup")) {
                        // A structure change makes the lookup replay the change log, which fails to
                        // open; the lookup then frees the entry and closes its distressed writer.
                        execute("ALTER TABLE gone ADD COLUMN w LONG");
                        drainWalQueue();
                        isChangeLogOpenFailing.set(true);
                    } else {
                        // A dropped table's writer cannot go back to the pool: the free closes it.
                        execute("DROP TABLE gone");
                    }
                    failedMsyncCount.set(0);
                    isMsyncFailing.set(true);
                    WalTableUpdateDetails found = null;
                    Throwable failure = null;
                    try {
                        switch (removal) {
                            case "reset" -> cache.reset();
                            case "distressed clear" -> {
                                cache.setDistressed();
                                cache.clear();
                            }
                            case "releaseIdleWriters" -> cache.releaseIdleWriters();
                            case "stale lookup", "failed lookup" ->
                                    found = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                            case "commitAll" -> cache.commitAll(consumer);
                            case "commitIfMaxUncommittedRowsReached" ->
                                    cache.commitIfMaxUncommittedRowsReached(consumer);
                            case "commitAllBestEffort" -> cache.commitAllBestEffort();
                            case "commitWalTables" -> cache.commitWalTables(0);
                            default -> throw new AssertionError(removal);
                        }
                    } catch (Throwable th) {
                        failure = th;
                    } finally {
                        isMsyncFailing.set(false);
                        isChangeLogOpenFailing.set(false);
                    }
                    Assert.assertTrue(removal + ": the writer close must fail", failedMsyncCount.get() > 0);
                    switch (removal) {
                        // The commit paths let the close failure propagate.
                        case "commitAll", "commitIfMaxUncommittedRowsReached" -> assertMsyncFailure(removal, failure);
                        // The lookup throws its own failure, which carries the close failure.
                        case "failed lookup" -> {
                            if (!(failure instanceof CairoException lookupFailure)) {
                                throw new AssertionError(removal + ": the lookup must fail", failure);
                            }
                            TestUtils.assertContains(lookupFailure.getFlyweightMessage(), "could not open");
                            TestUtils.assertContains(lookupFailure.getFlyweightMessage(), "_txnlog.meta.d");
                            Assert.assertEquals(removal, 1, lookupFailure.getSuppressed().length);
                            assertMsyncFailure(removal, lookupFailure.getSuppressed()[0]);
                        }
                        // The other paths log the close failure and go on.
                        default -> {
                            if (failure != null) {
                                throw new AssertionError(removal + ": the free must not throw", failure);
                            }
                        }
                    }
                    Assert.assertNull(removal + ": the stale lookup must not create the dropped table", found);
                    Assert.assertEquals(removal, 0, cache.size());
                    Assert.assertNull(removal, cache.getCachedTableUpdateDetails(gone));
                    Assert.assertFalse(removal + ": a freed entry keeps no cache", tud.hasQwpCaches());
                    Assert.assertEquals(removal + ": a freed entry holds no commit batch slot", -1, tud.getQwpCommitBatchSlot());

                    // The cache goes on serving the table, re-created where it was dropped.
                    if (!removal.equals("failed lookup")) {
                        execute("CREATE TABLE gone (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    }
                    final WalTableUpdateDetails fresh = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                    Assert.assertNotNull(removal, fresh);
                    Assert.assertNotSame(removal, tud, fresh);
                    final ObjList<QwpColumnDef> freshSchema = appendOneRow(decoder, appender, fresh, "gone", null, true);
                    Assert.assertSame(removal + ": the new entry keeps the parse", freshSchema, fresh.getQwpSchemaCacheEntry().getColumns());
                    try {
                        cache.commitAll(consumer);
                    } catch (Throwable th) {
                        throw new AssertionError(removal + ": the commit through the new entry must succeed", th);
                    }
                }
                drainWalQueue();
                // The row written after the failure; the altered table also kept the row that the
                // appender committed before it.
                assertQuery("SELECT count() FROM gone").noLeakCheck().noRandomAccess().expectSize()
                        .returns(removal.equals("failed lookup") ? "count\n2\n" : "count\n1\n");
                execute("DROP TABLE gone");
                drainWalQueue();
            }
        });
    }

    /**
     * Outside the role-switch read lock the fenced commit trips its assert; under it, the commit goes through.
     */
    @Test
    public void testFencedCommitRequiresRoleSwitchReadLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fenced (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("fenced");
            final long txnBefore = engine.getTableSequencerAPI().lastTxn(token);
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration));
            try (QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY)) {
                final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("fenced"), null, null, 1
                );
                Assert.assertNotNull(tud);
                appendRow(tud);
                try {
                    tud.commitUnderRoleSwitchFence();
                    Assert.fail("a fenced commit outside the role-switch read lock must trip the assert");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "the caller must hold the role-switch read lock");
                }
                Assert.assertEquals("the refused commit commits nothing", txnBefore, engine.getTableSequencerAPI().lastTxn(token));
                Assert.assertFalse("the row stays uncommitted", tud.isFirstRow());

                final Lock lock = engine.getRoleSwitchReadLock();
                lock.lock();
                try {
                    tud.commitUnderRoleSwitchFence();
                } finally {
                    lock.unlock();
                }
                Assert.assertEquals("the commit under the lock commits once", txnBefore + 1, engine.getTableSequencerAPI().lastTxn(token));
                Assert.assertTrue(tud.isFirstRow());

                // A batch table always holds rows to commit: a fenced commit of none is a bug.
                lock.lock();
                try {
                    tud.commitUnderRoleSwitchFence();
                    Assert.fail("a fenced commit without rows must trip the assert");
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "a fenced commit has no rows to commit");
                } finally {
                    lock.unlock();
                }
                Assert.assertEquals("nothing more commits", txnBefore + 1, engine.getTableSequencerAPI().lastTxn(token));
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM fenced").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
        });
    }

    /**
     * No path that removes an entry leaves the lookup shortcut, the entry found last, serving it.
     */
    @Test
    public void testRemovedEntryIsNotServedAgain() throws Exception {
        final AtomicBoolean isChangeLogOpenFailing = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_txnlog.meta.d") && isChangeLogOpenFailing.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(() -> {
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration));
            final QwpTudCache.CommittedTxnConsumer consumer = (tableName, tableDirName, seqTxn) -> {
            };
            final Utf8String gone = new Utf8String("gone");
            final Utf8String kept = new Utf8String("kept");
            execute("CREATE TABLE kept (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[] removals = {
                    "commitAll", "commitIfMaxUncommittedRowsReached", "commitAllBestEffort", "commitWalTables",
                    "failed lookup", "stale lookup", "releaseIdleWriters"
            };
            for (String removal : removals) {
                for (boolean isGoneFoundLast : new boolean[]{true, false}) {
                    final String what = removal + (isGoneFoundLast ? ", removed entry found last" : ", other entry found last");
                    execute("CREATE TABLE gone (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    // A max of one uncommitted row: a single buffered row reaches it.
                    try (QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY, -1, 1)) {
                        final WalTableUpdateDetails goneTud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                        final WalTableUpdateDetails keptTud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, kept, null, null, 10);
                        Assert.assertSame(isGoneFoundLast ? goneTud : keptTud, cache.getCachedTableUpdateDetails(isGoneFoundLast ? gone : kept));
                        WalTableUpdateDetails replacement = null;
                        switch (removal) {
                            case "commitAll", "commitIfMaxUncommittedRowsReached" -> {
                                appendRow(goneTud);
                                execute("DROP TABLE gone");
                                Throwable failure = null;
                                try {
                                    if (removal.equals("commitAll")) {
                                        cache.commitAll(consumer);
                                    } else {
                                        cache.commitIfMaxUncommittedRowsReached(consumer);
                                    }
                                } catch (Throwable th) {
                                    failure = th;
                                }
                                Assert.assertTrue(what + ": the dropped table's rows must be refused", failure instanceof CairoException);
                                TestUtils.assertContains(((CairoException) failure).getFlyweightMessage(), "dropped table discarded buffered rows");
                            }
                            case "commitAllBestEffort" -> {
                                execute("DROP TABLE gone");
                                cache.commitAllBestEffort();
                            }
                            case "commitWalTables" -> {
                                execute("DROP TABLE gone");
                                cache.commitWalTables(0);
                            }
                            case "failed lookup" -> {
                                // A structure change makes the lookup replay the change log, which fails to open.
                                execute("ALTER TABLE gone ADD COLUMN w LONG");
                                drainWalQueue();
                                isChangeLogOpenFailing.set(true);
                                try {
                                    cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                                    Assert.fail(what + ": the lookup must fail");
                                } catch (CairoException expected) {
                                }
                            }
                            case "stale lookup" -> {
                                execute("DROP TABLE gone");
                                execute("CREATE TABLE gone (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                                replacement = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, gone, null, null, 10);
                                Assert.assertNotSame(goneTud, replacement);
                            }
                            case "releaseIdleWriters" -> {
                                // Uncommitted rows keep the other table's writer.
                                appendRow(keptTud);
                                cache.releaseIdleWriters();
                            }
                            default -> throw new AssertionError(removal);
                        }
                        Assert.assertSame(what, replacement, cache.getCachedTableUpdateDetails(gone));
                        Assert.assertSame(what, keptTud, cache.getCachedTableUpdateDetails(kept));
                        Assert.assertEquals(what, replacement != null ? 2 : 1, cache.size());
                    }
                    execute("DROP TABLE IF EXISTS gone");
                    drainWalQueue();
                }
            }
        });
    }

    /**
     * Not even the writer of an entry whose writer close threw stays reachable.
     */
    @Test
    public void testResetAndDistressedClearReleaseFreedEntries() throws Exception {
        // Closing a WAL writer msyncs its column files only when the commit mode is not NOSYNC,
        // and the suite runs either mode, so pin one whose msync failure does not stop the engine.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "async");
        final AtomicBoolean isMsyncFailing = new AtomicBoolean();
        final AtomicInteger failedMsyncCount = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                if (isMsyncFailing.get()) {
                    failedMsyncCount.incrementAndGet();
                    throw CairoException.critical(5).put("could not msync");
                }
                super.msync(addr, len, async);
            }
        };
        assertMemoryLeak(() -> {
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration));
            // The 16th lookup grows the table map, and the 17th lands in the grown map.
            final int tableCount = 17;
            for (int t = 0; t < tableCount; t++) {
                execute("CREATE TABLE s_t" + t + " (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            for (boolean isDistressedClear : new boolean[]{false, true}) {
                for (boolean isWriterCloseFailing : new boolean[]{false, true}) {
                    final String row = (isDistressedClear ? "distressed clear" : "reset")
                            + (isWriterCloseFailing ? ", writer close fails" : ", writer close succeeds");
                    // A failing row drops tables of its own: the free closes the writer of a dropped
                    // table instead of returning it to the pool.
                    final String prefix = isWriterCloseFailing ? (isDistressedClear ? "fc_t" : "fr_t") : "s_t";
                    if (isWriterCloseFailing) {
                        for (int t = 0; t < tableCount; t++) {
                            execute("CREATE TABLE " + prefix + t + " (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        }
                    }
                    try (QwpTudCache cache = new QwpTudCache(engine, true, false, defaultColumnTypes, PartitionBy.DAY)) {
                        final ObjList<WeakReference<Object>> freed = openAndFreeAll(
                                row, cache, prefix, tableCount, isDistressedClear, isWriterCloseFailing, isMsyncFailing, failedMsyncCount);
                        assertUnreachable(row + ": freed entries (and closed writers) still reachable", freed);

                        // The cache goes on serving tables. Using it here also keeps it reachable
                        // through the collection above.
                        if (isWriterCloseFailing) {
                            execute("CREATE TABLE " + prefix + "0 (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        }
                        Assert.assertNotNull(row, cache.getTableUpdateDetails(
                                AllowAllSecurityContext.INSTANCE, new Utf8String(prefix + 0), null, null, 1_000));
                        Assert.assertEquals(row, 1, cache.size());
                    }
                }
            }
        });
    }

    /**
     * A table's schema parse lives on its cache entry, shared by every spelling of its name, until it is freed.
     */
    @Test
    public void testSchemaParseLivesWithItsTableEntry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE parse_a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (
                    QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
                    QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                    QwpStreamingDecoder decoder = new QwpStreamingDecoder()
            ) {
                decoder.setSchemaCache(cache);
                Assert.assertNotSame("no entry, no parse kept",
                        appendOneRow(decoder, appender, null, "parse_a", null, false),
                        appendOneRow(decoder, appender, null, "parse_a", null, false));
                final ObjList<QwpColumnDef> schema;
                final WalTableUpdateDetails tud;
                try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer table = new QwpTableBuffer("parse_a")) {
                    table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(1);
                    table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                    table.nextRow();
                    final int length = encoder.encode(table);
                    final QwpTableBlockCursor block = decoder.decode(encoder.getBuffer().getBufferPtr(), length).nextTable();
                    // The table opens after the block was parsed, as on a connection's first block.
                    tud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, new Utf8String("parse_a"), null, null, 10);
                    Assert.assertNull(tud.getQwpSchemaCacheEntry().getColumns());
                    Assert.assertTrue("an empty slot is a cache", tud.hasQwpCaches());
                    Assert.assertEquals("an open table without a parse", 0, cache.getCachedSchemaCount());
                    appender.appendToWalStreaming(AllowAllSecurityContext.INSTANCE, block, tud);
                    schema = block.getSchema();
                }
                Assert.assertNull("the append leaves the entry without a parse", tud.getQwpSchemaCacheEntry().getColumns());
                Assert.assertEquals(0, cache.getCachedSchemaCount());
                final ObjList<QwpColumnDef> keptSchema = appendOneRow(decoder, appender, null, "parse_a", null, false);
                Assert.assertNotSame("the table's next block parses again", schema, keptSchema);
                Assert.assertSame("and keeps its parse in the entry", keptSchema, tud.getQwpSchemaCacheEntry().getColumns());
                Assert.assertTrue(tud.hasQwpCaches());
                Assert.assertSame(keptSchema, appendOneRow(decoder, appender, null, "parse_a", null, false));
                Assert.assertSame("the table's entry serves every spelling of its name",
                        keptSchema, appendOneRow(decoder, appender, null, "PARSE_A", null, false));
                Assert.assertEquals(1, cache.getCachedSchemaCount());
                cache.reset();
                Assert.assertFalse("a freed entry keeps no cache", tud.hasQwpCaches());
                Assert.assertEquals(0, cache.getCachedSchemaCount());
                Assert.assertNotSame("the parse went with the entry",
                        keptSchema, appendOneRow(decoder, appender, null, "parse_a", null, false));
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM parse_a").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    /**
     * Successive connections on one pooled state write more and more tables; no parse survives a disconnect.
     */
    @Test
    public void testSchemaParsesGoWithTheConnection() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                for (int connection = 1; connection <= 3; connection++) {
                    state.of(connection, AllowAllSecurityContext.INSTANCE);
                    final int tableCount = 10 * connection;
                    for (int frame = 0; frame < 2 * tableCount; frame++) {
                        prepareLongBlocks(state, 1, "conn_table_" + frame % tableCount);
                        Assert.assertTrue(state.joinCommitBatch(frame));
                        state.clearMessageState();
                    }
                    Assert.assertTrue(state.commitBatch());
                    Assert.assertEquals(tableCount, state.getCachedSchemaCount());
                    state.onDisconnected();
                    Assert.assertEquals("connection " + connection + " left parses behind", 0, state.getCachedSchemaCount());
                }
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM conn_table_0").noLeakCheck().noRandomAccess().expectSize().returns("count\n6\n");
            assertQuery("SELECT count() FROM conn_table_29").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    // An append to an entry marked dropped appends nothing.
    @Test
    public void testAppendToDroppedEntryAppendsNothing() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dropped_entry (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (
                    QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
                    QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                    QwpStreamingDecoder decoder = new QwpStreamingDecoder()
            ) {
                decoder.setSchemaCache(cache);
                final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("dropped_entry"), null, null, 10);
                tud.setIsDropped();
                appendOneRow(decoder, appender, tud, "dropped_entry", null, true);
                Assert.assertEquals(0, tud.getWriter().getUncommittedRowCount());
            }
        });
    }

    /**
     * A schema stays settled for its table while other tables resolve theirs, until its own metadata changes.
     */
    @Test
    public void testSchemaSettledFollowsEachTablesOwnResolution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE settle_a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE settle_b (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (
                    QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
                    QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                    QwpStreamingDecoder decoder = new QwpStreamingDecoder()
            ) {
                decoder.setSchemaCache(cache);
                final WalTableUpdateDetails tudA = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("settle_a"), null, null, 10);
                final WalTableUpdateDetails tudB = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("settle_b"), null, null, 10);
                final ObjList<QwpColumnDef> schemaA = appendOneRow(decoder, appender, tudA, "settle_a", null, false);
                Assert.assertFalse("a table that resolved nothing is not settled", appender.isSchemaSettled(schemaA, tudB));
                appendOneRow(decoder, appender, tudA, "settle_a", null, true);
                Assert.assertTrue(appender.isSchemaSettled(schemaA, tudA));
                final ObjList<QwpColumnDef> schemaB = appendOneRow(decoder, appender, tudB, "settle_b", null, true);
                Assert.assertNotSame(schemaA, schemaB);
                Assert.assertTrue(appender.isSchemaSettled(schemaB, tudB));
                Assert.assertTrue("b's resolution leaves a's settled", appender.isSchemaSettled(schemaA, tudA));
                Assert.assertFalse("a schema of another table does not count", appender.isSchemaSettled(schemaA, tudB));
                // A block that adds a column to a changes a's metadata version.
                appendOneRow(decoder, appender, tudA, "settle_a", "extra", true);
                Assert.assertFalse(appender.isSchemaSettled(schemaA, tudA));
                Assert.assertTrue(appender.isSchemaSettled(schemaB, tudB));
                try {
                    cache.commitAll();
                } catch (Throwable t) {
                    throw new AssertionError(t);
                }
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM settle_a").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertQuery("SELECT count() FROM settle_b").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
        });
    }

    @Test
    public void testWatermarkClampedWhileDeferredRowsUncommitted() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Committed traffic advances the watermark normally.
                state.setHighestProcessedSequence(2);
                Assert.assertEquals(2, state.getHighestProcessedSequence());

                // FLAG_DEFER_COMMIT rows buffered but uncommitted: the
                // cumulative-ack watermark must refuse to advance -- an OK ack
                // covering these frames would let a store-and-forward client
                // trim slots whose rows the server can still roll back (the
                // #7144 ack hole).
                state.markUncommittedDeferredRows();
                Assert.assertTrue(state.hasUncommittedDeferredRows());
                state.setHighestProcessedSequence(5);
                Assert.assertEquals("watermark must not advance over uncommitted deferred rows",
                        2, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    // Two arms differing only in the connection's max-uncommitted-rows cap, each
    // running the real decoder, WAL appender and TUD cache in handleBinaryMessage's
    // call order for a FLAG_DEFER_COMMIT frame. The rowless case is separate, in
    // testZeroRowDeferredFrameIsNeverAckCovered.
    @Test
    public void testDeferredFrameIsAckableOnlyOnceItsOwnRowsAreCommitted() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE defer_capped (val INT, timestamp TIMESTAMP) TIMESTAMP(timestamp) " +
                    "PARTITION BY DAY WAL");
            execute("CREATE TABLE defer_buffered (val INT, timestamp TIMESTAMP) TIMESTAMP(timestamp) " +
                    "PARTITION BY DAY WAL");

            // Cap 1: the appender force-commits the row it just wrote, so the frame's
            // own rows are durable and the ack may cover it.
            QwpIngressProcessorState capped =
                    new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(1));
            try {
                capped.of(1, AllowAllSecurityContext.INSTANCE);
                capped.setHighestProcessedSequence(2);

                Assert.assertTrue("a fired force-commit makes this frame's own rows durable",
                        driveDeferredFrame(capped, "defer_capped", 1));
                // Positive evidence a commit actually fired: an empty cache reports
                // "nothing uncommitted" too, and that is the data-loss direction, so
                // the flag alone does not discriminate. This does not isolate WHICH
                // commit fired -- the cap is on the connection, so both the
                // appender's in-append commit and the outer loop's honour it.
                Assert.assertTrue("the frame must have appended a row",
                        capped.hasAppendedRowsInMessage());
                Assert.assertEquals("the force-commit must have reported a seqTxn",
                        1, capped.getPendingAckSeqTxns().size());
                Assert.assertTrue("the reported seqTxn must be a real commit",
                        capped.getPendingAckSeqTxns().get("defer_capped") >= 0);

                capped.setHighestProcessedSequence(5);
                Assert.assertEquals("a fully committed deferred frame is ack-covered",
                        5, capped.getHighestProcessedSequence());
            } finally {
                capped.onDisconnected();
                capped.close();
            }

            // Cap Long.MAX_VALUE: nothing force-commits, the rows stay buffered, and
            // the watermark must refuse to move -- #7144's "ack implies committed".
            QwpIngressProcessorState buffered =
                    new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(Long.MAX_VALUE));
            try {
                buffered.of(2, AllowAllSecurityContext.INSTANCE);
                buffered.setHighestProcessedSequence(2);

                Assert.assertFalse("buffered rows must hold the clamp",
                        driveDeferredFrame(buffered, "defer_buffered", 2));
                Assert.assertTrue("the clamp must be armed while rows are uncommitted",
                        buffered.hasUncommittedDeferredRows());
                buffered.setHighestProcessedSequence(9);
                Assert.assertEquals("clamped while rows are uncommitted",
                        2, buffered.getHighestProcessedSequence());

                // The group-closing commit covers the buffered frame after all.
                buffered.commit();
                Assert.assertTrue(buffered.isOk());
                Assert.assertFalse(buffered.hasUncommittedDeferredRows());
                buffered.setHighestProcessedSequence(9);
                Assert.assertEquals(9, buffered.getHighestProcessedSequence());
            } finally {
                buffered.onDisconnected();
                buffered.close();
            }
        });
    }

    // Withholding a rowless deferred frame's own ack is not enough: the watermark
    // is assigned, not incremented, so the next deferred frame whose own rows have
    // become durable would carry coverage straight over it. The client's dictionary
    // chunks are exactly such frames, and the data frames after them reference the
    // ids they register.
    @Test
    public void testAckCannotJumpAWithheldRowlessDeferredFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE defer_jump (val INT, timestamp TIMESTAMP) TIMESTAMP(timestamp) " +
                    "PARTITION BY DAY WAL");

            // Cap 1 so the row-bearing frame below is genuinely ack-coverable on
            // its own -- otherwise the clamp would hold for the ordinary reason
            // and the test would prove nothing about the jump.
            QwpIngressProcessorState state =
                    new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(1));
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Frame 1: rowless deferred -- withheld.
                addNativeData(state, wrapQwpPayload(new byte[0], QwpConstants.FLAG_DEFER_COMMIT, (short) 0));
                state.processMessage();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertFalse("premise: a rowless frame is not ack-coverable",
                        state.refreshDeferredAckCoverage());
                state.withholdDeferredFrame(1);
                state.clearMessageState();

                // Frame 2: row-bearing deferred, force-committed by the cap, so
                // it IS ack-coverable on its own merits.
                Assert.assertTrue("premise: frame 2 is ack-coverable",
                        driveDeferredFrame(state, "defer_jump", 1));

                // ...but covering it would also cover frame 1, so the ack stops
                // just short of the rowless frame instead.
                state.setHighestProcessedSequence(2);
                Assert.assertEquals("an ack must not jump the withheld rowless frame",
                        0, state.getHighestProcessedSequence());

                // Everything before the rowless frame is still covered: those
                // frames precede it, so nothing there can depend on it, and
                // refusing them would leave durable rows to be replayed.
                Assert.assertEquals("frames before the rowless one must still be covered",
                        0, state.getHighestProcessedSequence());

                // A second rowless frame further along must not relax the first.
                // The client emits a LOOP of dictionary chunks, so several
                // rowless sequences are live at once, and keeping the latest
                // instead of the earliest would let an ack cover the earlier
                // ones.
                // markRowlessDeferredSequence directly: withholdDeferredFrame
                // would no-op here, because the frame just driven appended rows.
                state.markRowlessDeferredSequence(3);
                state.setHighestProcessedSequence(2);
                Assert.assertEquals("the EARLIEST rowless frame is the one that binds",
                        0, state.getHighestProcessedSequence());

                // The group-closing commit covers both, so the block lifts.
                state.commit();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.setHighestProcessedSequence(3);
                Assert.assertEquals("commitAll covers the rowless frames too",
                        3, state.getHighestProcessedSequence());

                // The state outlives a connection, so a marker left behind would
                // pin the NEXT connection's watermark below it for good.
                state.markRowlessDeferredSequence(0);
                state.onDisconnected();
                state.of(2, AllowAllSecurityContext.INSTANCE);
                state.setHighestProcessedSequence(4);
                Assert.assertEquals("a fresh connection must not inherit the marker",
                        4, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    /**
     * Two tables of 20 columns, past the initial mapping and schema-cache capacity, alternate in one batch.
     */
    @Test
    public void testWideSchemaFramesJoinCommitBatch() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder columns = new StringBuilder();
            for (int c = 0; c < 20; c++) {
                columns.append("column_").append(c).append(" LONG, ");
            }
            execute("CREATE TABLE wide_a (" + columns + "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wide_b (" + columns + "ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                for (int seq = 0; seq < 4; seq++) {
                    try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                         QwpTableBuffer table = new QwpTableBuffer(seq % 2 == 0 ? "wide_a" : "wide_b")) {
                        for (int c = 0; c < 20; c++) {
                            table.getOrCreateColumn("column_" + c, QwpConstants.TYPE_LONG, false).addLong(seq * 100L + c);
                        }
                        table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L + seq);
                        table.nextRow();
                        int length = encoder.encode(table);
                        long address = encoder.getBuffer().getBufferPtr();
                        state.addData(address, address + length);
                    }
                    state.prepareMessage();
                    Assert.assertTrue(state.joinCommitBatch(seq));
                    state.clearMessageState();
                }
                Assert.assertEquals(2, state.getCommitBatchTableCount());
                Assert.assertTrue(state.commitBatch());
            }
            drainWalQueue();
            assertQuery("SELECT column_0, column_19 FROM wide_a").noLeakCheck().expectSize().returns("""
                    column_0\tcolumn_19
                    0\t19
                    200\t219
                    """);
            assertQuery("SELECT column_0, column_19 FROM wide_b").noLeakCheck().expectSize().returns("""
                    column_0\tcolumn_19
                    100\t119
                    300\t319
                    """);
        });
    }

    // A deferred frame that appends NO rows must never be ack-covered, however
    // clean the connection is: the client's dictionary chunks are exactly this
    // frame, and the data frames behind them reference the ids they register.
    @Test
    public void testZeroRowDeferredFrameIsNeverAckCovered() throws Exception {
        assertMemoryLeak(() -> {
            // Cap 1 so nothing can be blamed on rows sitting uncommitted: this
            // connection is as clean as it gets.
            QwpIngressProcessorState state =
                    new QwpIngressProcessorState(1024, 4096, engine, lineConfigWithCap(1));
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // A bare QWP header: tableCount = 0, FLAG_DEFER_COMMIT.
                addNativeData(state, wrapQwpPayload(new byte[0], QwpConstants.FLAG_DEFER_COMMIT, (short) 0));
                Assert.assertTrue(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.getErrorText(), state.isOk());

                Assert.assertFalse("premise: the frame appended nothing",
                        state.hasAppendedRowsInMessage());
                Assert.assertFalse("premise: the connection holds nothing uncommitted -- so the"
                                + " clamp alone would release here, which is precisely the hazard",
                        state.refreshUncommittedDeferredRows());

                Assert.assertFalse("a zero-row deferred frame must never be ack-covered",
                        state.refreshDeferredAckCoverage());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredAckCoverageReusesForceCommitTraversalResult() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());
                state.refreshDeferredAckCoverage();

                Assert.assertEquals(
                        "the deferred ACK decision must reuse the force-commit traversal result",
                        0,
                        fake.hasUncommittedRowsCallCount
                );
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    // Both directions matter: a single dirty table must hold the clamp, and only
    // genuinely full coverage may release it. A stub returning false is the
    // data-loss direction.
    @Test
    public void testHasUncommittedRowsTracksEveryLiveTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unc_a (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE unc_b (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tudA = tudOf(cache, "unc_a");
                WalTableUpdateDetails tudB = tudOf(cache, "unc_b");
                Assert.assertFalse("two clean tables hold nothing", cache.hasUncommittedRows());

                tudA.getWriter().newRow(1_000_000L).append();
                Assert.assertTrue("one dirty table is enough", cache.hasUncommittedRows());

                // Both dirty, then commit B only -- the shape the per-table
                // force-commit produces on a multi-table connection. B must
                // really hold rows first, or committing it is a no-op
                // (TableUpdateDetails.commit short-circuits on an empty writer)
                // and the assertion below would just restate the line above.
                tudB.getWriter().newRow(1_500_000L).append();
                final long seqTxnBefore = tudB.getLastSeqTxn();
                tudB.commit(false);
                Assert.assertTrue("premise: committing B must advance its txn",
                        tudB.getLastSeqTxn() > seqTxnBefore);
                Assert.assertTrue("B is clean now, but A still holds rows",
                        tudB.isFirstRow());
                Assert.assertTrue("a partial commit must not release the clamp", cache.hasUncommittedRows());

                try {
                    cache.commitAll();
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertFalse("full coverage releases the clamp", cache.hasUncommittedRows());

                // A dropped table's buffered rows are discarded on eviction, so
                // they are not "uncommitted rows" this connection can still
                // commit; the commit loops raise on the discard separately.
                tudB.getWriter().newRow(2_000_000L).append();
                Assert.assertTrue("premise: B is dirty again", cache.hasUncommittedRows());
                tudB.setIsDropped();
                Assert.assertFalse("a dropped table must not hold the clamp", cache.hasUncommittedRows());
            }
        });
    }

    @Test
    public void testCollectDurableProgressMultiTable() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(
                        new String[]{"t1", "t2"},
                        new String[]{"t1~1", "t2~1"},
                        new long[]{10L, 20L}
                );
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("t1~1", 10L);
                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(10L, progress.get("t1"));

                registry.set("t2~1", 20L);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(2, progress.size());
                Assert.assertEquals(10L, progress.get("t1"));
                Assert.assertEquals(20L, progress.get("t2"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressOnlyReportsNewProgress() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("t~1", 10L);

                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());

                state.onDurableAckSent();

                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(0, progress.size());

                // A new commit re-enters the table into the pending set.
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{15L});
                state.setHighestProcessedSequence(1);
                state.commit();

                registry.set("t~1", 15L);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(15L, progress.get("t"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressClampsDropSentinelToPendingSeqTxn() throws Exception {
        // Enterprise's replicated tier answers MAX_VALUE for a dropped table. Forwarding that sentinel would
        // raise the client's per-name watermark to MAX_VALUE for the rest of the connection, and every later
        // commit to a re-created table of the same name would then be trimmed on its OK, before it is
        // durable. Every report is clamped to the connection's own pending seqTxn instead.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"dropped"}, new String[]{"dropped~1"}, new long[]{42L});
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("dropped~1", Long.MAX_VALUE);

                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(42L, progress.get("dropped"));
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnDurableAckSentPrunesCaughtUpTables() throws Exception {
        // The per-connection pending maps pendingDurableSeqTxns and
        // lastDurableSeqTxns must not grow one entry per unique table name for
        // the connection's lifetime. When the durable watermark catches up to
        // the committed seqTxn for a table, onDurableAckSent prunes both, and a
        // later commit to the same name re-populates them via
        // recordCommittedTable. tableIncarnations keeps one small entry per
        // name, as the client keeps one watermark per name: it places a
        // re-created table's seqTxns above that watermark.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Commit 500 distinct rotating tables. Each one catches up
                // immediately (durable watermark == committed seqTxn) so
                // onDurableAckSent should prune each one and leave the maps
                // empty. Without the fix, all 500 entries would accumulate.
                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                for (int i = 0; i < 500; i++) {
                    String tableName = "t" + i;
                    String dirName = tableName + "~1";
                    long seqTxn = 10L + i;
                    fake.queueCommit(new String[]{tableName}, new String[]{dirName}, new long[]{seqTxn});
                    state.setHighestProcessedSequence(i);
                    state.commit();
                    registry.set(dirName, seqTxn);
                    io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                    Assert.assertEquals(1, progress.size());
                    state.onDurableAckSent();
                }

                Assert.assertEquals(
                        "pendingDurableSeqTxns must be empty after all tables caught up",
                        0, fieldSize(state, "pendingDurableSeqTxns")
                );
                Assert.assertEquals(
                        "tableIncarnations keeps one entry per table name",
                        500, fieldSize(state, "tableIncarnations")
                );
                Assert.assertEquals(0, fieldSize(state, "retiredIncarnations"));
                Assert.assertEquals(
                        "lastDurableSeqTxns must be pruned alongside pending entries",
                        0, fieldSize(state, "lastDurableSeqTxns")
                );

                // Sanity: a fresh commit to a previously-pruned table name
                // still produces a durable ack for positive progress.
                fake.queueCommit(new String[]{"t0"}, new String[]{"t0~1"}, new long[]{999L});
                state.setHighestProcessedSequence(500);
                state.commit();
                registry.set("t0~1", 999L);
                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(999L, progress.get("t0"));

                state.onDisconnected();
                Assert.assertEquals(0, fieldSize(state, "tableIncarnations"));
                Assert.assertEquals(0, fieldSize(state, "pendingDurableSeqTxns"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testRecordCommittedTableSkipsDurableMapsWhenDisabled() throws Exception {
        // Regression: connections that did not opt into durable-ack (no
        // X-QWP-Request-Durable-Ack header) must not pay the tracking cost.
        // recordCommittedTable must leave its per-name durable maps empty
        // while durableAckEnabled is false, or it leaks one entry per unique
        // table name for the connection's lifetime.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                // durableAckEnabled is false by default
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                for (int i = 0; i < 50; i++) {
                    String tableName = "t" + i;
                    String dirName = tableName + "~1";
                    fake.queueCommit(new String[]{tableName}, new String[]{dirName}, new long[]{10L + i});
                    state.setHighestProcessedSequence(i);
                    state.commit();
                }

                Assert.assertEquals(0, fieldSize(state, "tableIncarnations"));
                Assert.assertEquals(0, fieldSize(state, "lastDurableSeqTxns"));
                Assert.assertEquals(0, fieldSize(state, "pendingDurableSeqTxns"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressDroppedTableThenRecreated() throws Exception {
        // Regression: when a table is dropped and re-created with the same name
        // on the same connection, durable acks for the re-created table must
        // still be reported. The client keys its watermarks by table name and
        // already holds 10 for "orders", so the new incarnation's seqTxn 5 is
        // placed above it on the wire (5 + offset 6 = 11); reporting a raw 5
        // would be shadowed by the old watermark, and the client would trim the
        // new incarnation's frame on its OK, before it is durable.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // 1. Commit to "orders" (dir "orders~1")
                fake.queueCommit(new String[]{"orders"}, new String[]{"orders~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("orders~1", 10L);
                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                state.onDurableAckSent();

                // 2. Table dropped — registry sets MAX_VALUE sentinel.
                // The table already left the pending set (durable caught up to
                // committed), so the sentinel is not reported to this connection.
                registry.set("orders~1", Long.MAX_VALUE);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(0, progress.size());

                // 3. Table re-created with same name, new dir "orders~2"
                fake.queueCommit(new String[]{"orders"}, new String[]{"orders~2"}, new long[]{5L});
                state.setHighestProcessedSequence(1);
                state.commit();

                Assert.assertEquals(11L, state.getPendingAckSeqTxns().get("orders"));
                registry.set("orders~2", 4L);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(10L, progress.get("orders"));

                // 4. Upload completes for new incarnation
                registry.set("orders~2", 5L);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(
                        "durable ack must be reported for re-created table",
                        1, progress.size()
                );
                Assert.assertEquals(11L, progress.get("orders"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressDroppedTableCoversPendingLocalWork() throws Exception {
        // A LOCAL-tier connection committed to a table that was then dropped before its local frontier was
        // reported. The dropped directory never resolves again, so without drop handling the entry stays
        // pending forever and the client's in-order trim stalls behind it. The drop is durable in the name
        // registry before it becomes visible, so the committed rows need no replay: the pending seqTxn is
        // covered, reported, and pruned. isDurableWorkFullyCovered must agree with collectDurableProgress.
        assertMemoryLeak(() -> {
            execute("create table dropped_local (ts timestamp, v long) timestamp(ts) partition by day wal");
            final TableToken token = engine.verifyTableName("dropped_local");
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.LOCAL);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                fake.queueCommit(new String[]{"dropped_local"}, new String[]{token.getDirName()}, new long[]{3L});
                state.setHighestProcessedSequence(0);
                state.commit();

                final DurableAckRegistry registry = engine.getDurableAckRegistry();
                state.collectDurableProgress(registry);
                Assert.assertFalse(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));

                execute("drop table dropped_local");

                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(3L, progress.get("dropped_local"));
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressDroppedThenRecreatedBeforeAck() throws Exception {
        // The producer keeps writing to a dropped table: its next frame auto-creates a new table under the
        // same name, so this connection commits to the new directory before any poll saw the drop. The
        // old incarnation reached seqTxn 3, the new one starts at seqTxn 1. The client still holds entries
        // up to 3 for the name, so the old incarnation must be reported covered (it is gone), and the new
        // incarnation's seqTxns must reach the wire above 3 -- otherwise a report of the new frontier would
        // also cover the new entries the old values shadow.
        assertMemoryLeak(() -> {
            execute("create table recreated (ts timestamp, v long) timestamp(ts) partition by day wal");
            final String oldDirName = engine.verifyTableName("recreated").getDirName();
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.LOCAL);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                fake.queueCommit(new String[]{"recreated"}, new String[]{oldDirName}, new long[]{3L});
                state.setHighestProcessedSequence(0);
                state.commit();
                Assert.assertEquals(3L, state.getPendingAckSeqTxns().get("recreated"));
                state.onAckSent(0);

                execute("drop table recreated");
                execute("create table recreated (ts timestamp, v long) timestamp(ts) partition by day wal");
                final String newDirName = engine.verifyTableName("recreated").getDirName();
                Assert.assertNotEquals(oldDirName, newDirName);
                fake.queueCommit(new String[]{"recreated"}, new String[]{newDirName}, new long[]{1L});
                state.setHighestProcessedSequence(1);
                state.commit();
                final long newWireSeqTxn = state.getPendingAckSeqTxns().get("recreated");
                Assert.assertTrue("the new incarnation's seqTxn must reach the wire above the old incarnation's 3, got "
                        + newWireSeqTxn, newWireSeqTxn > 3L);

                // The old directory is gone; the new one reports its own frontier.
                final long[] newFrontier = {-1L};
                final DurableAckRegistry registry = new DurableAckRegistry() {
                    @Override
                    public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                        return io.questdb.std.Chars.equals(tableDirName, newDirName)
                                ? newFrontier[0]
                                : engine.getDurableAckRegistry().getLocalDurableSeqTxn(tableDirName);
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
                        return !DurabilityTier.hasReplicated(tiers);
                    }

                    @Override
                    public void onTableDropped(TableToken tableToken) {
                    }
                };

                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals("the old incarnation is covered, the new one is not", 3L, progress.get("recreated"));
                Assert.assertFalse(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));
                state.onDurableAckSent();
                Assert.assertTrue(state.hasPendingDurableWork());

                newFrontier[0] = 1L;
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));
                progress = state.collectDurableProgress(registry);
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertEquals(newWireSeqTxn, progress.get("recreated"));
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressLiveOldIncarnationGatesNewOne() throws Exception {
        // The old incarnation is not gone: the table was renamed away (its directory still resolves) and
        // a new table took the name. Its commits must be covered by its own frontier before anything of
        // the new incarnation may be reported under the shared name, because any report of the name
        // covers every lower value the client holds for it.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.LOCAL);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{3L});
                state.setHighestProcessedSequence(0);
                state.commit();
                fake.queueCommit(new String[]{"t"}, new String[]{"t~2"}, new long[]{1L});
                state.setHighestProcessedSequence(1);
                state.commit();
                final long newWireSeqTxn = state.getPendingAckSeqTxns().get("t");
                Assert.assertEquals(4L, newWireSeqTxn);

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("t~1", 1L);
                registry.set("t~2", 1L);
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals("only the old incarnation's own progress may be reported", 1L, progress.get("t"));
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));
                state.onDurableAckSent();

                registry.set("t~1", 3L);
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(newWireSeqTxn, progress.get("t"));
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressWalksRetiredIncarnationsInOrder() throws Exception {
        // One name, three directories in a row before any durable ack: t~1 (seqTxn 3), t~2 (seqTxn 1) and
        // t~3 (seqTxn 2) reach the wire as 3, 4 and 5. Under a LOCAL|REPLICATED grant both streams must
        // walk the incarnations oldest first and stop at the first one their frontier does not cover.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                state.setDurableAckTiers(DurabilityTier.LOCAL | DurabilityTier.REPLICATED);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                final String[] dirNames = {"t~1", "t~2", "t~3"};
                final long[] seqTxns = {3L, 1L, 2L};
                for (int i = 0; i < dirNames.length; i++) {
                    fake.queueCommit(new String[]{"t"}, new String[]{dirNames[i]}, new long[]{seqTxns[i]});
                    state.setHighestProcessedSequence(i);
                    state.commit();
                    Assert.assertEquals(3L + i, state.getPendingAckSeqTxns().get("t"));
                }
                Assert.assertEquals(2, fieldSize(state, "retiredIncarnations"));

                TwoTierDurableAckRegistry registry = new TwoTierDurableAckRegistry();
                registry.setReplicated("t~1", 3L);
                registry.setReplicated("t~2", 0L);
                registry.setLocal("t~1", 3L);
                registry.setLocal("t~2", 1L);
                registry.setLocal("t~3", 1L);
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals("replicated: t~1 covered, t~2 not", 3L, progress.get("t"));
                Assert.assertEquals("local: t~1 and t~2 covered, t~3 at its own seqTxn 1",
                        4L, state.getLocalDurableProgressSnapshot().get("t"));
                Assert.assertFalse(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));
                state.onDurableAckSent();
                Assert.assertEquals("the reported t~1 is released", 1, fieldSize(state, "retiredIncarnations"));

                // t~2 dropped (Enterprise's replicated drop sentinel), t~3 replicated through its seqTxn 2.
                registry.setReplicated("t~2", Long.MAX_VALUE);
                registry.setReplicated("t~3", 2L);
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));
                progress = state.collectDurableProgress(registry);
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
                Assert.assertEquals(5L, progress.get("t"));
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
                Assert.assertEquals(0, fieldSize(state, "retiredIncarnations"));

                state.onDisconnected();
                Assert.assertEquals("released incarnations are pooled for reuse", 3, fieldSize(state, "incarnationPool"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressIsEmptyWhenDisabled() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setHighestProcessedSequence(5);

                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(new FakeDurableAckRegistry());
                Assert.assertEquals(0, progress.size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCollectDurableProgressSelectsByTier() throws Exception {
        // collectDurableProgress must select the frontier for the connection's
        // negotiated tier, never max() the two tiers together. localDurableSeqTxn
        // >= uploadedSeqTxn holds in practice, so a max() resolves to the local
        // frontier and downgrades a REPLICATED (failover-safe) client to LOCAL
        // (power-loss-safe) durability.
        assertMemoryLeak(() -> {
            // registry where local (10) >= uploaded (4), as always holds in practice
            DurableAckRegistry registry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return 10;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    return 4;
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return true;
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };

            // REPLICATED connection must not advance past the uploaded frontier. The pending seqTxn sits
            // above both frontiers, so the per-connection cap does not mask the selection.
            QwpIngressProcessorState replicated = newStateWithPendingTable("t", "t~1", 20L);
            try {
                replicated.setDurableAckEnabled(true);
                replicated.setDurableAckTiers(DurabilityTier.REPLICATED);
                Assert.assertEquals(4, replicated.collectDurableProgress(registry).get("t"));
            } finally {
                replicated.onDisconnected();
                replicated.close();
            }

            // LOCAL connection may advance to the local (fdatasync) frontier.
            QwpIngressProcessorState local = newStateWithPendingTable("t", "t~1", 20L);
            try {
                local.setDurableAckEnabled(true);
                local.setDurableAckTiers(DurabilityTier.LOCAL);
                Assert.assertEquals(10, local.collectDurableProgress(registry).get("t"));
            } finally {
                local.onDisconnected();
                local.close();
            }
        });
    }

    @Test
    public void testDurableWorkCoverageSelectsByTier() throws Exception {
        // isDurableWorkFullyCovered gates the role-change close's exactly-once guard: it asks whether the
        // final durable ack about to be flushed covers all of this connection's committed work.
        // collectDurableProgress builds that ack from the connection's negotiated tier, so this predicate
        // must read the same frontier. The replicated frontier is always -1 for a LOCAL-tier connection in
        // OSS: reading it would make every LOCAL role-change close burn the full grace budget and log the
        // "closing with un-acked durable work" alarm although the local frontier covers everything.
        assertMemoryLeak(() -> {
            // Asymmetric registry: the local (fdatasync) frontier covers the pending seqTxn 1; the
            // replicated (upload) frontier does not. This is the OSS shape, which has no upload pipeline.
            DurableAckRegistry registry = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return 1;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    return -1;
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return !DurabilityTier.hasReplicated(tiers);
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };

            // A LOCAL-tier connection is fully covered: its ack will advance the client's replay watermark
            // past everything it committed, so the close may complete immediately.
            QwpIngressProcessorState local = newStateWithPendingTable("t", "t~1");
            try {
                local.setDurableAckTiers(DurabilityTier.LOCAL);
                Assert.assertTrue(
                        "a LOCAL-tier connection must be judged covered by the LOCAL frontier",
                        local.isDurableWorkFullyCovered(registry));
            } finally {
                local.onDisconnected();
                local.close();
            }

            // A REPLICATED-tier connection asked for a stronger guarantee this registry cannot yet meet, so
            // it must not be judged covered -- the tier selection must not simply always pick the (weaker,
            // numerically higher) local frontier either.
            QwpIngressProcessorState replicated = newStateWithPendingTable("t", "t~1");
            try {
                replicated.setDurableAckTiers(DurabilityTier.REPLICATED);
                Assert.assertFalse(
                        "a REPLICATED-tier connection must NOT be satisfied by the weaker LOCAL frontier",
                        replicated.isDurableWorkFullyCovered(registry));
            } finally {
                replicated.onDisconnected();
                replicated.close();
            }

            // Once the replicated frontier catches up, the REPLICATED connection is covered too.
            DurableAckRegistry caughtUp = new DurableAckRegistry() {
                @Override
                public long getLocalDurableSeqTxn(CharSequence tableDirName) {
                    return 5;
                }

                @Override
                public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
                    return 1;
                }

                @Override
                public boolean isEnabled() {
                    return true;
                }

                @Override
                public boolean isTierSetAvailable(int tiers) {
                    return true;
                }

                @Override
                public void onTableDropped(TableToken tableToken) {
                }
            };
            QwpIngressProcessorState caught = newStateWithPendingTable("t", "t~1");
            try {
                caught.setDurableAckTiers(DurabilityTier.REPLICATED);
                Assert.assertTrue(
                        "a REPLICATED connection must be covered once the replicated frontier reaches its work",
                        caught.isDurableWorkFullyCovered(caughtUp));
            } finally {
                caught.onDisconnected();
                caught.close();
            }
        });
    }

    @Test
    public void testHasPendingDurableAckDetectsProgress() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t1", "t2"}, new String[]{"t1~1", "t2~1"}, new long[]{10L, 5L});
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());

                registry.set("t1~1", 10L);
                registry.set("t2~1", 5L);
                Assert.assertEquals(2, state.collectDurableProgress(registry).size());

                state.collectDurableProgress(registry);
                state.onDurableAckSent();
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testPendingAckSeqTxnsPopulatedOnCommit() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();

                io.questdb.std.CharSequenceLongHashMap pending = state.getPendingAckSeqTxns();
                Assert.assertEquals(1, pending.size());
                Assert.assertEquals(10L, pending.get("t"));

                state.onAckSent(0);
                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testPendingAckSeqTxnsEmptyCommitProducesNoEntries() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(null, null, null);
                state.setHighestProcessedSequence(0);
                state.commit();

                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testPingTriggeredDurableAckDelivery() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t1"}, new String[]{"t1~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();
                fake.queueCommit(new String[]{"t2"}, new String[]{"t2~1"}, new long[]{5L});
                state.setHighestProcessedSequence(1);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());

                registry.set("t1~1", 10L);
                registry.set("t2~1", 5L);

                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(2, progress.size());
                state.onDurableAckSent();
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCairoExceptionStatusReturnsInternalErrorForCriticalException() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Replace tudCache with one that throws a critical CairoException
                Field tudCacheField = QwpIngressProcessorState.class.getDeclaredField("tudCache");
                tudCacheField.setAccessible(true);
                Misc.free((QwpTudCache) tudCacheField.get(state));
                DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
                tudCacheField.set(state, new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY) {
                    @Override
                    public WalTableUpdateDetails getTableUpdateDetails(
                            SecurityContext secCtx, Utf8Sequence tableName,
                            ObjList<QwpColumnDef> schema, QwpTableBlockCursor cursor, int maxTables, boolean isStrict) {
                        throw CairoException.critical(0).put("simulated critical error");
                    }
                });

                // Send a minimal valid QWP message (0 columns, 0 rows)
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0,    // rowCount=0
                        0     // columnCount=0
                }));
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.INTERNAL_ERROR, state.getStatus());
                Assert.assertTrue(state.getErrorText().contains("simulated critical error"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCairoExceptionStatusReturnsSchemaMismatchForSchemaMismatchException() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                Field tudCacheField = QwpIngressProcessorState.class.getDeclaredField("tudCache");
                tudCacheField.setAccessible(true);
                Misc.free((QwpTudCache) tudCacheField.get(state));
                DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
                tudCacheField.set(state, new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY) {
                    @Override
                    public WalTableUpdateDetails getTableUpdateDetails(
                            SecurityContext secCtx, Utf8Sequence tableName,
                            ObjList<QwpColumnDef> schema, QwpTableBlockCursor cursor, int maxTables, boolean isStrict) {
                        throw CairoException.schemaMismatch().put("type coercion from VARCHAR to IPV4 is not supported");
                    }
                });

                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0,    // rowCount=0
                        0     // columnCount=0
                }));
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                Assert.assertTrue(state.getErrorText().contains("type coercion from VARCHAR to IPV4 is not supported"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCairoExceptionStatusReturnsNotAcceptingWritesForUnmarkedNonCriticalException() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                Field tudCacheField = QwpIngressProcessorState.class.getDeclaredField("tudCache");
                tudCacheField.setAccessible(true);
                Misc.free((QwpTudCache) tudCacheField.get(state));
                DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
                tudCacheField.set(state, new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY) {
                    @Override
                    public WalTableUpdateDetails getTableUpdateDetails(
                            SecurityContext secCtx, Utf8Sequence tableName,
                            ObjList<QwpColumnDef> schema, QwpTableBlockCursor cursor, int maxTables, boolean isStrict) {
                        throw CairoException.nonCritical().put("table is busy");
                    }
                });

                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0,    // rowCount=0
                        0     // columnCount=0
                }));
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testQwpCannotIngestIntoLiveView() throws Exception {
        // A live view is isWal()==true, isView()==false, isMatView()==false, so it
        // slips past the view/matview-only guard. QwpTudCache must reject it with a
        // typed CairoException (surfaced to the sender as a NACK), not silently
        // return null. The live view already exists, so the schema/cursor arguments
        // stay unused: the type guard fires before any create attempt.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT val, ts, count(*) OVER (PARTITION BY val ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM base");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("lv"),
                            null,
                            null,
                            1
                    );
                    Assert.fail("expected the live view to reject the QWP write");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot modify live view [view=lv]");
                    // The target's kind cannot change under byte-identical replay, so the
                    // refusal must carry the permanent marker rather than read as a
                    // transient write refusal. testQwpCannotIngestIntoLiveViewNacksSchemaMismatch
                    // pins the NACK status this marker selects.
                    Assert.assertTrue("a live view target is a permanent rejection", e.isSchemaMismatch());
                }
            }
        });
    }

    @Test
    public void testQwpCannotIngestIntoLiveViewNacksSchemaMismatch() throws Exception {
        // The sibling test above calls QwpTudCache directly and only inspects the exception
        // text, so it cannot see how the rejection is classified on the wire. This one drives
        // a real QWP payload naming the live view through processMessage() with the REAL
        // tudCache and asserts the resulting NACK status.
        //
        // The status is the whole point: QwpIngressUpgradeProcessor encodes SCHEMA_MISMATCH as
        // STATUS_SCHEMA_MISMATCH and every unmapped status as STATUS_WRITE_ERROR, and the
        // store-and-forward client maps those to TERMINAL and RETRIABLE respectively
        // (CursorWebSocketSendLoop.defaultPolicyFor). An unwritable live-view target answered
        // with NOT_ACCEPTING_WRITES is therefore reconnect-replayed up to max_frame_rejections
        // times (default 4, over at least a 5s dwell) with every queued frame stalled behind it,
        // and only then halts - as a PROTOCOL_VIOLATION from the poison-frame detector, which
        // names the wrong cause. QwpSenderE2ETest#testLiveViewTargetIsRejectedTerminally
        // pins the same contract end to end through the socket.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS " +
                    "SELECT val, ts, count(*) OVER (PARTITION BY val ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rn FROM base");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Table name "lv", rowCount=0, columnCount=0: the target-kind guard fires
                // before any row or column is consumed, so an empty block is enough.
                addNativeData(state, wrapQwpPayload(new byte[]{
                        2, 'l', 'v',
                        0,    // rowCount=0
                        0     // columnCount=0
                }));
                state.processMessage();
                Assert.assertEquals(
                        "a live view target is permanent; NOT_ACCEPTING_WRITES would make the sender replay it",
                        QwpIngressProcessorState.Status.SCHEMA_MISMATCH,
                        state.getStatus()
                );
                Assert.assertTrue(state.getErrorText().contains("cannot modify live view [view=lv]"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testMalformedUtf8DeltaSymbolReturnsParseError() throws Exception {
        // A valid character of each UTF-8 length ahead of the bad byte reaches the reply and the
        // log line intact, and the bad byte comes out as hex.
        assertMalformedUtf8DeltaSymbolReturnsParseError(new byte[]{'a', (byte) 0xC3}, "a\\xC3");
        assertMalformedUtf8DeltaSymbolReturnsParseError(new byte[]{'a', (byte) 0xC3, (byte) 0xA9, (byte) 0xC3}, "a\u00e9\\xC3");
        assertMalformedUtf8DeltaSymbolReturnsParseError(new byte[]{'a', (byte) 0xE2, (byte) 0x82, (byte) 0xAC, (byte) 0xC3}, "a\u20ac\\xC3");
        assertMalformedUtf8DeltaSymbolReturnsParseError(
                new byte[]{'a', (byte) 0xF0, (byte) 0x9F, (byte) 0x9A, (byte) 0x80, (byte) 0xC3},
                "a\ud83d\ude80\\xC3"
        );
    }

    @Test
    public void testMalformedUtf8TableNameReturnsParseError() throws Exception {
        // The table lookup decoded a malformed table name up to its first bad byte and
        // wrote to the table those chars name: "t", 0xC3, "z" went to table t.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer table = new QwpTableBuffer("tzz")) {
                    table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(7);
                    table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                    table.nextRow();
                    final int length = encoder.encode(table);
                    final long address = encoder.getBuffer().getBufferPtr();
                    // A correct client never sends this name, so the frame gets it by a patch.
                    int nameOffset = -1;
                    for (int i = 0; i + 3 <= length && nameOffset < 0; i++) {
                        if (Unsafe.getByte(address + i) == 't'
                                && Unsafe.getByte(address + i + 1) == 'z'
                                && Unsafe.getByte(address + i + 2) == 'z') {
                            nameOffset = i;
                        }
                    }
                    Assert.assertTrue("the frame carries the table name", nameOffset > 0);
                    Unsafe.putByte(address + nameOffset + 1, (byte) 0xC3);
                    state.addData(address, address + length);
                }
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                Assert.assertEquals("table name is not valid UTF-8", state.getErrorText().toString());
                Assert.assertEquals("no table took the frame", 0, state.getCachedTableCount());
            } finally {
                state.onDisconnected();
                state.close();
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM t").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testMalformedUtf8StringColumnReturnsParseError() throws Exception {
        assertMalformedUtf8ColumnReturnsParseError(
                "qwp_bad_string",
                "STRING",
                QwpConstants.TYPE_VARCHAR
        );
    }

    @Test
    public void testMalformedUtf8SymbolColumnReturnsParseError() throws Exception {
        assertMalformedUtf8ColumnReturnsParseError(
                "qwp_bad_symbol",
                "SYMBOL",
                QwpConstants.TYPE_SYMBOL
        );
    }

    @Test
    public void testMalformedUtf8VarcharToSymbolColumnReturnsParseError() throws Exception {
        assertMalformedUtf8ColumnReturnsParseError(
                "qwp_bad_varchar_symbol",
                "SYMBOL",
                QwpConstants.TYPE_VARCHAR
        );
    }

    @Test
    public void testNonWalTableWithMultibyteNameReturnsSchemaMismatch() throws Exception {
        // The table name holds a character of each multibyte UTF-8 length; the reply and the log
        // line carry it intact.
        assertMemoryLeak(() -> {
            final String tableName = "qwp_\u00e9\u20ac\ud83d\ude80";
            execute("CREATE TABLE \"" + tableName + "\" (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final LogCapture capture = new LogCapture();
            capture.start();
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                try (
                        QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                        QwpTableBuffer tableBuffer = new QwpTableBuffer(tableName)
                ) {
                    tableBuffer.getOrCreateColumn("v", QwpConstants.TYPE_INT, false).addInt(1);
                    tableBuffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000_000_000L);
                    tableBuffer.nextRow();
                    int messageSize = encoder.encode(tableBuffer);
                    long messageAddress = encoder.getBuffer().getBufferPtr();
                    state.addData(messageAddress, messageAddress + messageSize);
                    state.processMessage();
                }

                final String error = "cannot insert into non-WAL table: " + tableName;
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                TestUtils.assertEquals(error, state.getErrorText());
                capture.drain();
                capture.assertLogged("] cairo error: " + error);
            } finally {
                state.onDisconnected();
                state.close();
                capture.stop();
            }
        });
    }

    @Test
    public void testClearFreesResourcesWhenRollbackThrows() throws Exception {
        // When tud.rollback() throws during clear(), the cache enters the
        // distressed path: it frees all TUDs without rolling back and clears
        // the map. We trigger this by closing the TUD's WAL writer before
        // calling clear(), so rollback() hits a NullPointerException.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE clear_distress (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("clear_distress"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Close the TUD so its writerAPI becomes null.
                // This makes rollback() throw NullPointerException.
                tud.close();

                // clear() should catch the exception, enter the distressed
                // code path, free the TUD, and clear the map.
                cache.clear();
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testClearSkipsRollbackWhenDistressed() throws Exception {
        // When the cache is already distressed, clear() should skip
        // rollback and go straight to freeing all TUDs and clearing
        // the map.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE distressed_clear (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("distressed_clear"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Mark cache as distressed before calling clear().
                cache.setDistressed();
                cache.clear();
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testCloseAfterDisconnectFreesNativeMemory() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            state.of(1, AllowAllSecurityContext.INSTANCE);
            // Simulate the fixed onConnectionClosed lifecycle:
            // onDisconnected() resets per-connection state (WAL writers, symbol caches),
            // close() frees native memory (bufferAddress, ddlMem, path, symbolCachePool).
            // Before the fix, only onDisconnected() was called, leaking native memory.
            state.onDisconnected();
            state.close();
        });
    }

    @Test
    public void testClearMessageStatePreservesWalState() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // clearMessageState() resets parsing buffers but preserves tudCache
                state.clearMessageState();
                Assert.assertTrue(state.isOk());

                // tudCache survives: commit still works after clearMessageState()
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();
                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(10L, state.getPendingAckSeqTxns().get("t"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testClearMessageStateResetsBufferPosition() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Feed some data to advance bufferPosition
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }));

                // clearMessageState() resets buffer for the next message
                state.clearMessageState();
                Assert.assertTrue(state.isOk());

                // isDeferCommit() returns false when buffer is empty
                Assert.assertFalse(state.isDeferCommit());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferCommitFlagParsedFromHeader() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Message without FLAG_DEFER_COMMIT
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, (byte) 0));
                Assert.assertFalse(state.isDeferCommit());
                state.clear();

                // Message with FLAG_DEFER_COMMIT
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isDeferCommit());
                state.clear();

                // FLAG_DEFER_COMMIT combined with other flags
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, (byte) (QwpConstants.FLAG_DEFER_COMMIT | QwpConstants.FLAG_DELTA_SYMBOL_DICT)));
                Assert.assertTrue(state.isDeferCommit());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferCommitReturnsFalseWhenBufferTooSmall() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // No data at all: bufferPosition < HEADER_SIZE
                Assert.assertFalse(state.isDeferCommit());

                // Partial header (less than 12 bytes)
                long ptr = Unsafe.malloc(6, MemoryTag.NATIVE_HTTP_CONN);
                try {
                    Unsafe.putByte(ptr, (byte) 'Q');
                    Unsafe.putByte(ptr + 1, (byte) 'W');
                    Unsafe.putByte(ptr + 2, (byte) 'P');
                    Unsafe.putByte(ptr + 3, (byte) '1');
                    Unsafe.putByte(ptr + 4, (byte) 1);
                    Unsafe.putByte(ptr + 5, QwpConstants.FLAG_DEFER_COMMIT);
                    state.addData(ptr, ptr + 6);
                } finally {
                    Unsafe.free(ptr, 6, MemoryTag.NATIVE_HTTP_CONN);
                }
                // Only 6 bytes — less than HEADER_SIZE (12), so isDeferCommit returns false
                Assert.assertFalse(state.isDeferCommit());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitAccumulatesAcrossMessages() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Message 1: deferred — no commit, clearMessageState() preserves WAL state
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isDeferCommit());
                Assert.assertTrue(state.isOk());
                state.clearMessageState();

                // Message 2: deferred — still no commit
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isDeferCommit());
                Assert.assertTrue(state.isOk());
                state.clearMessageState();

                // Message 3: final message (no defer flag) — commit all accumulated rows
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, (byte) 0));
                Assert.assertFalse(state.isDeferCommit());

                fake.queueCommit(new String[]{"test"}, new String[]{"test~1"}, new long[]{30L});
                state.setHighestProcessedSequence(2);
                state.commit();
                Assert.assertTrue(state.isOk());
                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(30L, state.getPendingAckSeqTxns().get("test"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitDroppedTableDoesNotAdvanceWatermark() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE protocol_t (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE protocol_u (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setHighestProcessedSequence(2);

                // Drive T through the real QWP decoder and WAL appender as a
                // deferred frame, exactly as the WebSocket ingress path does.
                addEncodedRow(state, "protocol_t", 1, QwpConstants.FLAG_DEFER_COMMIT);
                Assert.assertTrue(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.isOk());
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());
                Assert.assertTrue("T's rows are uncommitted, so the clamp must hold",
                        state.refreshUncommittedDeferredRows());
                state.clearMessageState();

                addEncodedRow(state, "protocol_t", 2, QwpConstants.FLAG_DEFER_COMMIT);
                Assert.assertTrue(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.isOk());
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());
                Assert.assertTrue("T's rows are uncommitted, so the clamp must hold",
                        state.refreshUncommittedDeferredRows());
                state.clearMessageState();

                execute("DROP TABLE protocol_t");

                // A non-deferred U frame closes the group without referencing T.
                addEncodedRow(state, "protocol_u", 3, (byte) 0);
                Assert.assertFalse(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.isOk());
                state.commit();

                Assert.assertFalse("group close must fail after T discards buffered rows", state.isOk());
                Assert.assertTrue("deferred-row clamp must remain armed", state.hasUncommittedDeferredRows());
                // protocol_u's single commit is its first sequencer txn: 1.
                // Pinning the value (not just key presence, which >= 0 would
                // be) catches a stale or off-by-one seqTxn in the ack map.
                Assert.assertEquals("U must still commit while the cache evicts dropped T",
                        1L, state.getPendingAckSeqTxns().get("protocol_u"));

                state.setHighestProcessedSequence(5);
                Assert.assertEquals("watermark must not advance over discarded T rows",
                        2, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitErrorCausesFullClear() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Message 1: deferred — clearMessageState preserves WAL
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());
                state.clearMessageState();

                // Now simulate an error on the next message by queuing a commit failure
                fake.queueCommitThrow(new RuntimeException("simulated commit failure"));
                state.setHighestProcessedSequence(1);
                state.commit();

                // After error, clear() rolls back all accumulated WAL state
                Assert.assertFalse(state.isOk());
                state.clear();
                Assert.assertTrue(state.isOk());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitOnDisconnectedRollsBackWalState() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                installFakeTudCache(state, engine, lineConfig);

                // Message 1: deferred — clearMessageState preserves WAL
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());
                state.clearMessageState();

                // Simulate connection drop mid-deferred-sequence
                // onDisconnected() calls clear() which rolls back all WAL state
                state.onDisconnected();

                // After disconnect + close, no leaks
            } finally {
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitMaxUncommittedRowsTriggersCommit() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Deferred message — processMessage then commitIfMaxUncommittedRowsReached
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());

                // Simulate the limit being reached: queue a commit callback
                fake.queueMaxRowsCommit(new String[]{"test"}, new String[]{"test~1"}, new long[]{42L});
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());

                // The forced commit should have recorded the seqTxn in pendingAckSeqTxns
                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(42L, state.getPendingAckSeqTxns().get("test"));
                Assert.assertEquals(1, fake.getMaxRowsCommitCallCount());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitMaxUncommittedRowsNoOpBelowLimit() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Deferred message
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());

                // Don't queue any commit data — simulates rows below the limit
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());

                // No seqTxns should be recorded
                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(1, fake.getMaxRowsCommitCallCount());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitMaxUncommittedRowsErrorSetsDistressed() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Deferred message
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());

                // Simulate a commit failure during the max-rows check
                fake.queueMaxRowsCommitThrow(new RuntimeException("simulated WAL failure"));
                state.commitIfMaxUncommittedRowsReached();

                // Error should set the state to not-OK
                Assert.assertFalse(state.isOk());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testDeferredCommitMaxUncommittedRowsUpdatesAckSeqTxns() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // Message 1: deferred
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());

                // Max-rows triggers a mid-batch commit with seqTxn=10
                fake.queueMaxRowsCommit(new String[]{"test"}, new String[]{"test~1"}, new long[]{10L});
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());
                Assert.assertEquals(10L, state.getPendingAckSeqTxns().get("test"));

                state.clearMessageState();

                // Message 2: deferred
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, QwpConstants.FLAG_DEFER_COMMIT));
                Assert.assertTrue(state.isOk());

                // Max-rows triggers another mid-batch commit with seqTxn=20
                fake.queueMaxRowsCommit(new String[]{"test"}, new String[]{"test~1"}, new long[]{20L});
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.isOk());

                // The cumulative ACK should carry the latest seqTxn (20, not 10)
                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(20L, state.getPendingAckSeqTxns().get("test"));

                state.clearMessageState();

                // Message 3: final (non-deferred) — commit remaining
                addNativeData(state, wrapQwpPayload(new byte[]{
                        4, 't', 'e', 's', 't',
                        0, 0, 0x00
                }, (byte) 0));
                fake.queueCommit(new String[]{"test"}, new String[]{"test~1"}, new long[]{30L});
                state.commit();
                Assert.assertTrue(state.isOk());

                // Final commit updates to seqTxn=30
                Assert.assertEquals(30L, state.getPendingAckSeqTxns().get("test"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitAllBestEffortEvictsStaleTableAfterRawCairoException() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_raw (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("be_raw"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                int[] rawFailureCount = {0};
                replaceWriterWithRawCairoException(tud, rawFailureCount, 0);
                execute("DROP TABLE be_raw");

                cache.commitAllBestEffort();
                Assert.assertEquals(1, rawFailureCount[0]);
                Assert.assertEquals(0, getCacheSize(cache));
                Assert.assertEquals(0, cache.size());

                cache.commitAllBestEffort();
                Assert.assertEquals("evicted TUD must not be retried", 1, rawFailureCount[0]);
            }
        });
    }

    @Test
    public void testCommitAllBestEffortEvictsStaleTableWithZeroBufferedRows() throws Exception {
        // The zero-row dropped-table case the loop's own comment calls out:
        // with no uncommitted rows, tud.commit(false) never reaches this
        // loop's own CommitFailedException/Throwable catch arms, so neither
        // explicitly marks the writer in error. The entry is still evicted,
        // but NOT because isTableTokenStale() is the sole evictor here as one
        // might expect: TableUpdateDetails.commit() has its own unconditional
        // tail check (pre-existing since 2023, unrelated to this fix) that
        // marks a WAL writer in error whenever its cached token no longer
        // resolves by name -- the exact same precondition isTableTokenStale()
        // needs to return true. So isWriterInError() is already true by the
        // time this loop's predicate runs, and isTableTokenStale() is never
        // actually invoked (short-circuited). This asserts the writer starts
        // healthy to prove it is not pre-marked, then proves the previously
        // untested real-writer/zero-row/externally-dropped-table combination
        // still evicts in one pass, and pins the (perhaps surprising) true
        // reason: isWriterInError(), not isTableTokenStale().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_zero (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("be_zero"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertTrue("no rows buffered", tud.isFirstRow());
                Assert.assertFalse("writer starts healthy", tud.isWriterInError());

                execute("DROP TABLE be_zero");

                cache.commitAllBestEffort();

                Assert.assertEquals("zero-row dropped table must be evicted", 0, cache.size());
                Assert.assertTrue(
                        "commit()'s own tail check marks the writer in error before staleness is ever checked",
                        tud.isWriterInError()
                );
            }
        });
    }

    @Test
    public void testCommitAllBestEffortEvictsTableWhoseCommitKeepsFailing() throws Exception {
        // C2: a live-token writer whose commit persistently fails (here: a pure
        // rename, whose commits are rejected by the sequencer's token check) was
        // retried and error-logged on every fire-and-forget pass forever. The
        // loop must mark it writer-in-error and evict it in the same pass; the
        // next datagram for the name rebuilds a fresh entry. Fire-and-forget has
        // no ack, so dropping the buffered rows is within the UDP contract.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_err (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("be_err"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                // Pure rename: the entry stays cached (not stale), but commits
                // through the old writer fail on the sequencer token check.
                execute("RENAME TABLE be_err TO be_err_dst");

                cache.commitAllBestEffort();
                Assert.assertEquals("failing writer must be evicted, not retried forever", 0, cache.size());
            }
        });
    }

    @Test
    public void testCommitAllBestEffortHandlesDroppedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_drop (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("be_drop"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                replaceWriterWithFake(tud, true);
                Assert.assertEquals(1, getCacheSize(cache));

                // Should catch the table-dropped CommitFailedException,
                // mark the TUD as dropped, remove it, and free it.
                cache.commitAllBestEffort();
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testCommitAllBestEffortNonDropCommitFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("be_fail"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                replaceWriterWithFake(tud, false);

                // Should log the error and continue without throwing.
                cache.commitAllBestEffort();

                // A non-drop commit failure marks the writer in error and the
                // loop evicts it in the same pass: retrying cannot succeed for
                // a distressed writer, and fire-and-forget has no client to
                // report to.
                Assert.assertTrue(tud.isWriterInError());
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testCommitAllBestEffortSkipsAlreadyDroppedTud() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE be_skip_1 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE be_skip_2 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud1 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("be_skip_1"),
                        null,
                        null,
                        2
                );
                Assert.assertNotNull(tud1);

                WalTableUpdateDetails tud2 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("be_skip_2"),
                        null,
                        null,
                        2
                );
                Assert.assertNotNull(tud2);

                // Mark one TUD as already dropped before calling
                // commitAllBestEffort(). The loop should skip its
                // commit, remove it, and continue to the other TUD.
                Assert.assertEquals(2, getCacheSize(cache));
                tud1.setIsDropped();

                cache.commitAllBestEffort();

                // Only the non-dropped TUD remains in the cache.
                Assert.assertEquals(1, getCacheSize(cache));
                Assert.assertFalse(tud2.isDropped());
            }
        });
    }

    @Test
    public void testClearSurvivesDistressedCloseFailure() throws Exception {
        // Companion to testResetSurvivesEvictionCloseFailure, but for clear()'s
        // distressed free loop. When a commit failure marks the cache
        // distressed, the per-message finally routes into clear(), which frees
        // every cached TUD to discard the connection's buffered rows. Before
        // the fix that free had no per-entry try/catch: one writer's close()
        // failing on ENOSPC/EIO aborted the loop, leaving the map populated,
        // isDistressed latched true and cachedTableCount stale -- wedging the
        // cache for the life of the connection. The commit loops deliberately
        // let their own free failures escape into setDistressed()+clear(), so
        // this branch is their safety net and must not itself throw.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE clear_evict_1 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE clear_evict_2 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud1 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("clear_evict_1"), null, null, 2
                );
                Assert.assertNotNull(tud1);
                WalTableUpdateDetails tud2 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("clear_evict_2"), null, null, 2
                );
                Assert.assertNotNull(tud2);
                Assert.assertEquals(2, cache.size());

                // Distressed path only: setDistressed() skips the rollback loop
                // and goes straight to the free loop under test.
                cache.setDistressed();

                // Only one of the two writers fails to close; clear() must still
                // free the other and finish resetting the map, the distressed
                // flag and the count despite the failure.
                replaceWriterWithFailingClose(tud1);

                // No try/catch here on purpose: a propagating exception fails
                // this test outright, which is exactly the pre-fix behavior this
                // test guards against.
                cache.clear();

                Assert.assertEquals(0, cache.size());
            }
        });
    }

    @Test
    public void testCommitAllBestEffortSurvivesEvictionCloseFailure() throws Exception {
        // M2: the eviction free in the UDP loops closes the evicted writer,
        // which rolls back its buffered rows through real file IO that can
        // fail on ENOSPC/EIO. That failure must not escape the best-effort
        // loop: it would kill the receiver thread in own-thread mode and
        // abort close() mid-cleanup, leaking the cache, appender and buffer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE evict_io (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("evict_io"), null, null, 1
                );
                Assert.assertNotNull(tud);

                // Simulate the evicted writer's close() failing (the real
                // rollback-on-close IO hitting ENOSPC/EIO), then drop the
                // entry directly so the loop's own commit attempt is
                // skipped, keeping the eviction path exactly the one under
                // test: the free of an already-dropped entry.
                replaceWriterWithFailingClose(tud);
                tud.setIsDropped();

                cache.commitAllBestEffort();

                // The loop swallowed the close failure and completed the eviction.
                Assert.assertEquals(0, cache.size());
            }
        });
    }

    @Test
    public void testResetSurvivesEvictionCloseFailure() throws Exception {
        // Companion to testCommitAllBestEffortSurvivesEvictionCloseFailure,
        // but for reset() (the loop close()/the constructor's failure path
        // funnel through). Before the fix, reset() freed each remaining TUD
        // with no per-entry try/catch: one entry's close() failure aborted
        // the loop mid-way, skipping the table map clear and, back in
        // close(), the ddlMem/path/symbolCachePool frees that follow it --
        // and propagating out of QwpUdpReceiver.close()'s finally would have
        // also skipped Misc.free(walAppender) and Unsafe.free(buf): the exact
        // leak M2 set out to close.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE reset_evict_1 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE reset_evict_2 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY);

            WalTableUpdateDetails tud1 = cache.getTableUpdateDetails(
                    AllowAllSecurityContext.INSTANCE, new Utf8String("reset_evict_1"), null, null, 2
            );
            Assert.assertNotNull(tud1);
            WalTableUpdateDetails tud2 = cache.getTableUpdateDetails(
                    AllowAllSecurityContext.INSTANCE, new Utf8String("reset_evict_2"), null, null, 2
            );
            Assert.assertNotNull(tud2);
            Assert.assertEquals(2, getCacheSize(cache));

            // Only one of the two writers fails to close; reset() (invoked by
            // close() below) must still free the other and finish clearing
            // the map despite the failure.
            replaceWriterWithFailingClose(tud1);

            // No try/catch here on purpose: a propagating exception fails
            // this test outright, which is exactly the pre-fix behavior this
            // test guards against.
            cache.close();

            Assert.assertEquals(0, cache.size());
        });
    }

    @Test
    public void testCommitAllInvokesConsumerWithDirName() throws Exception {
        // Regression test for the C1 bug: the consumer must receive the on-disk
        // directory name (e.g. "dir_vs_name~<tableId>"), not the client-facing
        // table name. The durable-upload registry is keyed by dir name because
        // that's what the Rust uploader uses as the key.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dir_vs_name (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("dir_vs_name"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Append a real row so isFirstRow() returns false and commitAll
                // actually advances the sequencer txn, invoking the consumer.
                tud.getWriter().newRow(0L).append();
                Assert.assertFalse(tud.isFirstRow());

                ObjList<Utf8String> captured = new ObjList<>();
                long[] capturedSeq = new long[]{Long.MIN_VALUE};
                try {
                    cache.commitAll((_, tableDirName, seqTxn) -> {
                        captured.add(new Utf8String(tableDirName));
                        capturedSeq[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                Assert.assertEquals(1, captured.size());
                String dirName = tud.getTableToken().getDirName();
                String tableName = tud.getTableToken().getTableName();
                Assert.assertEquals("consumer must see dir name", dirName, captured.get(0).toString());
                Assert.assertNotEquals("dir name and table name must differ for WAL tables",
                        tableName, dirName);
                Assert.assertEquals(tud.getLastSeqTxn(), capturedSeq[0]);
                Assert.assertTrue("seqTxn must have advanced", capturedSeq[0] > 0);
            }
        });
    }

    @Test
    public void testCommitAllReportsTxnCommittedInsideAppend() throws Exception {
        // QwpWalAppender.appendToWalColumnar force-commits through
        // commitIfMaxUncommittedRowsCountReached() once a table crosses
        // qwp.max.uncommitted.rows. That commit advances the sequencer txn AND
        // drains the writer, so the group-closing commitAll() finds an empty
        // writer. It must still report the txn: the ack and durable-upload
        // watermarks only ever learn about committed work through this consumer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE append_commit (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // maxUncommittedRows=2 mirrors QwpIngressProcessorState, which passes
            // qwp.max.uncommitted.rows. WAL writers report no metadata service, so
            // this cache-level value - not the table's WITH clause - drives the
            // force commit.
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY, -1, 2)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("append_commit"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Stand in for the appender: write past the cap, then run the same
                // force commit the appender runs after endColumnarWrite().
                for (int i = 0; i < 4; i++) {
                    tud.getWriter().newRow(i).append();
                }
                tud.commitIfMaxUncommittedRowsCountReached();

                long committedSeqTxn = tud.getLastSeqTxn();
                Assert.assertTrue("the force commit must advance the txn", committedSeqTxn > 0);
                Assert.assertTrue("the force commit must drain the writer", tud.isFirstRow());

                long[] reported = new long[]{Long.MIN_VALUE};
                int[] calls = new int[]{0};
                try {
                    cache.commitAll((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                Assert.assertEquals("commitAll must report the txn exactly once", 1, calls[0]);
                Assert.assertEquals(committedSeqTxn, reported[0]);

                // Reporting is exactly-once: a second pass over unchanged state
                // must not re-issue the txn.
                calls[0] = 0;
                try {
                    cache.commitAll((_, _, _) -> calls[0]++);
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals("an already-reported txn must not repeat", 0, calls[0]);
            }
        });
    }

    @Test
    public void testCommitAllPreservesPartialProgressBeforeNonDropFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE partial_drop (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE partial_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE partial_survivor (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails droppedTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("partial_drop"), null, null, 3
                );
                WalTableUpdateDetails failingTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("partial_fail"), null, null, 3
                );
                WalTableUpdateDetails survivorTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("partial_survivor"), null, null, 3
                );
                Assert.assertNotNull(droppedTud);
                Assert.assertNotNull(failingTud);
                Assert.assertNotNull(survivorTud);

                droppedTud.setIsDropped();
                replaceWriterWithFake(failingTud, false);

                try {
                    cache.commitAll();
                    Assert.fail("commitAll() should have re-thrown the non-drop failure");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isTableDropped());
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }

                Assert.assertEquals(2, getCacheSize(cache));
                Assert.assertEquals(2, cache.size());
                Assert.assertNull(getCachedTud(cache, "partial_drop"));
                Assert.assertSame(failingTud, getCachedTud(cache, "partial_fail"));
                Assert.assertSame(survivorTud, getCachedTud(cache, "partial_survivor"));
            }
        });
    }

    @Test
    public void testCommitAllPropagatesWhenDroppedTableDiscardsBufferedRows() throws Exception {
        // C2: the sibling of the getTableUpdateDetails guard. When commitAll
        // evicts a DROPped table that still holds buffered rows, freeing the
        // commitOnClose=false TUD rolls those rows back. On the deferred-ack
        // path commitAll must PROPAGATE (not swallow) so the caller keeps its
        // watermark clamp and the client replays, instead of the cumulative ack
        // covering the discarded rows (a phantom ack -> silent data loss). A
        // co-cached survivor (the group-closing frame's real target) still
        // commits and advances exactly once.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c2_dropped (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE c2_survivor (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails droppedTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("c2_dropped"), null, null, 2
                );
                WalTableUpdateDetails survivorTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("c2_survivor"), null, null, 2
                );
                Assert.assertNotNull(droppedTud);
                Assert.assertNotNull(survivorTud);

                // The survivor buffers a real row that must still commit.
                survivorTud.getWriter().newRow(0L).append();
                Assert.assertFalse(survivorTud.isFirstRow());

                // Simulate c2_dropped being DROPped mid-group while still holding
                // buffered rows: the fake reports a non-zero uncommitted row
                // count and a table-dropped commit failure.
                replaceWriterWithFake(droppedTud, true);

                int[] advanced = {0};
                try {
                    cache.commitAll((_, _, _) -> advanced[0]++);
                    Assert.fail("commitAll must propagate when a dropped table discards buffered rows");
                } catch (CairoException e) {
                    Assert.assertTrue(
                            e.getFlyweightMessage().toString().contains("discarded buffered rows")
                    );
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }

                // The dropped table was evicted; the survivor stayed and
                // advanced exactly once (the dropped table never acknowledges).
                Assert.assertEquals(1, cache.size());
                Assert.assertNull(getCachedTud(cache, "c2_dropped"));
                Assert.assertSame(survivorTud, getCachedTud(cache, "c2_survivor"));
                Assert.assertEquals("only the survivor advances", 1, advanced[0]);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM c2_survivor").noRandomAccess().expectSize().returns("count\n1\n");
        });
    }

    @Test
    public void testCommitAllRemovesDroppedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE commit_drop (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("commit_drop"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Replace the real writer with a fake that simulates a
                // table-dropped commit failure. The fake reports a non-zero
                // uncommitted row count, so the dropped table is discarding
                // buffered rows. commitAll() must still evict it, but it must
                // also PROPAGATE (C1) so a QWP deferred-ack caller cannot
                // acknowledge the rows this eviction rolled back.
                replaceWriterWithFake(tud, true);

                Assert.assertEquals(1, getCacheSize(cache));
                try {
                    cache.commitAll();
                    Assert.fail("commitAll() must propagate when a dropped table discards buffered rows");
                } catch (CairoException e) {
                    Assert.assertTrue(
                            e.getFlyweightMessage().toString().contains("discarded buffered rows")
                    );
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }
                // The dropped TUD is still evicted and freed.
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testCommitAllRethrowsNonDropCommitFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE commit_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("commit_fail"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Replace the real writer with a fake that simulates a
                // non-drop commit failure. This exercises the
                // catch (CommitFailedException) branch where
                // e.isTableDropped() returns false, causing commitAll()
                // to re-throw the original exception.
                replaceWriterWithFake(tud, false);

                try {
                    cache.commitAll();
                    Assert.fail("commitAll() should have re-thrown the commit failure");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isTableDropped());
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }
            }
        });
    }

    @Test
    public void testCommitAllRetriesReportAfterConsumerThrows() throws Exception {
        // reportCommittedTxn() must not advance the TUD's reported-seqTxn watermark
        // until the consumer has actually accepted the txn. If it advances first and
        // the consumer then throws, that seqTxn is unreportable for the rest of the
        // TUD's life -- a committed WAL txn the ack / durable-upload watermarks never
        // learn about.
        //
        // This pins the CACHE-LEVEL contract only. The production wiring never reaches
        // the re-offer: QwpIngressProcessorState.commit() and
        // commitIfMaxUncommittedRowsReached() call tudCache.setDistressed() when the
        // consumer throws, and the frame handler's state.clear() then frees every TUD,
        // so the txn is lost under either ordering -- harmlessly, because the frame is
        // NACKed and the client replays from its acked watermark (see
        // testCommitConsumerThrowRejectsState). The ordering this test pins is defence
        // in depth for a future caller that does not distress the cache.
        //
        // This test drives the real QwpTudCache on purpose: FakeConsumerTudCache
        // overrides commitAll() and commitIfMaxUncommittedRowsReached() wholesale, so a
        // state-level test never reaches reportCommittedTxn().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE consumer_throw_retry (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("consumer_throw_retry"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                tud.getWriter().newRow(0L).append();
                Assert.assertFalse(tud.isFirstRow());

                // First pass: the consumer sees the txn and then fails, the way a
                // CharSequenceLongHashMap rehash would fail on OutOfMemoryError
                // partway through recordCommittedTable()'s puts.
                long[] offered = new long[]{Long.MIN_VALUE};
                IllegalStateException consumerFailure = Assert.assertThrows(
                        "commitAll() must propagate the consumer failure",
                        IllegalStateException.class,
                        () -> cache.commitAll((_, _, seqTxn) -> {
                            offered[0] = seqTxn;
                            throw new IllegalStateException("consumer failed");
                        })
                );
                Assert.assertEquals("consumer failed", consumerFailure.getMessage());
                long committedSeqTxn = tud.getLastSeqTxn();
                Assert.assertTrue("the commit must advance the txn", committedSeqTxn > 0);
                Assert.assertEquals(committedSeqTxn, offered[0]);

                // Second pass: the txn is committed in the WAL but no consumer has
                // accepted it, so it must be offered again.
                long[] reported = new long[]{Long.MIN_VALUE};
                int[] calls = new int[]{0};
                try {
                    cache.commitAll((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals("the txn the failed consumer never accepted must be re-offered", 1, calls[0]);
                Assert.assertEquals(committedSeqTxn, reported[0]);

                // Exactly-once still holds once a consumer has accepted it.
                calls[0] = 0;
                try {
                    cache.commitAll((_, _, _) -> calls[0]++);
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals("an accepted txn must not repeat", 0, calls[0]);
            }
        });
    }

    @Test
    public void testCommitAllSkipsAlreadyDroppedTud() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE skip_1 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE skip_2 (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud1 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("skip_1"),
                        null,
                        null,
                        2
                );
                Assert.assertNotNull(tud1);

                WalTableUpdateDetails tud2 = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("skip_2"),
                        null,
                        null,
                        2
                );
                Assert.assertNotNull(tud2);

                // Mark one TUD as already dropped before calling
                // commitAll(). The loop should skip its commit,
                // remove it, and continue to the other TUD.
                Assert.assertEquals(2, getCacheSize(cache));
                tud1.setIsDropped();

                try {
                    cache.commitAll();
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                // Only the non-dropped TUD remains in the cache.
                Assert.assertEquals(1, getCacheSize(cache));
                Assert.assertFalse(tud2.isDropped());
            }
        });
    }

    @Test
    public void testCommitAllSkipsConsumerWhenSeqTxnNegative() throws Exception {
        // commitAll() has no isFirstRow() guard of its own: it calls tud.commit(false)
        // and then reportCommittedTxn() unconditionally. What keeps the consumer away
        // here is reportCommittedTxn()'s FIRST guard clause, seqTxn < 0. This test
        // creates the table, so its WalWriter is brand new and its lastSeqTxn is still
        // TableSequencer.NO_TXN (Long.MIN_VALUE); with no rows pending, commit(false)
        // is a no-op and leaves it there. Long.MIN_VALUE < 0 short-circuits the guard
        // before the seqTxn <= getLastReportedSeqTxn() clause is even evaluated. That
        // second clause would hold here too, because the TUD constructor seeds
        // lastReportedSeqTxn from this same virgin writer, so this test pins the
        // outcome for a writer with no txn rather than one clause in isolation; the
        // <= clause has its own test, testCommitAllSkipsSeqTxnInheritedFromPooledWriter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE no_seq_txn_skip (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("no_seq_txn_skip"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);
                // Real writer, no rows ingested, so commit(false) below is a no-op and
                // the writer never gets a sequencer txn.
                Assert.assertTrue(tud.isFirstRow());

                boolean[] invoked = new boolean[]{false};
                try {
                    cache.commitAll((_, _, _) -> invoked[0] = true);
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertFalse("consumer must be skipped while the writer's seqTxn is negative", invoked[0]);
            }
        });
    }

    @Test
    public void testCommitAllSkipsSeqTxnInheritedFromPooledWriter() throws Exception {
        // A WalWriter returned to the engine pool keeps its lastSeqTxn: the pool's
        // refresh() only calls goActive(), and neither goActive() nor rollback0()
        // touches the field. So the next connection that borrows the same writer
        // starts life seeing a seqTxn IT never committed. reportCommittedTxn must
        // not hand that inherited txn to the ack / durable-upload watermarks --
        // doing so parks a (table, seqTxn) entry the connection has no work behind,
        // which a PRIMARY->REPLICA demote then waits out in
        // roleChangeCloseWithUploadGrace.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pooled_inherit (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);

            // Connection A: commit one row, then release the writer back to the pool.
            long committedByA;
            try (QwpTudCache cacheA = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tudA = cacheA.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("pooled_inherit"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tudA);
                tudA.getWriter().newRow(0L).append();
                try {
                    cacheA.commitAll();
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                committedByA = tudA.getLastSeqTxn();
                Assert.assertTrue("connection A must have advanced the txn", committedByA > 0);
            }

            // Connection B: re-borrows the warm writer and commits NOTHING.
            try (QwpTudCache cacheB = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tudB = cacheB.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("pooled_inherit"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tudB);
                // Premise of the test: the re-borrowed writer really did carry A's txn over.
                Assert.assertEquals(
                        "premise: the pooled writer must retain the previous owner's seqTxn",
                        committedByA,
                        tudB.getLastSeqTxn()
                );
                Assert.assertTrue(tudB.isFirstRow());

                long[] reported = new long[]{Long.MIN_VALUE};
                int[] calls = new int[]{0};
                try {
                    cacheB.commitAll((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals(
                        "an inherited seqTxn must not be reported (got " + reported[0] + ")",
                        0,
                        calls[0]
                );

                // A genuine commit on this connection must still be reported.
                tudB.getWriter().newRow(1L).append();
                try {
                    cacheB.commitAll((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals("connection B's own commit must be reported", 1, calls[0]);
                Assert.assertEquals(tudB.getLastSeqTxn(), reported[0]);
                Assert.assertTrue("the reported txn must be B's, not A's", reported[0] > committedByA);
            }
        });
    }

    @Test
    public void testCommitAllStopsBeforeLaterDroppedTableOnNonDropFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stop_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE stop_drop (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails failingTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("stop_fail"), null, null, 2
                );
                WalTableUpdateDetails droppedTud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("stop_drop"), null, null, 2
                );
                Assert.assertNotNull(failingTud);
                Assert.assertNotNull(droppedTud);

                replaceWriterWithFake(failingTud, false);
                droppedTud.setIsDropped();

                try {
                    cache.commitAll();
                    Assert.fail("commitAll() should stop at the non-drop failure");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isTableDropped());
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }

                Assert.assertEquals(2, getCacheSize(cache));
                Assert.assertEquals(2, cache.size());
                Assert.assertSame(failingTud, getCachedTud(cache, "stop_fail"));
                Assert.assertSame(droppedTud, getCachedTud(cache, "stop_drop"));
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsPropagatesWhenDroppedTableDiscardsBufferedRows() throws Exception {
        // C1 on the mid-group forced-commit path: a max-uncommitted-rows commit
        // that hits a DROPped table with buffered rows must propagate, not
        // swallow, so the group-closing commit cannot later release the
        // deferred-ack clamp over rows this eviction discarded.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cim_dropped (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // maxUncommittedRows=1: a single buffered row reaches the force-commit
            // threshold (WAL tables have no metadataService, so the cache's
            // default is used).
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY, -1, 1)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("cim_dropped"), null, null, 1
                );
                Assert.assertNotNull(tud);

                // Simulate DROP mid-group with a buffered row over the threshold.
                replaceWriterWithFake(tud, true);

                try {
                    cache.commitIfMaxUncommittedRowsReached((_, _, _) -> {
                    });
                    Assert.fail("commitIfMaxUncommittedRowsReached must propagate discarded buffered rows");
                } catch (CairoException e) {
                    Assert.assertTrue(
                            e.getFlyweightMessage().toString().contains("discarded buffered rows")
                    );
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable type", t);
                }
                Assert.assertEquals(0, cache.size());
            }
        });
    }

    @Test
    public void testCommitEmptyProducesNoPendingSeqTxns() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(null, null, null);
                state.setHighestProcessedSequence(0);
                state.commit();

                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitFailureRejectsState() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommitThrow(CairoException.nonCritical().put("simulated"));
                state.setHighestProcessedSequence(0);
                state.commit();

                Assert.assertFalse(state.isOk());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsReachedPopulatesDurableMaps() throws Exception {
        // Joins the two halves of the durable-ack path that every other test covers
        // separately: the real QwpTudCache.reportCommittedTxn() feeding the real
        // QwpIngressProcessorState.recordCommittedTable(). The state-level tests install
        // FakeConsumerTudCache, which overrides both commit entry points wholesale so
        // reportCommittedTxn never runs, and the cache-level tests pass a counting lambda
        // rather than the production committedTxnConsumer. Neither shape proves that a txn
        // the cache reports reaches pendingDurableSeqTxns AND pendingDurableDirNames --
        // and the dir name is what collectDurableProgress() looks the registry up by, so
        // losing it silently strands the connection's durable work.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE durable_seam (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);

                // A REAL cache in place of the state's own, not FakeConsumerTudCache.
                // maxUncommittedRows=2 mirrors qwp.max.uncommitted.rows so the
                // appender-style force commit below actually fires. The state takes
                // ownership on the successful field set and frees it in close().
                Field tudCacheField = QwpIngressProcessorState.class.getDeclaredField("tudCache");
                tudCacheField.setAccessible(true);
                Misc.free((QwpTudCache) tudCacheField.get(state));
                QwpTudCache cache = new QwpTudCache(
                        engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY, -1, 2
                );
                try {
                    tudCacheField.set(state, cache);
                } catch (Throwable th) {
                    Misc.free(cache);
                    throw new AssertionError("could not install the real cache", th);
                }

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("durable_seam"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);
                final String dirName = tud.getTableToken().getDirName();

                // Stand in for QwpWalAppender: write past the cap, then run the same
                // force commit it runs after endColumnarWrite(). It drains the writer,
                // so nothing downstream can infer the commit from pending rows.
                for (int i = 0; i < 4; i++) {
                    tud.getWriter().newRow(i).append();
                }
                tud.commitIfMaxUncommittedRowsCountReached();
                final long committedSeqTxn = tud.getLastSeqTxn();
                Assert.assertTrue("the force commit must advance the txn", committedSeqTxn > 0);
                Assert.assertTrue("the force commit must drain the writer", tud.isFirstRow());

                // Production wiring, end to end: the state hands the cache its own
                // committedTxnConsumer, which is this::recordCommittedTable.
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue("the mid-group commit must not reject the state", state.isOk());

                Assert.assertEquals(
                        "the reported txn must reach the cumulative-ack watermark",
                        committedSeqTxn,
                        state.getPendingAckSeqTxns().get("durable_seam")
                );

                Field seqTxnsField = QwpIngressProcessorState.class.getDeclaredField("pendingDurableSeqTxns");
                seqTxnsField.setAccessible(true);
                CharSequenceLongHashMap pendingDurableSeqTxns = (CharSequenceLongHashMap) seqTxnsField.get(state);
                Field incarnationsField = QwpIngressProcessorState.class.getDeclaredField("tableIncarnations");
                incarnationsField.setAccessible(true);
                CharSequenceObjHashMap<?> tableIncarnations = (CharSequenceObjHashMap<?>) incarnationsField.get(state);

                Assert.assertEquals("exactly one table has outstanding durable work", 1, pendingDurableSeqTxns.size());
                Assert.assertEquals(
                        "the reported txn must reach the durable-upload watermark",
                        committedSeqTxn,
                        pendingDurableSeqTxns.get("durable_seam")
                );
                Assert.assertEquals("exactly one table has a dir name", 1, tableIncarnations.size());
                Object incarnation = tableIncarnations.get("durable_seam");
                Assert.assertNotNull(incarnation);
                Field dirNameField = incarnation.getClass().getDeclaredField("dirName");
                dirNameField.setAccessible(true);
                Assert.assertEquals(
                        "the durable entry must carry the table's dir name, the key the registry is "
                                + "queried by; without it collectDurableProgress can never cover this table",
                        dirName,
                        dirNameField.get(incarnation)
                );
                Assert.assertTrue("the connection must count as having pending durable work", state.hasPendingDurableWork());

                // The pair is usable as a durable watermark: a registry that has
                // uploaded exactly this seqTxn under this dir name closes the table out.
                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set(dirName, committedSeqTxn);
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(committedSeqTxn, progress.get("durable_seam"));
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsReachedReportsStructuralTxnOnDeferredFrame() throws Exception {
        // CHARACTERIZATION, not regression: this pins deliberately accepted behaviour
        // rather than guarding against a bug. A FLAG_DEFER_COMMIT frame that introduces a
        // column runs an implicit ALTER, and structural txns share the sequencer txn space
        // with data txns, so the mid-group commitIfMaxUncommittedRowsReached() pass finds
        // an advanced seqTxn with no rows behind it and reports it. Accepted because the
        // ALTER is permanent work this connection produced, because the value never
        // reaches the client as a durable watermark (collectDurableProgress forwards only
        // the registry's uploadedSeqTxn), and because the group-closing commit supersedes
        // it with the data txn -- which is the second half of what this test asserts.
        // This test drives the real cache on purpose: FakeConsumerTudCache overrides
        // both commit entry points wholesale, so a state-level test would never reach
        // reportCommittedTxn.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE deferred_structural (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // maxUncommittedRows far above the row count, so the mid-group pass has
            // nothing to flush -- the below-the-cap deferred shape.
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY, -1, 10_000)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("deferred_structural"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Stand in for the appender: phase 1 adds the column the frame
                // introduced, phase 2 appends rows that stay below the cap.
                final long preAlterSeqTxn = tud.getLastSeqTxn();
                tud.getWriter().addColumn("extra", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                final long structuralSeqTxn = tud.getLastSeqTxn();
                // A writer with no txn yet reports NO_TXN (Long.MIN_VALUE), so the ALTER has to
                // move getLastSeqTxn() strictly forward AND off the sentinel onto a real txn.
                Assert.assertTrue(
                        "the implicit ALTER must advance the sequencer txn, was: "
                                + preAlterSeqTxn + " -> " + structuralSeqTxn,
                        structuralSeqTxn > preAlterSeqTxn && structuralSeqTxn >= 0
                );
                tud.getWriter().newRow(0).append();
                Assert.assertFalse("the deferred frame's rows must stay uncommitted", tud.isFirstRow());

                long[] reported = new long[]{Long.MIN_VALUE};
                int[] calls = new int[]{0};
                try {
                    cache.commitIfMaxUncommittedRowsReached((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                Assert.assertEquals("the metadata-only txn is reported exactly once", 1, calls[0]);
                Assert.assertEquals(structuralSeqTxn, reported[0]);
                Assert.assertFalse("reporting must not commit the deferred rows", tud.isFirstRow());

                // The group-closing commit supersedes the metadata-only entry with the
                // data txn, which is strictly ahead of it.
                calls[0] = 0;
                try {
                    cache.commitAll((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                Assert.assertEquals("the group-closing commit reports exactly once", 1, calls[0]);
                Assert.assertTrue(
                        "the data txn must supersede the metadata-only txn",
                        reported[0] > structuralSeqTxn
                );
                Assert.assertEquals(reported[0], tud.getLastReportedSeqTxn());
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsReachedReportsTxnCommittedInsideAppend() throws Exception {
        // Mid-group twin of testCommitAllReportsTxnCommittedInsideAppend, driving the
        // real cache: every other caller of commitIfMaxUncommittedRowsReached() reaches
        // it through a test double that overrides it wholesale.
        // QwpWalAppender.appendToWalColumnar force-commits through
        // commitIfMaxUncommittedRowsCountReached() once a table crosses
        // qwp.max.uncommitted.rows. That commit advances the sequencer txn AND drains
        // the writer, so the deferred group's mid-batch
        // commitIfMaxUncommittedRowsReached() finds an empty writer. It must still
        // report the txn: the ack and durable-upload watermarks only ever learn about
        // committed work through this consumer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE max_rows_append_commit (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // maxUncommittedRows=2 mirrors QwpIngressProcessorState, which passes
            // qwp.max.uncommitted.rows. WAL writers report no metadata service, so
            // this cache-level value - not the table's WITH clause - drives the
            // force commit.
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY, -1, 2)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("max_rows_append_commit"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Stand in for the appender: write past the cap, then run the same
                // force commit the appender runs after endColumnarWrite().
                for (int i = 0; i < 4; i++) {
                    tud.getWriter().newRow(i).append();
                }
                tud.commitIfMaxUncommittedRowsCountReached();

                long committedSeqTxn = tud.getLastSeqTxn();
                Assert.assertTrue("the force commit must advance the txn", committedSeqTxn > 0);
                Assert.assertTrue("the force commit must drain the writer", tud.isFirstRow());

                long[] reported = new long[]{Long.MIN_VALUE};
                int[] calls = new int[]{0};
                try {
                    cache.commitIfMaxUncommittedRowsReached((_, _, seqTxn) -> {
                        calls[0]++;
                        reported[0] = seqTxn;
                    });
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }

                Assert.assertEquals(
                        "commitIfMaxUncommittedRowsReached must report the txn exactly once",
                        1,
                        calls[0]
                );
                Assert.assertEquals(committedSeqTxn, reported[0]);

                // Reporting is exactly-once: a second mid-batch pass over unchanged
                // state must not re-issue the txn.
                calls[0] = 0;
                try {
                    cache.commitIfMaxUncommittedRowsReached((_, _, _) -> calls[0]++);
                } catch (Exception e) {
                    throw e;
                } catch (Throwable t) {
                    throw new AssertionError("unexpected throwable", t);
                }
                Assert.assertEquals("an already-reported txn must not repeat", 0, calls[0]);
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsReachedStructuralTxnHoldsDurableWorkPending() throws Exception {
        // The junction testCommitIfMaxUncommittedRowsReachedReportsStructuralTxnOnDeferredFrame
        // stops short of: that test drives a bare consumer lambda, so it pins the cache's
        // reporting but never where the reported txn lands. The metadata-only txn a
        // below-the-cap FLAG_DEFER_COMMIT frame reports reaches
        // QwpIngressProcessorState.recordCommittedTable, which fills pendingDurableSeqTxns
        // and makes hasPendingDurableWork() true; the base shape reported nothing on this
        // frame shape, so those maps stayed empty. QwpIngressUpgradeProcessor reads that
        // predicate in opposite directions: roleChangeCloseWithUploadGrace consults the
        // registry only while work is pending, and defers the close until the registry
        // covers it, while beginCloseEchoWaitIfEligible demands !hasPendingDurableWork()
        // among its three conjuncts, so pending work disqualifies the close-echo wait and
        // finishServerFatalClose drains instead. This test pins the inputs those paths
        // read -- the predicate and the snapshot coverage flags -- not the close outcome,
        // which QwpIngressDeferredCloseDurableAckTest drives at the processor level.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE deferred_structural_pending (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);

                // A REAL cache in place of the state's own, so the production
                // committedTxnConsumer runs behind the real reportCommittedTxn.
                // maxUncommittedRows far above the row count keeps the mid-group pass
                // with nothing to flush -- the below-the-cap deferred shape. The state
                // takes ownership on the successful field set and frees it in close().
                Field tudCacheField = QwpIngressProcessorState.class.getDeclaredField("tudCache");
                tudCacheField.setAccessible(true);
                Misc.free((QwpTudCache) tudCacheField.get(state));
                QwpTudCache cache = new QwpTudCache(
                        engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY, -1, 10_000
                );
                try {
                    tudCacheField.set(state, cache);
                } catch (Throwable th) {
                    Misc.free(cache);
                    throw new AssertionError("could not install the real cache", th);
                }

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("deferred_structural_pending"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);
                final String dirName = tud.getTableToken().getDirName();

                Assert.assertFalse(
                        "a fresh connection owes no durable work",
                        state.hasPendingDurableWork()
                );

                // Stand in for the appender on a deferred frame: phase 1 runs the
                // implicit ALTER for the column the frame introduced, phase 2 appends
                // rows that stay below the cap.
                final long preAlterSeqTxn = tud.getLastSeqTxn();
                tud.getWriter().addColumn("extra", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                final long structuralSeqTxn = tud.getLastSeqTxn();
                // A writer with no txn yet reports NO_TXN (Long.MIN_VALUE), so the ALTER has to
                // move getLastSeqTxn() strictly forward AND off the sentinel onto a real txn.
                Assert.assertTrue(
                        "the implicit ALTER must advance the sequencer txn, was: "
                                + preAlterSeqTxn + " -> " + structuralSeqTxn,
                        structuralSeqTxn > preAlterSeqTxn && structuralSeqTxn >= 0
                );
                tud.getWriter().newRow(0).append();
                Assert.assertFalse("the deferred frame's rows must stay uncommitted", tud.isFirstRow());

                // Production wiring: the state hands the cache this::recordCommittedTable.
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue("the mid-group pass must not reject the state", state.isOk());
                Assert.assertFalse("reporting must not commit the deferred rows", tud.isFirstRow());

                Field seqTxnsField = QwpIngressProcessorState.class.getDeclaredField("pendingDurableSeqTxns");
                seqTxnsField.setAccessible(true);
                CharSequenceLongHashMap pendingDurableSeqTxns = (CharSequenceLongHashMap) seqTxnsField.get(state);
                Assert.assertEquals(
                        "the metadata-only txn must reach the durable-upload watermark",
                        structuralSeqTxn,
                        pendingDurableSeqTxns.get("deferred_structural_pending")
                );
                Assert.assertTrue(
                        "a metadata-only txn from a deferred frame must hold the connection's "
                                + "durable work pending, which is what defers a demote close",
                        state.hasPendingDurableWork()
                );

                // What roleChangeCloseWithUploadGrace reads on a demote here: with no upload
                // coverage yet the snapshot falls short of full coverage, which is what sends
                // that path into the deferral. The snapshot itself stays empty because
                // collectDurableProgress forwards only the registry's own uploadedSeqTxn,
                // never the pending value.
                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                Assert.assertEquals(0, state.collectDurableProgress(registry).size());
                Assert.assertFalse(
                        "an unuploaded metadata-only txn must leave the snapshot short of full coverage",
                        state.isDurableProgressSnapshotFullyUploaded()
                );

                // ...and the bound on that deferral: coverage of the ALTER's own seqTxn
                // restores full coverage, without the deferred group ever committing its rows.
                registry.set(dirName, structuralSeqTxn);
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(structuralSeqTxn, progress.get("deferred_structural_pending"));
                Assert.assertTrue(state.isDurableProgressSnapshotFullyUploaded());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitAlwaysInvokesConsumer() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(5);
                state.commit();

                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(10L, state.getPendingAckSeqTxns().get("t"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitConsumerNegativeSeqTxnIsIgnored() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                // The consumer receives a negative seqTxn (e.g., non-WAL writer).
                // recordCommittedTable must ignore it — no entry in pendingAckSeqTxns.
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{-1L});
                state.setHighestProcessedSequence(0);
                state.commit();

                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testUnresolvedSequenceClampsAckWatermark() throws Exception {
        // Defense-in-depth for the cumulative-ack leapfrog: a sequence that was
        // consumed but neither committed nor error-responded (role-change close
        // paths) must never be covered by the cumulative-ack watermark, even if
        // the processor-level deferral gate regresses.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.setHighestProcessedSequence(0);
                state.markSequenceUnresolved(1);

                // watermark must not reach the unresolved sequence...
                state.setHighestProcessedSequence(1);
                Assert.assertEquals(0, state.getHighestProcessedSequence());
                // ...nor leapfrog past it
                state.setHighestProcessedSequence(2);
                Assert.assertEquals(0, state.getHighestProcessedSequence());

                // marking keeps the minimum: a later, higher unresolved sequence
                // must not loosen the clamp
                state.markSequenceUnresolved(5);
                state.setHighestProcessedSequence(6);
                Assert.assertEquals(0, state.getHighestProcessedSequence());

                // advancing strictly below the unresolved sequence stays legal
                // (clamp boundary is firstUnresolved - 1; here that is 0)
                state.setHighestProcessedSequence(0);
                Assert.assertEquals(0, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testUnresolvedSequenceResetOnDisconnect() throws Exception {
        // The unresolved marker is per-connection: after the reconnect-eligible
        // close the client replays from its acked watermark, so a recycled state
        // must accept fresh sequences without clamping.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.markSequenceUnresolved(0);
                state.setHighestProcessedSequence(3);
                Assert.assertEquals(-1, state.getHighestProcessedSequence());

                state.onDisconnected();

                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setHighestProcessedSequence(3);
                Assert.assertEquals(3, state.getHighestProcessedSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitConsumerThrowRejectsState() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Install a fake that invokes the consumer successfully, then throws.
                // This simulates a commitAll where some tables commit before one fails.
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                fake.queueCommitThrow(CairoException.nonCritical().put("consumer kaboom"));
                state.setHighestProcessedSequence(0);
                state.commit();

                Assert.assertFalse("state must be rejected after consumer throw", state.isOk());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCommitWalTablesEvictsStaleTableAfterRawCairoException() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE interval_raw (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("interval_raw"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                int[] rawFailureCount = {0};
                // commitIfIntervalElapsed() reads the row count while completing its
                // debug record, then commit() reads it again. Let the log read succeed
                // and throw raw CairoException from commit() itself.
                replaceWriterWithRawCairoException(tud, rawFailureCount, 1);
                execute("DROP TABLE interval_raw");

                cache.commitWalTables(Long.MAX_VALUE);
                Assert.assertEquals(1, rawFailureCount[0]);
                Assert.assertEquals(0, getCacheSize(cache));
                Assert.assertEquals(0, cache.size());

                cache.commitWalTables(Long.MAX_VALUE);
                Assert.assertEquals("evicted TUD must not be retried", 1, rawFailureCount[0]);
            }
        });
    }

    @Test
    public void testCommitWalTablesEvictsStaleTableWithZeroBufferedRows() throws Exception {
        // Same zero-row/dropped-table scenario as the commitAllBestEffort
        // sibling test (see its comment for the full explanation), exercised
        // through commitWalTables()'s own commit-if-elapsed call path: with
        // no uncommitted rows, tud.commitIfIntervalElapsed() never reaches
        // this loop's own catch arms, so the entry is evicted via
        // TableUpdateDetails.commit()'s own pre-existing tail check (marks a
        // WAL writer in error whenever its cached token no longer resolves by
        // name), NOT via isTableTokenStale() -- that check needs the exact
        // same precondition and is short-circuited away by the time this
        // loop's predicate runs. Starts from a healthy writer to prove it is
        // not pre-marked, then proves the previously untested
        // real-writer/zero-row/externally-dropped-table combination still
        // evicts in one pass, and pins the true reason.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE interval_zero (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("interval_zero"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertTrue("no rows buffered", tud.isFirstRow());
                Assert.assertFalse("writer starts healthy", tud.isWriterInError());

                execute("DROP TABLE interval_zero");

                cache.commitWalTables(Long.MAX_VALUE);

                Assert.assertEquals("zero-row dropped table must be evicted", 0, cache.size());
                Assert.assertTrue(
                        "commit()'s own tail check marks the writer in error before staleness is ever checked",
                        tud.isWriterInError()
                );
            }
        });
    }

    @Test
    public void testCommitWalTablesNonDropCommitFailure() throws Exception {
        // Mirrors testCommitAllBestEffortNonDropCommitFailure but drives
        // commitWalTables()'s own CommitFailedException(isTableDropped=false)
        // catch arm directly -- the sibling test only exercises
        // commitAllBestEffort(), and the raw-CairoException test above only
        // exercises commitWalTables()'s generic catch(Throwable) arm, leaving
        // this branch unverified.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE interval_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("interval_fail"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                replaceWriterWithFake(tud, false);

                cache.commitWalTables(Long.MAX_VALUE);

                // A non-drop commit failure marks the writer in error and the
                // loop evicts it in the same pass.
                Assert.assertTrue(tud.isWriterInError());
                Assert.assertEquals(0, getCacheSize(cache));
            }
        });
    }

    @Test
    public void testStaleTokenAloneEvictsInCommitWalTables() throws Exception {
        // M7b: in every other eviction test the commit runs first and its
        // dropped/error detection short-circuits the staleness check. Here the
        // commit interval has NOT elapsed, so commitIfIntervalElapsed() returns
        // before committing anything -- isTableTokenStale must carry the
        // eviction by itself.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stale_only (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY,
                    Long.MAX_VALUE / 4, 500_000)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("stale_only"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertEquals(1, cache.size());

                execute("DROP TABLE stale_only");

                // Wall clock 0: far below the entry's nextCommitTime, so the
                // interval commit is skipped -- no CommitFailedException, no
                // writerInError. Only the staleness check can evict.
                cache.commitWalTables(0);
                Assert.assertEquals(
                        "isTableTokenStale must evict without a commit having run",
                        0, cache.size()
                );
            }
        });
    }

    @Test
    public void testReadOnlyRefusalEvictsCachedTableFromUdpLoop() throws Exception {
        // M3 (decided): a role-derived read-only refusal EVICTS the cached entry,
        // discarding its buffered rows. This is deliberate, not an oversight:
        // ENT quiesces the UDP loop on demote (acceptOpen=false), so this path
        // only fires in the narrow flip window -- once, bounded by one commit
        // window; the WS path answers the same refusal by severing the
        // connection (roleChangeClosePending), and ENT's getWalWriter refuses
        // acquisition on a read-only node, so retaining a held writer would keep
        // a hole in that fence open. See the comment in commitWalTables.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ro_evict (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            AtomicBoolean readOnly = new AtomicBoolean(false);
            try (CairoEngine roEngine = new CairoEngine(new DefaultTestCairoConfiguration(root)) {
                @Override
                public boolean isReadOnlyMode() {
                    return readOnly.get();
                }
            }) {
                LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
                try (QwpTudCache cache = new QwpTudCache(
                        roEngine, true, true, defaultColumnTypes, PartitionBy.DAY, 1, 500_000)
                ) {
                    WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("ro_evict"), null, null, 1
                    );
                    Assert.assertNotNull(tud);
                    tud.getWriter().newRow(1_000_000L).append();
                    Assert.assertEquals(1, cache.size());

                    // Demote: the next interval commit refuses with readOnlyAccess()
                    // and the loop evicts the entry, rolling its buffered row back.
                    readOnly.set(true);
                    cache.commitWalTables(Long.MAX_VALUE - 1);
                    Assert.assertEquals(
                            "read-only refusal must evict the cached entry", 0, cache.size()
                    );
                }
            }
            // The buffered row was rolled back by the eviction, not committed.
            drainWalQueue();
            assertQuery("SELECT count() FROM ro_evict")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testDoubleCloseIsSafe() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            state.of(1, AllowAllSecurityContext.INSTANCE);
            state.onDisconnected();
            // close() may be called twice: once explicitly and once via
            // LocalValueMap.set(key, null) which calls Misc.freeIfCloseable().
            state.close();
            state.close();
        });
    }

    @Test
    public void testGetTableUpdateDetailsAutoCreatesTableWithTimestampNanos() throws Exception {
        // Exercises the TYPE_TIMESTAMP_NANOS branch in the
        // QwpTableStructureAdapter constructor's designated-timestamp
        // detection loop.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                ObjList<QwpColumnDef> schema = new ObjList<>();
                schema.add(new QwpColumnDef("val", QwpConstants.TYPE_INT));
                schema.add(new QwpColumnDef("", QwpConstants.TYPE_TIMESTAMP_NANOS));

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("ts_nanos_test"),
                        schema,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Verify the created table's designated timestamp column
                // is TIMESTAMP_NANO (not plain TIMESTAMP).
                try (TableReader reader = engine.getReader("ts_nanos_test")) {
                    int tsIndex = reader.getMetadata().getTimestampIndex();
                    Assert.assertTrue(tsIndex >= 0);
                    Assert.assertEquals(
                            ColumnType.TIMESTAMP_NANO,
                            reader.getMetadata().getColumnType(tsIndex)
                    );
                }
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsEvictsEntryWhenGoActiveFails() throws Exception {
        // C2: goActive() marks the writer distressed on ANY failure and the flag
        // never clears. The table is alive, so no staleness check would ever
        // evict the entry -- without eviction here the table is wedged on this
        // receiver until restart. The lookup must evict + free the entry on
        // goActive() failure and rethrow; the next lookup heals with a fresh
        // writer from the pool.
        final AtomicBoolean failNextChangeLogOpen = new AtomicBoolean();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_txnlog.meta.d")
                        && failNextChangeLogOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE go_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("go_fail"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertEquals(1, cache.size());

                // Advance the table's seqTxn so the next lookup re-checks the
                // change log, and arm the one-shot open failure.
                execute("ALTER TABLE go_fail ALTER COLUMN val TYPE LONG");
                drainWalQueue();
                failNextChangeLogOpen.set(true);

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("go_fail"), null, null, 1
                    );
                    Assert.fail("a failed goActive() must propagate");
                } catch (CairoException ignore) {
                }
                Assert.assertEquals("failed entry must be evicted", 0, cache.size());

                // The next lookup heals with a fresh writer and ingestion works.
                WalTableUpdateDetails healed = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("go_fail"), null, null, 1
                );
                Assert.assertNotNull(healed);
                Assert.assertNotSame(tud, healed);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsEvictsEntryWhenWriterDistressedWithRows() throws Exception {
        assertLookupEvictsDistressedWriter(1);
    }

    @Test
    public void testGetTableUpdateDetailsEvictsEntryWhenWriterDistressedWithoutRows() throws Exception {
        assertLookupEvictsDistressedWriter(0);
    }

    @Test
    public void testGetTableUpdateDetailsFreesWriterOnFailure() throws Exception {
        // Exercises the catch(Throwable) block in QwpTudCache.getTableUpdateDetails()
        // that frees the WAL writer when the try block fails after the writer
        // has been acquired. We inject a map subclass that throws from putAt(),
        // which fires after the WalTableUpdateDetails is successfully constructed
        // but before it is returned.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tud_fail (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                // Replace the internal map with one whose putAt() always throws.
                // keyIndex() still works (read-only), so the production code
                // reaches the try block, creates the TUD and WAL writer, then
                // crashes on putAt(). The catch block must free the TUD (and
                // its writer) to avoid a native memory leak.
                Field mapField = QwpTudCache.class.getDeclaredField("tableUpdateDetails");
                mapField.setAccessible(true);
                mapField.set(cache, new LowerCaseUtf8SequenceObjHashMap<WalTableUpdateDetails>() {
                    @Override
                    public boolean putAt(int index, Utf8String key, WalTableUpdateDetails value) {
                        throw new RuntimeException("simulated map failure");
                    }
                });

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("tud_fail"),
                            null,
                            null,
                            10
                    );
                    Assert.fail("should have thrown RuntimeException");
                } catch (RuntimeException e) {
                    Assert.assertEquals("simulated map failure", e.getMessage());
                }
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsPropagatesWhenEvictingStaleTudWithBufferedRows() throws Exception {
        // C1 regression: a stale (DROPped) cached TUD that still holds
        // uncommitted rows must not be evicted silently. Freeing a TUD built
        // with commitOnClose=false rolls its buffered rows back; in the QWP
        // deferred-ack path a later group-closing commit would then clear the
        // uncommitted-deferred-rows clamp and let the cumulative durable-ack
        // cover rows that this eviction discarded -- a phantom ack and silent
        // data loss. The dropped table is gone, so the rows cannot be re-homed;
        // evicting such a TUD must propagate so the caller cannot acknowledge
        // discarded rows (the UDP receiver, which never acks, simply drops the
        // datagram and heals on the next one).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c1_evict (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("c1_evict"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                // Buffer an uncommitted row so the stale writer holds pending data.
                tud.getWriter().newRow(0L).append();
                Assert.assertFalse(tud.isFirstRow());

                // Drop the table so the cached TUD becomes stale (its token
                // resolves by neither name nor directory).
                execute("DROP TABLE c1_evict");

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("c1_evict"),
                            null,
                            null,
                            1
                    );
                    Assert.fail("evicting a stale TUD with buffered rows must propagate");
                } catch (CairoException e) {
                    Assert.assertTrue(
                            e.getFlyweightMessage().toString().contains("discarded buffered rows")
                    );
                }

                // The stale TUD was evicted; the cache no longer retains it.
                Assert.assertEquals(0, cache.size());
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsRenamedTableIsNotEvicted() throws Exception {
        // M1: the second term of isTableTokenStale (getTableTokenByDirName ==
        // null) must exclude a live RENAMEd table from eviction. A rename keeps
        // the on-disk directory, so the dir still resolves the token even though
        // the OLD name no longer does. A re-lookup by the old name must return
        // the SAME cached TUD (not evicted) and must NOT roll its buffered rows
        // back -- dropping or inverting the term would treat the rename as a
        // drop, evict the live writer, and (because it holds buffered rows)
        // throw the C1 discard exception. (Committing through the stale writer
        // after a rename is a separate, pre-existing concern: WalWriter.commit
        // then raises TableReferenceOutOfDateException; the guard's job is only
        // to avoid the false eviction, which is what this test pins.) When the
        // old name IS re-used by a new table, the entry becomes stale and eviction
        // salvage-commits its buffered rows into the renamed table -- see
        // testGetTableUpdateDetailsSalvagesRenamedTablesBufferedRowsOnRecreate.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rename_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("rename_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertFalse(tud.isRenamedAtLookup());

                // Buffer an uncommitted row, then rename the table out from
                // under the cache (which is still keyed by the old name).
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());
                execute("RENAME TABLE rename_src TO rename_dst");

                // Re-lookup by the OLD name: the token resolves by directory, so
                // the TUD is NOT stale and must be returned unchanged, with its
                // buffered row intact (not rolled back by a false eviction).
                WalTableUpdateDetails again = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("rename_src"), null, null, 1
                );
                Assert.assertSame("a renamed (not dropped) table must not be evicted", tud, again);
                Assert.assertEquals(1, cache.size());
                Assert.assertFalse("buffered rows must survive a rename", again.isFirstRow());
                // A commit batch refuses the entry as it joins, as the commit would.
                Assert.assertTrue("the lookup must flag the rename", again.isRenamedAtLookup());
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsSalvagesRenamedTablesBufferedRowsOnRecreate() throws Exception {
        // C1: when the old name is re-used by a NEW table (rename + recreate),
        // the cached entry is stale -- but its writer's table is alive under the
        // new name, so its buffered rows are salvageable: the eviction commits
        // them through the old writer (into the renamed table) instead of
        // discarding them, then rebuilds the entry against the new table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sal_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                execute("RENAME TABLE sal_src TO sal_dst");
                execute("CREATE TABLE sal_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                WalTableUpdateDetails rebuilt = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_src"), null, null, 1
                );
                Assert.assertNotNull(rebuilt);
                Assert.assertNotSame("stale entry must be rebuilt against the new table", tud, rebuilt);
                Assert.assertEquals(1, cache.size());

                // The buffered row was salvage-committed into the renamed table.
                drainWalQueue();
                assertQuery("SELECT count() FROM sal_dst")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
                assertQuery("SELECT count() FROM sal_src")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n0\n");
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsDiscardsWhenSalvageCommitFails() throws Exception {
        // When the salvage commit of a renamed table's buffered rows FAILS,
        // the eviction must (a) refuse the lookup with the discard message
        // instead of acknowledging silently, (b) still evict the entry, and
        // (c) NOT notify the committed-txn consumer: a notification here would
        // plant a per-table durable-ack watermark for rows that were rolled
        // back -- the phantom-ack shape this PR exists to prevent.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sal_fail_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            int[] consumerNotifications = new int[1];
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((tableName, tableDirName, seqTxn) -> consumerNotifications[0]++);
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_fail_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                execute("RENAME TABLE sal_fail_src TO sal_fail_dst");
                execute("CREATE TABLE sal_fail_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                // The stale re-lookup below reaches evictStaleTud's salvage
                // branch (dir alive under sal_fail_dst, instanceof WalWriter
                // passes) and the injected commit failure makes
                // salvageBufferedRows return false.
                replaceWriterWithFailingCommitWalWriter(tud);

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("sal_fail_src"), null, null, 1
                    );
                    Assert.fail("a failed salvage must refuse the lookup, not acknowledge");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(),
                            "renamed table discarded buffered rows, cannot acknowledge");
                }
                Assert.assertEquals("failed salvage must still evict the entry", 0, cache.size());
                Assert.assertEquals("failed salvage must not plant a durable-ack watermark",
                        0, consumerNotifications[0]);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsSalvageConsumerFailurePreservesCommittedRows() throws Exception {
        // A committed-txn consumer can fail after salvage has already committed
        // the buffered rows. The cache must preserve and propagate that failure
        // after eviction instead of claiming that it discarded the rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sal_report_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                IllegalStateException reportFailure = new IllegalStateException("simulated report failure");
                cache.setCommittedTxnConsumer((_, _, _) -> {
                    throw reportFailure;
                });
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_report_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                execute("RENAME TABLE sal_report_src TO sal_report_dst");
                execute("CREATE TABLE sal_report_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("sal_report_src"), null, null, 1
                    );
                    Assert.fail("the committed-txn consumer failure must propagate");
                } catch (IllegalStateException e) {
                    Assert.assertSame(reportFailure, e);
                }
                Assert.assertEquals("the stale entry must still be evicted", 0, cache.size());

                drainWalQueue();
                assertQuery("SELECT count() FROM sal_report_dst")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
                assertQuery("SELECT count() FROM sal_report_src")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n0\n");
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsSalvageNotifiesCommittedTxnConsumer() throws Exception {
        // I1: the salvage commit in evictStaleTud bypasses
        // commitAll(consumer)/commitIfMaxUncommittedRowsReached(consumer), the
        // only other paths that feed QwpIngressProcessorState.recordCommittedTable
        // and, through it, the pendingAckSeqTxns / pendingDurableSeqTxns /
        // pendingDurableDirNames bookkeeping a durable-ack client relies on.
        // Without a dedicated hook, a successful salvage leaves those maps
        // untouched even though the rows are now durable in the WAL --
        // collectDurableProgress/isDurableWorkFullyUploaded would then let a
        // durable ack cover a WAL segment that was never registered for
        // upload. Drives the same rename+recreate scenario as
        // testGetTableUpdateDetailsSalvagesRenamedTablesBufferedRowsOnRecreate
        // above through the real QwpIngressProcessorState (production
        // wiring) instead of poking QwpTudCache directly.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sal_consumer_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);

                // Buffer a row without committing: a deferred frame leaves it
                // sitting uncommitted in the writer, exactly what the salvage
                // in evictStaleTud requires.
                addEncodedRow(state, "sal_consumer_src", 1, QwpConstants.FLAG_DEFER_COMMIT);
                Assert.assertTrue(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.isOk());
                state.clearMessageState();

                // Rename the table out from under the cache, then recreate it
                // under the old name: the cached entry goes stale and its
                // buffered row is salvage-committed into the renamed table.
                execute("RENAME TABLE sal_consumer_src TO sal_consumer_dst");
                execute("CREATE TABLE sal_consumer_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                // A second frame naming the old name drives the stale lookup
                // and salvage eviction inside processMessage/getTableUpdateDetails.
                addEncodedRow(state, "sal_consumer_src", 2, (byte) 0);
                Assert.assertFalse(state.isDeferCommit());
                state.processMessage();
                Assert.assertTrue(state.isOk());

                // The salvage must land in the SAME bookkeeping a normal
                // commitAll(consumer) txn reaches, under the renamed table's
                // identity (the writer's rebound token), not the stale
                // lookup name.
                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());
                // RENAME publishes the table's sequencer txn 1; the salvage
                // commit is txn 2. Pinning the value catches a stale or
                // phantom seqTxn that mere key presence (>= 0) would pass.
                Assert.assertEquals(
                        "salvaged txn must be recorded under the renamed table's identity",
                        2L, state.getPendingAckSeqTxns().get("sal_consumer_dst")
                );
                Assert.assertTrue(
                        "durable-ack bookkeeping must also see the salvaged txn",
                        state.hasPendingDurableWork()
                );
                Assert.assertEquals(1, fieldSize(state, "pendingDurableSeqTxns"));
                Assert.assertEquals(1, fieldSize(state, "tableIncarnations"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsSalvageSurvivesCloseFailure() throws Exception {
        // Mirror image of testGetTableUpdateDetailsDiscardsWhenSalvageCommitFails:
        // there the salvage FAILS and the lookup must refuse; here the salvage
        // SUCCEEDS and only the close that follows it fails, so the lookup must
        // NOT refuse. evictStaleTud frees the TUD right after the salvage commit,
        // and that free closes the writer, rolling back through real file IO that
        // can hit ENOSPC/EIO. Before the guard that failure escaped
        // getTableUpdateDetails and the QWP layer refused the frame -- pushing the
        // client to replay rows the renamed table had already durably accepted,
        // duplicating them. The guard swallows the close failure and lets the
        // successful salvage stand.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sal_close_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            int[] consumerNotifications = new int[1];
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((tableName, tableDirName, seqTxn) -> consumerNotifications[0]++);
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_close_src"), null, null, 1
                );
                Assert.assertNotNull(tud);

                // Install the failing-close writer BEFORE buffering the row: the
                // row then sits in that writer, so the salvage commit is a real
                // one and the close is the only step that fails.
                replaceWriterWithFailingCloseWalWriter(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                execute("RENAME TABLE sal_close_src TO sal_close_dst");
                execute("CREATE TABLE sal_close_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                // No try/catch here on purpose: an escaping close failure fails
                // this test outright, which is exactly the pre-guard behavior.
                WalTableUpdateDetails rebuilt = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("sal_close_src"), null, null, 1
                );
                Assert.assertNotNull(rebuilt);
                Assert.assertNotSame("stale entry must be rebuilt against the new table", tud, rebuilt);
                Assert.assertEquals(1, cache.size());
                Assert.assertEquals("a successful salvage must still record its txn",
                        1, consumerNotifications[0]);

                // The salvaged row landed in the renamed table -- these are the
                // very rows a refused frame would have made the client resend.
                drainWalQueue();
                assertQuery("SELECT count() FROM sal_close_dst")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n1\n");
                assertQuery("SELECT count() FROM sal_close_src")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n0\n");
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsRejectsInvalidDeferredArrayColumnName() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            final long addr = Unsafe.malloc(2, MemoryTag.NATIVE_DEFAULT);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                Unsafe.putByte(addr, (byte) 1);
                Unsafe.putByte(addr + 1, (byte) 0x01);

                final QwpTableBlockCursor cursor = getQwpTableBlockCursor(addr);

                final String tableName = "invalid_deferred_array_col";
                final ObjList<QwpColumnDef> schema = new ObjList<>();
                schema.add(new QwpColumnDef("bad-name", QwpConstants.TYPE_DOUBLE_ARRAY));

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String(tableName),
                        schema,
                        cursor,
                        1
                );
                Assert.assertNull(tud);
                Assert.assertNull(engine.getTableTokenIfExists(tableName));
            } finally {
                Unsafe.free(addr, 2, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsReturnsNullForInvalidColumnName() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                ObjList<QwpColumnDef> schema = new ObjList<>();
                schema.add(new QwpColumnDef("inv?lid", QwpConstants.TYPE_INT));
                schema.add(new QwpColumnDef("", QwpConstants.TYPE_TIMESTAMP));

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("invalid_col_test"),
                        schema,
                        null,
                        1
                );
                Assert.assertNull(tud);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsReturnsNullForInvalidTableName() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                // ".." is an invalid table name (starts with a dot)
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String(".."),
                        null,
                        null,
                        1
                );
                Assert.assertNull(tud);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsRejectsMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mv_base (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_target AS (SELECT ts, count() cnt FROM mv_base SAMPLE BY 1h)");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                // A materialized view must be rejected with a typed CairoException the
                // sender surfaces as a NACK, not silently dropped via a null return.
                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("mv_target"),
                            null,
                            null,
                            1
                    );
                    Assert.fail("expected the materialized view to reject the QWP write");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot modify materialized view [view=mv_target]");
                    // Same target-kind guard, same permanence: replaying the identical bytes
                    // cannot turn a materialized view into a writable table, so the NACK must
                    // be terminal rather than a retriable write refusal.
                    Assert.assertTrue("a materialized view target is a permanent rejection", e.isSchemaMismatch());
                }
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsAllowsBackfillIntoMatViewWithRefreshLimit() throws Exception {
        // The QWP ingestion gate (QwpTudCache.getOrCreateTable) must OPEN for a mat view
        // that has REFRESH LIMIT set (backfillable), so QWP backfill is allowed -- the
        // companion testGetTableUpdateDetailsReturnsNullForMatView covers the no-limit
        // reject case. All four ingestion gates (ILP HTTP/TCP/UDP and QWP) apply the same
        // engine.isBackfillableMatView predicate; this pins the QWP wiring.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mv_base (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_target AS (SELECT ts, count() cnt FROM mv_base SAMPLE BY 1h)");
            execute("ALTER MATERIALIZED VIEW mv_target SET REFRESH LIMIT 1 HOUR");
            // Drain so the SET REFRESH LIMIT applies to the in-memory mat-view state that
            // engine.isBackfillableMatView reads.
            drainWalQueue();

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("mv_target"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsReturnsNullWhenAutoCreateColumnsDisabled() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // autoCreateNewColumns=false, autoCreateNewTables=true
            try (QwpTudCache cache = new QwpTudCache(
                    engine, false, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("nonexistent_table"),
                        null,
                        null,
                        1
                );
                Assert.assertNull(tud);
            }
        });
    }

    @Test
    public void testGetTableUpdateDetailsThrowsWhenMaxTablesExceeded() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE max_tbl (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE,
                        new Utf8String("max_tbl"),
                        null,
                        null,
                        1
                );
                Assert.assertNotNull(tud);

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("another_table"),
                            null,
                            null,
                            1
                    );
                    Assert.fail("should have thrown CairoException");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage().contains("too many distinct tables"));
                }
            }
        });
    }

    @Test
    public void testReleasedTablesCountAgainstMaxTables() throws Exception {
        assertMemoryLeak(() -> {
            for (String table : new String[]{"rel_a", "rel_b", "rel_c"}) {
                execute("CREATE TABLE " + table + " (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY)) {
                tudOf(cache, "rel_a");
                cache.releaseIdleWriters();
                Assert.assertEquals(0, cache.size());
                tudOf(cache, "rel_b");
                // Released rel_a and cached rel_b fill the limit.
                assertTooManyTables(cache, "rel_c");

                // Taking rel_a back, under any letter case, does not count it twice.
                tudOf(cache, "REL_A");
                Assert.assertEquals(2, cache.size());
                assertTooManyTables(cache, "rel_c");

                // A stale rel_a is evicted and taken again in its own slot.
                execute("DROP TABLE rel_a");
                execute("CREATE TABLE rel_a (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                tudOf(cache, "rel_a");
                Assert.assertEquals(2, cache.size());
                assertTooManyTables(cache, "rel_c");

                // A distressed clear frees every slot, released tables included.
                cache.releaseIdleWriters();
                Assert.assertEquals(0, cache.size());
                assertTooManyTables(cache, "rel_c");
                cache.setDistressed();
                cache.clear();
                tudOf(cache, "rel_c");
                tudOf(cache, "rel_a");
                assertTooManyTables(cache, "rel_b");

                // So does reset().
                cache.releaseIdleWriters();
                assertTooManyTables(cache, "rel_b");
                cache.reset();
                tudOf(cache, "rel_b");
            }
        });
    }

    @Test
    public void testLookupDuringRenameWindowRefusesInsteadOfRebinding() throws Exception {
        // C1: CairoEngine.rename() publishes the RENAME to the sequencer change
        // log BEFORE it updates the name registry. Inside that window a cache-hit
        // lookup for the old name sees: not stale (name still resolves to the
        // cached token), dir-name guard passes (dir still resolves to it too),
        // seqTxn gate open (the RENAME advanced it) -- and goActive() replays the
        // RENAME into the cached writer, silently rebinding it to the renamed
        // table while the cache key, TUD and acks keep the old name. From then on
        // every commit succeeds into the renamed table with OK acks, forever.
        // The lookup must instead salvage the buffered rows (they belong to the
        // same physical table), evict the entry and refuse the frame, so the
        // client retries after the registry has caught up. The window is frozen
        // here by publishing the sequencer-level rename WITHOUT the registry
        // update that CairoEngine.rename() would perform afterwards.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE win_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            ObjList<String> committedTableNames = new ObjList<>();
            ObjList<String> committedDirNames = new ObjList<>();
            LongList committedSeqTxns = new LongList();

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((tableName, tableDirName, seqTxn) -> {
                    committedTableNames.add(tableName);
                    committedDirNames.add(tableDirName);
                    committedSeqTxns.add(seqTxn);
                });

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("win_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                // Freeze the C1 race window: sequencer knows the rename, the name
                // registry does not.
                TableToken token = engine.verifyTableName("win_src");
                long renameTxn;
                try (WalWriter w = engine.getWalWriter(token)) {
                    renameTxn = w.renameTable("win_src", "win_dst", AllowAllSecurityContext.INSTANCE);
                }

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("win_src"), null, null, 1
                    );
                    Assert.fail("lookup during the rename window must refuse, not adopt the rebound writer");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "is being renamed");
                }
                Assert.assertEquals(0, cache.size());

                // The buffered row was salvage-committed through the rebound
                // writer before eviction: the sequencer advanced exactly one data
                // txn past the rename.
                Assert.assertEquals(
                        renameTxn + 1,
                        engine.getTableSequencerAPI().getTxnTracker(token).getSeqTxn()
                );

                // The salvage commit bypasses commitAll/commitIfMaxUncommittedRowsReached,
                // so it must notify committedTxnConsumer itself -- exactly once, keyed
                // under the RENAMED table's identity, with the salvaged txn.
                Assert.assertEquals(1, committedTableNames.size());
                Assert.assertEquals("win_dst", committedTableNames.get(0));
                Assert.assertEquals(renameTxn + 1, committedSeqTxns.get(0));
            }
        });
    }

    @Test
    public void testLookupDuringRenameWindowWithNoBufferedRowsStillRefuses() throws Exception {
        // C1 corollary: the same frozen-window race, but with NO buffered rows --
        // the normal inter-batch state on the WS path, which commits after every
        // batch. There is nothing to salvage, so salvageBufferedRows must no-op
        // (no rebind, no commit, no committedTxnConsumer notification) instead of
        // re-notifying the consumer with the seqTxn of an earlier, already-acked
        // commit under the renamed table's identity -- a phantom per-table
        // watermark that would make durable-ack gating wait on a table the client
        // never wrote to. The lookup must still refuse and evict.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE win_empty_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            ObjList<String> committedTableNames = new ObjList<>();

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((tableName, tableDirName, seqTxn) -> committedTableNames.add(tableName));

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("win_empty_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                Assert.assertTrue(tud.isFirstRow());

                // Freeze the C1 race window: sequencer knows the rename, the name
                // registry does not.
                TableToken token = engine.verifyTableName("win_empty_src");
                long renameTxn;
                try (WalWriter w = engine.getWalWriter(token)) {
                    renameTxn = w.renameTable("win_empty_src", "win_empty_dst", AllowAllSecurityContext.INSTANCE);
                }

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("win_empty_src"), null, null, 1
                    );
                    Assert.fail("lookup during the rename window must refuse, not adopt the rebound writer");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "is being renamed");
                }
                Assert.assertEquals(0, cache.size());

                Assert.assertEquals("consumer must not fire when there was nothing to salvage", 0, committedTableNames.size());

                // No salvage commit happened: the sequencer sits exactly where the
                // rename left it.
                Assert.assertEquals(
                        renameTxn,
                        engine.getTableSequencerAPI().getTxnTracker(token).getSeqTxn()
                );
            }
        });
    }

    @Test
    public void testStrictLookupAfterRenameAndRecreateDiscardsBufferedRowsAndRefuses() throws Exception {
        // A strict transaction commits as one or not at all: evicting a renamed table's
        // stale entry on a FLAG_STRICT lookup discards its buffered rows and refuses,
        // instead of salvaging them into the renamed table on its own.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE strict_sal_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            int[] consumerNotifications = {0};
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((_, _, _) -> consumerNotifications[0]++);
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("strict_sal_src"), null, null, 1, true
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                execute("RENAME TABLE strict_sal_src TO strict_sal_dst");
                execute("CREATE TABLE strict_sal_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("strict_sal_src"), null, null, 1, true
                    );
                    Assert.fail("strict lookup must discard buffered rows and refuse instead of salvaging");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            "renamed table discarded buffered rows, cannot acknowledge: strict_sal_src",
                            e.getFlyweightMessage()
                    );
                }
                Assert.assertEquals(0, cache.size());
                Assert.assertEquals("consumer must not fire when strict rows go discarded", 0, consumerNotifications[0]);
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM strict_sal_dst")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
            assertQuery("SELECT count() FROM strict_sal_src")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testStrictLookupAfterRenameAndRecreateWithNoBufferedRowsRebuilds() throws Exception {
        // Between committed strict transactions the cached entry holds no buffered rows,
        // so evicting it after a rename+recreate swaps in the new table's writer without
        // refusing the frame.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE strict_idle_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("strict_idle_src"), null, null, 1, true
                );
                Assert.assertNotNull(tud);
                TableWriter.Row first = tud.getWriter().newRow(1_000_000L);
                first.putInt(1, 1);
                first.append();
                try {
                    cache.commitAll();
                } catch (Throwable th) {
                    throw new AssertionError(th);
                }
                Assert.assertTrue(tud.isFirstRow());

                execute("RENAME TABLE strict_idle_src TO strict_idle_dst");
                execute("CREATE TABLE strict_idle_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                WalTableUpdateDetails rebuilt = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("strict_idle_src"), null, null, 1, true
                );
                Assert.assertNotNull(rebuilt);
                Assert.assertNotSame(tud, rebuilt);
                Assert.assertEquals(1, cache.size());

                TableWriter.Row second = rebuilt.getWriter().newRow(2_000_000L);
                second.putInt(1, 2);
                second.append();
                try {
                    cache.commitAll();
                } catch (Throwable th) {
                    throw new AssertionError(th);
                }
            }

            drainWalQueue();
            assertQuery("SELECT val FROM strict_idle_dst")
                    .noLeakCheck()
                    .expectSize()
                    .returns("val\n1\n");
            assertQuery("SELECT val FROM strict_idle_src")
                    .noLeakCheck()
                    .expectSize()
                    .returns("val\n2\n");
        });
    }

    @Test
    public void testStrictLookupDuringRenameWindowDiscardsBufferedRowsAndRefuses() throws Exception {
        // The sequencer-before-registry rename race in applyPendingStructureChanges must
        // also discard buffered rows on a strict lookup instead of salvaging them.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE strict_win_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            ObjList<String> committedTableNames = new ObjList<>();
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                cache.setCommittedTxnConsumer((tableName, _, _) -> committedTableNames.add(tableName));

                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("strict_win_src"), null, null, 1, true
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();
                Assert.assertFalse(tud.isFirstRow());

                TableToken token = engine.verifyTableName("strict_win_src");
                long renameTxn;
                try (WalWriter w = engine.getWalWriter(token)) {
                    renameTxn = w.renameTable("strict_win_src", "strict_win_dst", AllowAllSecurityContext.INSTANCE);
                }

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("strict_win_src"), null, null, 1, true
                    );
                    Assert.fail("strict lookup during the rename window must refuse");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            "table is being renamed, cannot ingest [table=strict_win_src]",
                            e.getFlyweightMessage()
                    );
                }
                Assert.assertEquals(0, cache.size());
                Assert.assertEquals("consumer must not fire when strict rows go discarded", 0, committedTableNames.size());
                Assert.assertEquals(
                        renameTxn,
                        engine.getTableSequencerAPI().getTxnTracker(token).getSeqTxn()
                );
            }
        });
    }

    @Test
    public void testStrictRenameAndRecreateRefusesFrameAndRollsBackEveryTable() throws Exception {
        // Through QwpIngressProcessorState: a rename+recreate racing a multi-table strict
        // group refuses the next strict frame for the table and clear() rolls back the
        // rest of the group, leaving nothing committed in the renamed table either.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE b (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                Assert.assertTrue(processDeferredFrame(state, STRICT_DEFERRED, 3, "a", "b"));

                execute("RENAME TABLE a TO a2");
                execute("CREATE TABLE a (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

                addLongRows(state, STRICT_DEFERRED, 2, "a");
                state.processMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                TestUtils.assertEquals(
                        "renamed table discarded buffered rows, cannot acknowledge: a",
                        state.getErrorText()
                );
                state.clear();

                // A single-frame strict batch after the eviction joins and commits into the new a.
                addLongRows(state, QwpConstants.FLAG_STRICT, 4, "a");
                state.prepareMessage();
                Assert.assertTrue(state.joinCommitBatch(2));
                Assert.assertTrue(state.commitBatch());
            }

            drainWalQueue();
            assertQuery("SELECT count() FROM a2").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM b").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM a").noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
        });
    }

    @Test
    public void testLookupRefusesWriterThatColumnAddReboundToRenamedTable() throws Exception {
        // RENAME lands between a lookup and the column add of the block it served. The add catches the writer up with
        // the table's structure and so replays the RENAME into it, which rebinds it to the renamed table: the
        // appender refuses the block, before its rows reach the writer. The entry stays cached under the old name with
        // that writer, and an ack-less receiver goes on to the next lookup, which must not serve it: it salvages the
        // rows the writer buffered before the rename into the renamed table, the same physical table, evicts the
        // entry and refuses, as for a RENAME that its own catch-up replays.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rebound_src (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            ObjList<String> committedTableNames = new ObjList<>();
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (
                    QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
                    QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                    QwpStreamingDecoder decoder = new QwpStreamingDecoder()
            ) {
                decoder.setSchemaCache(cache);
                cache.setCommittedTxnConsumer((tableName, tableDirName, seqTxn) -> committedTableNames.add(tableName));
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("rebound_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                appendRow(tud);

                execute("RENAME TABLE rebound_src TO rebound_dst");
                try {
                    appendOneRow(decoder, appender, tud, "rebound_src", "extra", true);
                    Assert.fail("the block must not append through a writer bound to the renamed table");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isAuthorizationError());
                    Assert.assertFalse(e.isSchemaMismatch());
                    Assert.assertFalse(e.isCritical());
                    TestUtils.assertEquals("table is being renamed, cannot ingest [table=rebound_src]", e.getFlyweightMessage());
                }
                Assert.assertEquals("rebound_dst", tud.getWriter().getTableToken().getTableName());
                Assert.assertEquals("the rows buffered before the rename are still there", 1, tud.getWriter().getUncommittedRowCount());

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("rebound_src"), null, null, 1
                    );
                    Assert.fail("the lookup must not serve an entry whose writer is bound to the renamed table");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isCritical());
                    TestUtils.assertEquals("table is being renamed, cannot ingest [table=rebound_src]", e.getFlyweightMessage());
                }
                Assert.assertEquals(0, cache.size());
                Assert.assertEquals(1, committedTableNames.size());
                Assert.assertEquals("rebound_dst", committedTableNames.getQuick(0));
            }

            // the salvaged row is there, and nothing of the refused block, whose extra column holds 2
            drainWalQueue();
            assertQuery("SELECT * FROM rebound_dst").noLeakCheck().timestamp("ts").expectSize().returns("""
                    val\tts\textra
                    1\t1970-01-01T00:00:01.000000Z\tnull
                    """);
        });
    }

    @Test
    public void testRenameRoundTripAcrossLookupKeepsColumnAddRows() throws Exception {
        // RENAME TABLE away lands before a lookup, which finds the table renamed, and the RENAME back to its name before
        // the column add of the block the lookup served. By then the table goes by its name again, so the block's rows
        // belong in it: the add catches the writer up with both renames, and the block appends.
        assertRenameRoundTripKeepsColumnAddRows(true);
    }

    @Test
    public void testRenameRoundTripAfterLookupKeepsColumnAddRows() throws Exception {
        // Both renames land between a lookup and the column add of the block it served. The writer replays each into a
        // new token, the last one equal to the token it had, and the block appends.
        assertRenameRoundTripKeepsColumnAddRows(false);
    }

    @Test
    public void testSalvageAuthorizesAgainstReboundTableToken() throws Exception {
        // M6: a salvage commit writes into the RENAMED table (goActive() rebound
        // the writer), so the ACL check must name that table. The TUD's pinned
        // token still carries the OLD name -- which, on this path, has already
        // been re-used by a DIFFERENT table -- so authorizing against it asks
        // about the wrong table entirely (invisible under AllowAll, wrong
        // permit/deny under an enterprise ACL).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE acl_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            ObjList<TableToken> authorized = new ObjList<>();
            SecurityContext recording = new AllowAllSecurityContext() {
                @Override
                public void authorizeInsert(TableToken tableToken) {
                    authorized.add(tableToken);
                }
            };

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        recording, new Utf8String("acl_src"), null, null, 1
                );
                Assert.assertNotNull(tud);
                tud.getWriter().newRow(1_000_000L).append();

                execute("RENAME TABLE acl_src TO acl_dst");
                execute("CREATE TABLE acl_src (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

                authorized.clear();
                cache.getTableUpdateDetails(recording, new Utf8String("acl_src"), null, null, 1);

                // The salvage commit ran during the lookup above. Its insert
                // authorization must name the table the rows landed in.
                Assert.assertTrue("salvage must authorize an insert", authorized.size() > 0);
                Assert.assertEquals(
                        "salvage must authorize against the writer's rebound token",
                        "acl_dst",
                        authorized.getQuick(0).getTableName()
                );
            }
        });
    }

    @Test
    public void testOnErrorBlockedPreservesResumeDurableAck() throws Exception {
        // Regression for M1: if a durable-ack send is in flight and an error
        // needs to be deferred, the send state must transition into the compound
        // RESUME_DURABLE_ACK_THEN_ERROR (=5) so the in-flight frame isn't dropped.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.onDurableAckBlocked();
                Assert.assertEquals(4, state.getSendState());

                state.onErrorBlocked((byte) 1, 4, "boom");
                Assert.assertEquals(5, state.getSendState());

                state.onErrorBlocked((byte) 1, 5, "boom2");
                Assert.assertEquals(5, state.getSendState());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnResumeDurableAckCompleteSimplePath() throws Exception {
        // Simple path: durable-ack blocked → resume complete (no error).
        // Verifies that lastDurableSeqTxns is updated so the next
        // collectDurableProgress only reports further advances.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("t~1", 10L);

                // Populate durableProgressSnapshot
                io.questdb.std.CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());

                // Simulate blocked send
                state.onDurableAckBlocked();
                Assert.assertEquals(4, state.getSendState()); // SEND_STATE_RESUME_DURABLE_ACK

                // Resume completes
                state.onResumeDurableAckComplete();
                Assert.assertEquals(0, state.getSendState()); // SEND_STATE_READY

                // Same watermark should not be reported again
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(0, progress.size());

                // A new commit re-enters the table into the pending set.
                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{15L});
                state.setHighestProcessedSequence(1);
                state.commit();

                // Further advance is reported
                registry.set("t~1", 15L);
                progress = state.collectDurableProgress(registry);
                Assert.assertEquals(1, progress.size());
                Assert.assertEquals(15L, progress.get("t"));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnResumeDurableAckThenErrorTransition() throws Exception {
        // Full lifecycle: durable-ack blocked → error blocked → resume durable
        // ack complete → deferred error still pending → resume error complete.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);

                state.onDurableAckBlocked();
                Assert.assertEquals(4, state.getSendState());

                state.onErrorBlocked((byte) 6, 10, "write error");
                Assert.assertEquals(5, state.getSendState());

                state.onResumeDurableAckComplete();
                Assert.assertEquals(0, state.getSendState());

                Assert.assertEquals(10, state.getDeferredErrorSequence());
                Assert.assertEquals(6, state.getDeferredErrorStatus());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnErrorBlockedTransitionsToAckThenError() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // ACK blocked → RESUME_ACK (sendState=1)
                state.onAckBlocked(5);
                Assert.assertEquals(1, state.getSendState());

                // Error blocked while in RESUME_ACK → RESUME_ACK_THEN_ERROR (sendState=3)
                state.onErrorBlocked((byte) 1, 6, "test error");
                Assert.assertEquals(3, state.getSendState());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnErrorBlockedWithNullMessage() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.onErrorBlocked((byte) 7, 42, null);

                // sendState = SEND_STATE_RESUME_ERROR (2)
                Assert.assertEquals(2, state.getSendState());
                Assert.assertEquals(7, state.getDeferredErrorStatus());
                Assert.assertEquals(42, state.getDeferredErrorSequence());
                Assert.assertEquals(0, state.getDeferredErrorMessage().length());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testProcessMessageReturnsEarlyWhenBufferEmpty() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // No data added → bufferPosition==0 → early return
                state.processMessage();
                Assert.assertTrue(state.isOk());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testProcessMessageReturnsEarlyWhenRejected() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.reject(QwpIngressProcessorState.Status.PARSE_ERROR, "initial error", 1);
                Assert.assertFalse(state.isOk());

                // Add some data so bufferPosition > 0
                long ptr = Unsafe.malloc(64, MemoryTag.NATIVE_HTTP_CONN);
                try {
                    state.addData(ptr, ptr + 64);
                } finally {
                    Unsafe.free(ptr, 64, MemoryTag.NATIVE_HTTP_CONN);
                }

                // processMessage returns early because !isOk()
                state.processMessage();
                Assert.assertEquals("initial error", state.getErrorText());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testRejectPreservesShortErrorMessage() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 250, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                String shortError = "something went wrong";
                state.reject(QwpIngressProcessorState.Status.PARSE_ERROR, shortError, 1);

                Assert.assertEquals(shortError, state.getErrorText());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testRejectTruncatesLongErrorMessage() throws Exception {
        assertMemoryLeak(() -> {
            // maxResponseContentLength=250 → maxResponseErrorMessageLength = (250-100)/1.5 = 100
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 250, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Build a 200-char error message, well above the 100-char limit
                String longError = "x".repeat(200);
                state.reject(QwpIngressProcessorState.Status.INTERNAL_ERROR, longError, 1);

                String errorText = state.getErrorText();
                Assert.assertEquals(100, errorText.length());
                Assert.assertEquals(longError.substring(0, 100), errorText);
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testRejectWithNullErrorText() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.reject(QwpIngressProcessorState.Status.INTERNAL_ERROR, null, 1);
                Assert.assertFalse(state.isOk());
                Assert.assertEquals("(no error message)", state.getErrorText());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testComputeAckPayloadSizeMatchesWrittenBytes() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(
                        new String[]{"orders", "trades", "events"},
                        new String[]{"orders~1", "trades~1", "events~1"},
                        new long[]{10L, 20L, 30L}
                );
                state.setHighestProcessedSequence(0);
                state.commit();

                int payloadSize = state.computeAckPayloadSize();
                // Verify by writing: status(1) + sequence(8) + writeTableSeqTxnEntries
                long ptr = Unsafe.malloc(payloadSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.putByte(ptr, (byte) 0x00); // STATUS_OK
                    Unsafe.putLong(ptr + 1, 0L);      // sequence
                    int tableBytes = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr + 9, state.getPendingAckSeqTxns());
                    Assert.assertEquals(payloadSize, 9 + tableBytes);
                } finally {
                    Unsafe.free(ptr, payloadSize, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testComputeDurableAckPayloadSizeMatchesWrittenBytes() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(
                        new String[]{"alpha", "beta"},
                        new String[]{"alpha~1", "beta~1"},
                        new long[]{5L, 15L}
                );
                state.setHighestProcessedSequence(0);
                state.commit();

                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();
                registry.set("alpha~1", 5L);
                registry.set("beta~1", 15L);
                CharSequenceLongHashMap progress = state.collectDurableProgress(registry);
                Assert.assertEquals(2, progress.size());

                int payloadSize = state.computeDurableAckPayloadSize();
                // Verify by writing: status(1) + writeTableSeqTxnEntries
                long ptr = Unsafe.malloc(payloadSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.putByte(ptr, (byte) 0x02); // STATUS_DURABLE_ACK
                    int tableBytes = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr + 1, progress);
                    Assert.assertEquals(payloadSize, 1 + tableBytes);
                } finally {
                    Unsafe.free(ptr, payloadSize, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testShouldSendAckReturnsFalseWhenSending() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Set up sequences so the threshold IS met
                state.setHighestProcessedSequence(10);
                // lastAckedSequence defaults to -1, so gap=11 >= batchSize=1

                // Block ACK → sendState != READY
                state.onAckBlocked(5);
                Assert.assertFalse(state.shouldSendAck(1));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testWriteTableSeqTxnEntriesEmpty() throws Exception {
        assertMemoryLeak(() -> {
            CharSequenceLongHashMap entries = new CharSequenceLongHashMap();
            long ptr = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
            try {
                int written = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr, entries);
                // Empty map: just tableCount(2) = 0
                Assert.assertEquals(2, written);
                Assert.assertEquals(0, Unsafe.getShort(ptr) & 0xFFFF);
            } finally {
                Unsafe.free(ptr, 64, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testWriteTableSeqTxnEntriesMultipleEntries() throws Exception {
        assertMemoryLeak(() -> {
            CharSequenceLongHashMap entries = new CharSequenceLongHashMap();
            entries.put("t1", 10L);
            entries.put("t2", 20L);
            entries.put("abc", 30L);
            long ptr = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT);
            try {
                int written = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr, entries);
                // tableCount(2) + 3 * (nameLen(2) + name + seqTxn(8))
                // "t1"(2), "t2"(2), "abc"(3) -> 2 + (2+2+8) + (2+2+8) + (2+3+8) = 39
                Assert.assertEquals(39, written);
                int tableCount = Unsafe.getShort(ptr) & 0xFFFF;
                Assert.assertEquals(3, tableCount);

                // Verify all entries are readable by walking the wire format
                int offset = 2;
                for (int i = 0; i < tableCount; i++) {
                    int nameLen = Unsafe.getShort(ptr + offset) & 0xFFFF;
                    offset += 2;
                    StringBuilder sb = new StringBuilder();
                    for (int j = 0; j < nameLen; j++) {
                        sb.append((char) (Unsafe.getByte(ptr + offset + j) & 0xFF));
                    }
                    offset += nameLen;
                    long seqTxn = Unsafe.getLong(ptr + offset);
                    offset += 8;
                    Assert.assertEquals(entries.get(sb), seqTxn);
                }
                Assert.assertEquals(written, offset);
            } finally {
                Unsafe.free(ptr, 256, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testWriteTableSeqTxnEntriesNonAsciiTableName() throws Exception {
        assertMemoryLeak(() -> {
            CharSequenceLongHashMap entries = new CharSequenceLongHashMap();
            // "café" — the é encodes to two UTF-8 bytes (0xC3 0xA9),
            // so UTF-8 byte length (5) differs from char length (4).
            entries.put("café", 77L);
            long ptr = Unsafe.malloc(128, MemoryTag.NATIVE_DEFAULT);
            try {
                int written = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr, entries);
                // tableCount(2) + nameLen(2) + "café" UTF-8 (5 bytes) + seqTxn(8) = 17
                Assert.assertEquals(17, written);
                int tableCount = Unsafe.getShort(ptr) & 0xFFFF;
                Assert.assertEquals(1, tableCount);
                int nameLen = Unsafe.getShort(ptr + 2) & 0xFFFF;
                Assert.assertEquals(5, nameLen);
                // Verify UTF-8 bytes: 'c'=0x63, 'a'=0x61, 'f'=0x66, é=0xC3 0xA9
                Assert.assertEquals((byte) 'c', Unsafe.getByte(ptr + 4));
                Assert.assertEquals((byte) 'a', Unsafe.getByte(ptr + 5));
                Assert.assertEquals((byte) 'f', Unsafe.getByte(ptr + 6));
                Assert.assertEquals((byte) 0xC3, Unsafe.getByte(ptr + 7));
                Assert.assertEquals((byte) 0xA9, Unsafe.getByte(ptr + 8));
                Assert.assertEquals(77L, Unsafe.getLong(ptr + 9));
            } finally {
                Unsafe.free(ptr, 128, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testWriteTableSeqTxnEntriesSingleEntry() throws Exception {
        assertMemoryLeak(() -> {
            CharSequenceLongHashMap entries = new CharSequenceLongHashMap();
            entries.put("trades", 42L);
            long ptr = Unsafe.malloc(128, MemoryTag.NATIVE_DEFAULT);
            try {
                int written = QwpIngressProcessorState.writeTableSeqTxnEntries(ptr, entries);
                // tableCount(2) + nameLen(2) + "trades"(6) + seqTxn(8) = 18
                Assert.assertEquals(18, written);
                Assert.assertEquals(1, Unsafe.getShort(ptr) & 0xFFFF);
                Assert.assertEquals(6, Unsafe.getShort(ptr + 2) & 0xFFFF);
                Assert.assertEquals((byte) 't', Unsafe.getByte(ptr + 4));
                Assert.assertEquals(42L, Unsafe.getLong(ptr + 10));
            } finally {
                Unsafe.free(ptr, 128, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHasPendingAckTrueWhenSequenceAdvanced() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                Assert.assertFalse(state.hasPendingAck());

                state.setHighestProcessedSequence(5);
                // lastAckedSequence defaults to -1, gap = 6 > 0
                Assert.assertTrue(state.hasPendingAck());

                state.onAckSent(5);
                Assert.assertFalse(state.hasPendingAck());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnResumeAckCompleteLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);

                fake.queueCommit(new String[]{"t"}, new String[]{"t~1"}, new long[]{10L});
                state.setHighestProcessedSequence(5);
                state.commit();

                Assert.assertEquals(1, state.getPendingAckSeqTxns().size());

                // ACK blocked
                state.onAckBlocked(5);
                Assert.assertEquals(1, state.getSendState());
                // pendingAckSeqTxns cleared after snapshot
                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());

                // Resume completes
                state.onResumeAckComplete();
                Assert.assertEquals(0, state.getSendState());
                Assert.assertEquals(5, state.getLastAckedSequence());
                Assert.assertFalse(state.hasPendingAck());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnResumeAckThenErrorCompleteLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                state.setHighestProcessedSequence(5);

                // ACK blocked
                state.onAckBlocked(5);
                Assert.assertEquals(1, state.getSendState());

                // Error blocked while ACK in flight
                state.onErrorBlocked((byte) 6, 10, "write error");
                Assert.assertEquals(3, state.getSendState()); // SEND_STATE_RESUME_ACK_THEN_ERROR

                // Resume ACK completes
                state.onResumeAckComplete();
                Assert.assertEquals(0, state.getSendState());
                Assert.assertEquals(5, state.getLastAckedSequence());

                // Deferred error is still pending
                Assert.assertEquals(10, state.getDeferredErrorSequence());
                Assert.assertEquals(6, state.getDeferredErrorStatus());

                // Error sent
                state.onErrorSent();
                Assert.assertEquals(0, state.getSendState());
                Assert.assertEquals(-1, state.getDeferredErrorSequence());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testShouldSendAckReturnsTrueWhenThresholdMet() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // lastAckedSequence defaults to -1
                state.setHighestProcessedSequence(9);
                // gap = 9 - (-1) = 10
                Assert.assertTrue(state.shouldSendAck(10));
                Assert.assertTrue(state.shouldSendAck(1));
                Assert.assertFalse(state.shouldSendAck(11));

                state.onAckSent(9);
                // gap = 9 - 9 = 0
                Assert.assertFalse(state.shouldSendAck(1));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    private static int fieldSize(QwpIngressProcessorState state, String fieldName) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField(fieldName);
        f.setAccessible(true);
        Object map = f.get(state);
        // Both CharSequenceLongHashMap and CharSequenceObjHashMap expose size().
        return (int) map.getClass().getMethod("size").invoke(map);
    }

    @Test
    public void testIsDurableWorkFullyUploaded() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();

                // Nothing pending -> trivially covered.
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));

                fake.queueCommit(
                        new String[]{"t1", "t2"},
                        new String[]{"t1~1", "t2~1"},
                        new long[]{10L, 20L}
                );
                state.setHighestProcessedSequence(0);
                state.commit();

                // No uploads at all.
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));

                // One table lagging behind its committed seqTxn.
                registry.set("t1~1", 10L);
                registry.set("t2~1", 19L);
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));

                // Watermarks caught up on both tables.
                registry.set("t2~1", 20L);
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));

                // Coverage survives the durable-ack prune...
                state.collectDurableProgress(registry);
                state.onDurableAckSent();
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));

                // ...and a fresh commit re-opens the window until its upload lands.
                fake.queueCommit(new String[]{"t1"}, new String[]{"t1~1"}, new long[]{11L});
                state.setHighestProcessedSequence(1);
                state.commit();
                Assert.assertFalse(state.isDurableWorkFullyCovered(registry));
                registry.set("t1~1", 11L);
                Assert.assertTrue(state.isDurableWorkFullyCovered(registry));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testHasPendingDurableWork() throws Exception {
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
                FakeDurableAckRegistry registry = new FakeDurableAckRegistry();

                // Nothing committed -> no pending durable work.
                Assert.assertFalse(state.hasPendingDurableWork());

                fake.queueCommit(
                        new String[]{"t1", "t2"},
                        new String[]{"t1~1", "t2~1"},
                        new long[]{10L, 20L}
                );
                state.setHighestProcessedSequence(0);
                state.commit();

                // Committed work is pending regardless of the registry: this
                // predicate reads only local state, so a racing upload cannot
                // flip it. Register full coverage and confirm the answer does
                // NOT change until the durable ack actually prunes the maps.
                Assert.assertTrue(state.hasPendingDurableWork());
                registry.set("t1~1", 10L);
                registry.set("t2~1", 20L);
                Assert.assertTrue(
                        "registry coverage alone must not clear pending durable work",
                        state.hasPendingDurableWork()
                );

                // The durable-ack send is what prunes the pending maps.
                state.collectDurableProgress(registry);
                state.onDurableAckSent();
                Assert.assertFalse(
                        "pending durable work must clear once the ack prunes the maps",
                        state.hasPendingDurableWork()
                );

                // A fresh commit re-opens pending work; registry state is
                // irrelevant to the predicate.
                fake.queueCommit(new String[]{"t1"}, new String[]{"t1~1"}, new long[]{11L});
                state.setHighestProcessedSequence(1);
                state.commit();
                Assert.assertTrue(state.hasPendingDurableWork());
                registry.set("t1~1", 11L);
                Assert.assertTrue(
                        "still pending until the next durable ack prunes it",
                        state.hasPendingDurableWork()
                );
                state.collectDurableProgress(registry);
                state.onDurableAckSent();
                Assert.assertFalse(state.hasPendingDurableWork());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCloseEchoWaitLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            long[] nowMicros = {0L};
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                        @Override
                        public MicrosecondClock getMicrosecondClock() {
                            return () -> nowMicros[0];
                        }
                    };
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // No wait in progress: neither awaiting nor expired.
                Assert.assertFalse(state.isAwaitingCloseEcho());
                Assert.assertFalse(state.isCloseEchoWaitExpired());

                // Arm the wait at t=0. Deadline lands at CLOSE_ECHO_WAIT_GRACE_MICROS.
                state.beginCloseEchoWait();
                Assert.assertTrue(state.isAwaitingCloseEcho());
                Assert.assertFalse(state.isCloseEchoWaitExpired());

                // Idempotency: a follow-on beginCloseEchoWait at a LATER time
                // must NOT push the deadline out. If it did, the deadline
                // would move to (GRACE-1)+GRACE and the expiry assertion at
                // exactly GRACE below would fail.
                nowMicros[0] = QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS - 1;
                state.beginCloseEchoWait();
                Assert.assertTrue(state.isAwaitingCloseEcho());
                Assert.assertFalse(state.isCloseEchoWaitExpired());

                // The wait spans messages: per-message resets must not drop it.
                state.clear();
                state.clearMessageState();
                Assert.assertTrue(state.isAwaitingCloseEcho());

                // Grace budget exhausts exactly at the original deadline --
                // proving the follow-on arm did not extend it.
                nowMicros[0] = QwpIngressProcessorState.CLOSE_ECHO_WAIT_GRACE_MICROS;
                Assert.assertTrue(state.isCloseEchoWaitExpired());
                Assert.assertTrue("expiry does not clear the awaiting flag", state.isAwaitingCloseEcho());

                // Connection recycle resets the wait (the only reset point).
                state.onDisconnected();
                Assert.assertFalse(state.isAwaitingCloseEcho());
                Assert.assertFalse(state.isCloseEchoWaitExpired());

                // Post-recycle the clock is far past the old deadline, yet a
                // fresh arm starts a new grace window relative to "now".
                state.beginCloseEchoWait();
                Assert.assertTrue(state.isAwaitingCloseEcho());
                Assert.assertFalse("fresh arm must not inherit the stale deadline", state.isCloseEchoWaitExpired());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testRoleChangeCloseDeferralLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            long[] nowMicros = {0L};
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                        @Override
                        public MicrosecondClock getMicrosecondClock() {
                            return () -> nowMicros[0];
                        }
                    };
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                Assert.assertFalse(state.isRoleChangeCloseDeferred());
                Assert.assertFalse(state.isRoleChangeCloseGraceExpired());

                state.deferRoleChangeClose("replica access is read-only");
                Assert.assertTrue(state.isRoleChangeCloseDeferred());
                Assert.assertFalse(state.isRoleChangeCloseGraceExpired());
                Assert.assertEquals("replica access is read-only", state.getRoleChangeCloseReason().toString());

                // Follow-on gate hits must not extend the deadline or clobber the reason.
                nowMicros[0] = QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS - 1;
                state.deferRoleChangeClose("a different reason");
                Assert.assertEquals("replica access is read-only", state.getRoleChangeCloseReason().toString());
                Assert.assertFalse(state.isRoleChangeCloseGraceExpired());

                // The deferral spans messages: per-message resets must not drop it.
                state.clear();
                state.clearMessageState();
                Assert.assertTrue(state.isRoleChangeCloseDeferred());

                // Grace budget exhausts exactly at the deadline.
                nowMicros[0] = QwpIngressProcessorState.ROLE_CHANGE_CLOSE_UPLOAD_GRACE_MICROS;
                Assert.assertTrue(state.isRoleChangeCloseGraceExpired());

                // Connection recycle resets the deferral.
                state.onDisconnected();
                Assert.assertFalse(state.isRoleChangeCloseDeferred());
                Assert.assertFalse(state.isRoleChangeCloseGraceExpired());
                Assert.assertEquals(0, state.getRoleChangeCloseReason().length());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testCloseDrainLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            long[] nowMicros = {0L};
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                        @Override
                        public MicrosecondClock getMicrosecondClock() {
                            return () -> nowMicros[0];
                        }
                    };
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                Assert.assertFalse(state.isCloseDraining());
                Assert.assertFalse(state.isCloseDrainExpired());

                state.beginCloseDrain();
                Assert.assertTrue(state.isCloseDraining());
                Assert.assertFalse(state.isCloseDrainExpired());

                // A late re-entry must not extend the deadline.
                nowMicros[0] = QwpIngressProcessorState.CLOSE_DRAIN_TIMEOUT_MICROS - 1;
                state.beginCloseDrain();
                Assert.assertFalse(state.isCloseDrainExpired());

                // The drain spans inbound events: per-message resets must not drop it.
                state.clear();
                state.clearMessageState();
                Assert.assertTrue(state.isCloseDraining());

                // Budget exhausts exactly at the deadline.
                nowMicros[0] = QwpIngressProcessorState.CLOSE_DRAIN_TIMEOUT_MICROS;
                Assert.assertTrue(state.isCloseDrainExpired());

                // Connection recycle resets the drain.
                state.onDisconnected();
                Assert.assertFalse(state.isCloseDraining());
                Assert.assertFalse(state.isCloseDrainExpired());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnFatalCloseBlockedFromResumeCloseClearsDeferredClose() throws Exception {
        // The already-RESUME_CLOSE branch of onFatalCloseBlocked: a previous fatal close was partially
        // flushed (onFatalCloseSendBlocked parked the CLOSE frame bytes and moved sendState to
        // RESUME_CLOSE). A second fatal-close attempt behind it must NOT re-defer a code/reason -- the
        // parked bytes ARE the CLOSE frame; the resume path finishes flushing them and disconnects. So
        // the branch clears the just-stored deferred code/reason and leaves sendState at RESUME_CLOSE.
        // Driven through the public API (no reflection) to pin the real production path.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // Park a partially-flushed CLOSE frame: sendState -> RESUME_CLOSE, deferred close cleared.
                state.onFatalCloseSendBlocked();
                final int resumeClose = state.getSendState();
                Assert.assertFalse("precondition: must not be READY", state.isSendReady());
                Assert.assertEquals(-1, state.getDeferredCloseCode());

                // A second fatal close arrives while the CLOSE frame is still parked.
                state.onFatalCloseBlocked(1011, "internal error");

                // The branch is idempotent: the parked CLOSE frame stands, the redundant code/reason are
                // discarded, and the state stays RESUME_CLOSE (never re-deferred).
                Assert.assertEquals("sendState must stay RESUME_CLOSE", resumeClose, state.getSendState());
                Assert.assertEquals("deferred close code must be cleared", -1, state.getDeferredCloseCode());
                Assert.assertEquals("deferred close reason must be cleared", 0, state.getDeferredCloseReason().length());

                // Idempotent under repetition (a re-entered deferral must not resurrect a code/reason).
                state.onFatalCloseBlocked(1013, "try again later");
                Assert.assertEquals(resumeClose, state.getSendState());
                Assert.assertEquals(-1, state.getDeferredCloseCode());
                Assert.assertEquals(0, state.getDeferredCloseReason().length());

                // Null reason path through the same branch.
                state.onFatalCloseBlocked(1000, null);
                Assert.assertEquals(resumeClose, state.getSendState());
                Assert.assertEquals(-1, state.getDeferredCloseCode());
                Assert.assertEquals(0, state.getDeferredCloseReason().length());
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnFatalCloseBlockedTransitionTableCoversAllSendStates() throws Exception {
        // Exhaustive transition table for onFatalCloseBlocked across every input sendState. Pins the
        // full routing contract, including the RESUME_CLOSE / RESUME_CLOSE_RESPONSE idempotent branch and
        // the ack/durable-ack collapse-to-*_THEN_CLOSE arms that keep the deferred code/reason for the
        // resume path.
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                final int READY = sendStateConst("SEND_STATE_READY");
                final int RESUME_ACK = sendStateConst("SEND_STATE_RESUME_ACK");
                final int RESUME_ERROR = sendStateConst("SEND_STATE_RESUME_ERROR");
                final int RESUME_ACK_THEN_ERROR = sendStateConst("SEND_STATE_RESUME_ACK_THEN_ERROR");
                final int RESUME_DURABLE_ACK = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK");
                final int RESUME_DURABLE_ACK_THEN_ERROR = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR");
                final int RESUME_CLOSE = sendStateConst("SEND_STATE_RESUME_CLOSE");
                final int RESUME_ACK_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_ACK_THEN_CLOSE");
                final int RESUME_DURABLE_ACK_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE");
                final int RESUME_PONG = sendStateConst("SEND_STATE_RESUME_PONG");
                final int RESUME_DRAIN_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_DRAIN_THEN_CLOSE");
                final int RESUME_CLOSE_RESPONSE = sendStateConst("SEND_STATE_RESUME_CLOSE_RESPONSE");

                // ACK-family inputs collapse to RESUME_ACK_THEN_CLOSE, RETAINING the deferred code/reason.
                for (int in : new int[]{RESUME_ACK, RESUME_ACK_THEN_ERROR, RESUME_ACK_THEN_CLOSE}) {
                    setSendState(state, in);
                    state.onFatalCloseBlocked(1011, "boom");
                    Assert.assertEquals("input=" + in, RESUME_ACK_THEN_CLOSE, state.getSendState());
                    Assert.assertEquals("input=" + in, 1011, state.getDeferredCloseCode());
                    Assert.assertEquals("input=" + in, "boom", state.getDeferredCloseReason().toString());
                }

                // DURABLE-ACK-family inputs collapse to RESUME_DURABLE_ACK_THEN_CLOSE, RETAINING code/reason.
                for (int in : new int[]{RESUME_DURABLE_ACK, RESUME_DURABLE_ACK_THEN_ERROR, RESUME_DURABLE_ACK_THEN_CLOSE}) {
                    setSendState(state, in);
                    state.onFatalCloseBlocked(1012, "later");
                    Assert.assertEquals("input=" + in, RESUME_DURABLE_ACK_THEN_CLOSE, state.getSendState());
                    Assert.assertEquals("input=" + in, 1012, state.getDeferredCloseCode());
                    Assert.assertEquals("input=" + in, "later", state.getDeferredCloseReason().toString());
                }

                // Close-family inputs stay put and CLEAR the redundant code/reason: the parked bytes ARE
                // a CLOSE frame -- a fatal CLOSE (RESUME_CLOSE) or the close response to a client-initiated
                // CLOSE (RESUME_CLOSE_RESPONSE) -- and nothing may follow it (RFC 6455), so the resume path
                // just finishes that flush and disconnects; the just-stored code/reason are redundant.
                for (int in : new int[]{RESUME_CLOSE, RESUME_CLOSE_RESPONSE}) {
                    setSendState(state, in);
                    state.onFatalCloseBlocked(1011, "boom");
                    Assert.assertEquals("input=" + in, in, state.getSendState());
                    Assert.assertEquals("input=" + in, -1, state.getDeferredCloseCode());
                    Assert.assertEquals("input=" + in, 0, state.getDeferredCloseReason().length());
                }

                // All other inputs park behind a non-ack response: drain-then-close, RETAINING code/reason.
                for (int in : new int[]{READY, RESUME_ERROR, RESUME_PONG, RESUME_DRAIN_THEN_CLOSE}) {
                    setSendState(state, in);
                    state.onFatalCloseBlocked(1001, "going away");
                    Assert.assertEquals("input=" + in, RESUME_DRAIN_THEN_CLOSE, state.getSendState());
                    Assert.assertEquals("input=" + in, 1001, state.getDeferredCloseCode());
                    Assert.assertEquals("input=" + in, "going away", state.getDeferredCloseReason().toString());
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOnFatalCloseBlockedFuzz() throws Exception {
        // Property fuzz over onFatalCloseBlocked: for a random input sendState, random close code and
        // random reason (null / empty / non-empty), the method must never throw, must always leave the
        // connection in a terminal close-bearing state, and must obey the retain-vs-clear contract:
        //   CLOSE family   -> stays put (RESUME_CLOSE / RESUME_CLOSE_RESPONSE), deferred code/reason CLEARED
        //   ACK family     -> RESUME_ACK_THEN_CLOSE, code/reason RETAINED
        //   DURABLE family -> RESUME_DURABLE_ACK_THEN_CLOSE, code/reason RETAINED
        //   everything else-> RESUME_DRAIN_THEN_CLOSE, code/reason RETAINED
        assertMemoryLeak(() -> {
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                final int READY = sendStateConst("SEND_STATE_READY");
                final int RESUME_ACK = sendStateConst("SEND_STATE_RESUME_ACK");
                final int RESUME_ERROR = sendStateConst("SEND_STATE_RESUME_ERROR");
                final int RESUME_ACK_THEN_ERROR = sendStateConst("SEND_STATE_RESUME_ACK_THEN_ERROR");
                final int RESUME_DURABLE_ACK = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK");
                final int RESUME_DURABLE_ACK_THEN_ERROR = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK_THEN_ERROR");
                final int RESUME_CLOSE = sendStateConst("SEND_STATE_RESUME_CLOSE");
                final int RESUME_ACK_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_ACK_THEN_CLOSE");
                final int RESUME_DURABLE_ACK_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_DURABLE_ACK_THEN_CLOSE");
                final int RESUME_PONG = sendStateConst("SEND_STATE_RESUME_PONG");
                final int RESUME_DRAIN_THEN_CLOSE = sendStateConst("SEND_STATE_RESUME_DRAIN_THEN_CLOSE");
                final int RESUME_CLOSE_RESPONSE = sendStateConst("SEND_STATE_RESUME_CLOSE_RESPONSE");

                final int[] inputs = {
                        READY, RESUME_ACK, RESUME_ERROR, RESUME_ACK_THEN_ERROR, RESUME_DURABLE_ACK,
                        RESUME_DURABLE_ACK_THEN_ERROR, RESUME_CLOSE, RESUME_ACK_THEN_CLOSE,
                        RESUME_DURABLE_ACK_THEN_CLOSE, RESUME_PONG, RESUME_DRAIN_THEN_CLOSE,
                        RESUME_CLOSE_RESPONSE
                };

                final long seed = System.nanoTime();
                final Rnd rnd = new Rnd(seed, seed ^ 0x9E3779B97F4A7C15L);
                final String msg = "onFatalCloseBlocked fuzz seed=" + seed;
                for (int iter = 0; iter < 50_000; iter++) {
                    final int in = inputs[rnd.nextInt(inputs.length)];
                    final int code = rnd.nextInt();
                    final int reasonKind = rnd.nextInt(3);
                    final String reason = reasonKind == 0 ? null : (reasonKind == 1 ? "" : "r" + rnd.nextInt(1000));

                    setSendState(state, in);
                    state.onFatalCloseBlocked(code, reason);

                    final int out = state.getSendState();
                    if (in == RESUME_ACK || in == RESUME_ACK_THEN_ERROR || in == RESUME_ACK_THEN_CLOSE) {
                        Assert.assertEquals(msg, RESUME_ACK_THEN_CLOSE, out);
                        Assert.assertEquals(msg, code, state.getDeferredCloseCode());
                        assertReason(msg, reason, state.getDeferredCloseReason());
                    } else if (in == RESUME_DURABLE_ACK || in == RESUME_DURABLE_ACK_THEN_ERROR || in == RESUME_DURABLE_ACK_THEN_CLOSE) {
                        Assert.assertEquals(msg, RESUME_DURABLE_ACK_THEN_CLOSE, out);
                        Assert.assertEquals(msg, code, state.getDeferredCloseCode());
                        assertReason(msg, reason, state.getDeferredCloseReason());
                    } else if (in == RESUME_CLOSE || in == RESUME_CLOSE_RESPONSE) {
                        Assert.assertEquals(msg, in, out);
                        Assert.assertEquals(msg, -1, state.getDeferredCloseCode());
                        Assert.assertEquals(msg, 0, state.getDeferredCloseReason().length());
                    } else {
                        Assert.assertEquals(msg, RESUME_DRAIN_THEN_CLOSE, out);
                        Assert.assertEquals(msg, code, state.getDeferredCloseCode());
                        assertReason(msg, reason, state.getDeferredCloseReason());
                    }
                }
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    /**
     * The client-side symbol-dictionary recycle feature closes the connection and
     * re-registers its delta symbol dictionary from id 0 on the reconnect, so that
     * the whole feature works against every 10.x server without a version check.
     * That only holds if the server truly starts each connection with an empty
     * dictionary: {@code deltaStartId == 0} never trips the {@code deltaStartId >
     * size()} gap check regardless of what {@code connectionSymbolDict} already
     * holds (0 is never greater than anything), so a stale dictionary surviving
     * disconnect would NOT surface as an error -- it would silently leave old
     * entries at ids the fresh delta never touched, inflating the dictionary size
     * past the new registration. onDisconnected() must therefore reset
     * {@code connectionSymbolDict} to genuinely empty, and must clear the
     * connection symbol cache too (it maps client symbol ids to interned table
     * symbol ids and would otherwise hand the next connection's writer stale
     * mappings).
     */
    @Test
    public void testOnDisconnectedResetsSymbolDictAndCache() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE qwp_dict_recycle (val SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);

                // First connection registers a fresh delta dict from id 0 and appends rows
                // through it, populating both the dictionary and the connection symbol cache.
                sendSymbolDelta(state, "qwp_dict_recycle", new String[]{"aaa", "bbb"}, -1);
                Assert.assertTrue(state.isOk());
                Assert.assertEquals(2, connectionSymbolDict(state).size());
                Assert.assertEquals(
                        "a delta-mode symbol append must populate the connection symbol cache",
                        1, symbolCacheTableCount(state));

                state.onDisconnected();

                Assert.assertEquals(
                        "connectionSymbolDict must reset to empty on disconnect: the client's "
                                + "reconnect-with-fresh-dictionary recycle relies on every 10.x server "
                                + "starting the next connection with an empty dictionary",
                        0, connectionSymbolDict(state).size());
                Assert.assertEquals(
                        "the connection symbol cache must be cleared on disconnect, or a reused "
                                + "state instance hands the next connection's writer stale "
                                + "clientSymbolId -> tableSymbolId mappings",
                        0, symbolCacheTableCount(state));

                // Second connection reuses the same state instance, as HttpConnectionContext
                // does across reconnects, and registers its own fresh dict from id 0.
                state.of(2, AllowAllSecurityContext.INSTANCE);
                sendSymbolDelta(state, "qwp_dict_recycle", new String[]{"ccc"}, -1);

                Assert.assertEquals(
                        "a post-reconnect deltaStartId==0 registration must be accepted as a pure "
                                + "append, not rejected as a dictionary gap",
                        QwpIngressProcessorState.Status.OK, state.getStatus());
                Assert.assertEquals(
                        "a pure append from id 0 must leave the dictionary sized to exactly the new "
                                + "delta -- a larger size would mean stale entries from the first "
                                + "connection survived the disconnect",
                        1, connectionSymbolDict(state).size());
                Assert.assertEquals("ccc", connectionSymbolDict(state).getQuick(0));
            } finally {
                state.onDisconnected();
                state.close();
            }
        });
    }

    @Test
    public void testOwnCommitAdvancesStructureCheckGate() throws Exception {
        // A connection's own data commit is one sequencer txn with no structure
        // change in it. The gate in applyPendingStructureChanges must move over
        // it, otherwise every message re-runs goActive() for a txn this very
        // connection wrote.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gate_t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(engine, true, true, defaultColumnTypes, PartitionBy.DAY)) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("gate_t"), null, null, 1
                );
                // The miss above does not run the structure check; this hit does and arms the gate.
                Assert.assertSame(tud, cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("gate_t"), null, null, 1
                ));
                long gate = tud.getLastStructureCheckSeqTxn();
                Assert.assertTrue(gate >= 0);
                for (int i = 0; i < 3; i++) {
                    TableWriter.Row row = tud.getWriter().newRow(1_000_000L * (i + 1));
                    row.putLong(1, i);
                    row.append();
                    try {
                        cache.commitAll();
                    } catch (Throwable t) {
                        throw new RuntimeException(t);
                    }
                    // Asserted BEFORE the next lookup: the commit itself must have
                    // moved the gate, so the lookup has nothing to replay.
                    Assert.assertEquals(gate + 1, tud.getLastSeqTxn());
                    Assert.assertEquals("gate must sit on the connection's own commit (iteration " + i + ")",
                            tud.getLastSeqTxn(), tud.getLastStructureCheckSeqTxn());
                    gate = tud.getLastStructureCheckSeqTxn();
                    Assert.assertSame(tud, cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("gate_t"), null, null, 1
                    ));
                }
                // A structure change by someone else is still picked up by the next lookup.
                execute("ALTER TABLE gate_t ADD COLUMN w DOUBLE");
                drainWalQueue();
                WalTableUpdateDetails again = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("gate_t"), null, null, 1
                );
                Assert.assertSame(tud, again);
                Assert.assertTrue(again.getWriter().getMetadata().getColumnIndex("w") >= 0);
                Assert.assertEquals(engine.getTableSequencerAPI().getTxnTracker(tud.getTableToken()).getSeqTxn(),
                        again.getLastStructureCheckSeqTxn());
            }
        });
    }

    private void assertLookupEvictsDistressedWriter(int uncommittedRows) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE distressed (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            try (QwpTudCache cache = new QwpTudCache(
                    engine, true, true, defaultColumnTypes, PartitionBy.DAY)
            ) {
                WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("distressed"), null, null, 1
                );
                Assert.assertNotNull(tud);
                for (int i = 0; i < uncommittedRows; i++) {
                    TableWriter.Row row = tud.getWriter().newRow(1_000_000L + i);
                    row.putInt(1, 100 + i);
                    row.append();
                }
                ((WalWriter) tud.getWriter()).simulatePowerLossDropPending();

                try {
                    cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE, new Utf8String("distressed"), null, null, 1
                    );
                    Assert.fail("the lookup must refuse a distressed writer");
                } catch (CairoException e) {
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "WAL writer is distressed, discarding cached table [table=distressed, uncommittedRows="
                                    + uncommittedRows + ']'
                    );
                }
                Assert.assertEquals("distressed entry must be evicted", 0, cache.size());

                WalTableUpdateDetails healed = cache.getTableUpdateDetails(
                        AllowAllSecurityContext.INSTANCE, new Utf8String("distressed"), null, null, 1
                );
                Assert.assertNotNull(healed);
                Assert.assertNotSame(tud, healed);
                TableWriter.Row row = healed.getWriter().newRow(2_000_000L);
                row.putInt(1, 7);
                row.append();
                try {
                    cache.commitAll((_, _, _) -> {
                    });
                } catch (Throwable th) {
                    throw new AssertionError(th);
                }
            }
            drainWalQueue();
            assertQuery("SELECT ts, val FROM distressed")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tval
                            1970-01-01T00:00:02.000000Z\t7
                            """);
        });
    }

    /**
     * The batch's table is dropped, or renamed with its name reused, while a batch is
     * pending. Before admission the next frame is cut from the batch; after admission
     * it joins and appends to the old writer. Either way the batch's own commit is
     * refused (dropped table, or the sequencer's token check), nothing of it is
     * committed or reported, and the client replays the batch by name.
     */
    private void assertBatchLostToReplacement(boolean isDrop, boolean isAfterAdmission) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prepared (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                state.setDurableAckEnabled(true);
                prepareLongBlocks(state, 1, "prepared");
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                prepareLongBlocks(state, 1, "prepared");
                if (isAfterAdmission) {
                    // The frame joins and appends to the old writer before the replacement.
                    Assert.assertTrue(state.joinCommitBatch(1));
                    state.clearMessageState();
                }
                execute(isDrop ? "DROP TABLE prepared" : "RENAME TABLE prepared TO prepared_old");
                execute("CREATE TABLE prepared (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                long replacementTxn = engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("prepared"));
                if (!isAfterAdmission) {
                    Assert.assertFalse(state.joinCommitBatch(1));
                    Assert.assertTrue(state.isOk());
                }
                Assert.assertFalse(state.commitBatch());
                Assert.assertFalse(state.isOk());
                Assert.assertEquals(0, state.getCommitBatchFailureSequence());
                Assert.assertEquals(0, state.getPendingAckSeqTxns().size());
                Assert.assertEquals(-1, state.getHighestProcessedSequence());
                state.abandonCommitBatch();
                Assert.assertTrue(state.hasUnresolvedSequence());
                state.clear();
                state.onDisconnected();
                Assert.assertEquals(replacementTxn, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("prepared")));
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM prepared").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            if (!isDrop) {
                assertQuery("SELECT count() FROM prepared_old").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            }
        });
    }

    // Feeds frameCount frames that cycle through the given messages, each joining the
    // commit batch, and commits the batch every 300 frames, like a receive pass would.
    // Under the ADAPTIVE commit mode every table commit fdatasyncs, so the number of
    // commits, not of frames, sets the test's duration.
    private static long ingestInterleaved(
            QwpIngressProcessorState state,
            long[] messages,
            int[] messageSizes,
            long seq,
            int frameCount
    ) {
        for (int i = 0; i < frameCount; i++, seq++) {
            final int t = i % messages.length;
            state.addData(messages[t], messages[t] + messageSizes[t]);
            state.prepareMessage();
            Assert.assertTrue(state.joinCommitBatch(seq));
            state.clearMessageState();
            if ((i + 1) % 300 == 0) {
                Assert.assertTrue(state.commitBatch());
            }
        }
        return seq;
    }

    // Collects garbage until no referent is reachable, then asserts that none is. A full
    // collection, which System.gc() runs under the suite's ParallelGC, clears the weak
    // reference of every unreachable object; the retries cover a request the JVM skipped.
    private static void assertUnreachable(String what, ObjList<WeakReference<Object>> refs) {
        int reachableCount = refs.size();
        for (int attempt = 0; attempt < 20 && reachableCount > 0; attempt++) {
            System.gc();
            reachableCount = 0;
            for (int i = 0, n = refs.size(); i < n; i++) {
                if (refs.getQuick(i).get() != null) {
                    reachableCount++;
                }
            }
        }
        Assert.assertEquals(what, 0, reachableCount);
    }

    // Opens an entry for each table, then frees them all with reset() or the distressed
    // clear(). When the writer close fails, each table first commits a row through its
    // entry and is dropped, so that the free closes the writer, and msync fails during the
    // free. Returns weak references to the freed entries, and to their writers when the
    // close fails, and nothing else: no frame of the caller keeps them.
    private static ObjList<WeakReference<Object>> openAndFreeAll(
            String row,
            QwpTudCache cache,
            String prefix,
            int tableCount,
            boolean isDistressedClear,
            boolean isWriterCloseFailing,
            AtomicBoolean isMsyncFailing,
            AtomicInteger failedMsyncCount
    ) throws SqlException {
        final ObjList<WalTableUpdateDetails> tuds = new ObjList<>();
        final ObjList<WeakReference<Object>> refs = new ObjList<>();
        for (int t = 0; t < tableCount; t++) {
            final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                    AllowAllSecurityContext.INSTANCE, new Utf8String(prefix + t), null, null, 1_000);
            Assert.assertNotNull(row, tud);
            tuds.add(tud);
            refs.add(new WeakReference<>(tud));
            if (isWriterCloseFailing) {
                refs.add(new WeakReference<>(tud.getWriter()));
                appendRow(tud);
                tud.getWriter().commit();
            }
        }
        Assert.assertEquals(row, tableCount, cache.size());
        if (isWriterCloseFailing) {
            drainWalQueue();
            for (int t = 0; t < tableCount; t++) {
                execute("DROP TABLE " + prefix + t);
            }
            drainWalQueue();
            failedMsyncCount.set(0);
            isMsyncFailing.set(true);
        }
        try {
            if (isDistressedClear) {
                cache.setDistressed();
                cache.clear();
            } else {
                cache.reset();
            }
        } finally {
            isMsyncFailing.set(false);
        }
        Assert.assertEquals(row, 0, cache.size());
        for (int t = 0; t < tableCount; t++) {
            Assert.assertNull(row, cache.getCachedTableUpdateDetails(new Utf8String(prefix + t)));
        }
        if (isWriterCloseFailing) {
            Assert.assertTrue(row + ": the writer close must fail", failedMsyncCount.get() > 0);
            for (int t = 0; t < tableCount; t++) {
                // closeNoLock() keeps the writer when closing it throws.
                Assert.assertNotNull(row + ": the writer close of " + prefix + t + " must fail", tuds.getQuick(t).getWriter());
            }
        }
        return refs;
    }

    // Asserts that th is the failure that the test's files facade throws from msync.
    private static void assertMsyncFailure(String what, Throwable th) {
        if (!(th instanceof CairoException msyncFailure)) {
            throw new AssertionError(what + ": the msync failure must reach the caller", th);
        }
        Assert.assertEquals(what, 5, msyncFailure.getErrno());
        TestUtils.assertEquals("could not msync", msyncFailure.getFlyweightMessage());
    }

    // Buffers one row, v = 1, in the table's writer.
    private static void appendRow(WalTableUpdateDetails tud) {
        final TableWriter.Row row = tud.getWriter().newRow(1_000_000L);
        row.putLong(0, 1);
        row.append();
    }

    // Decodes a one-row block of table [val LONG, ts] (plus extraColumn LONG when not
    // null) and, when isAppend, appends it to tud. Returns the block's schema.
    private static ObjList<QwpColumnDef> appendOneRow(
            QwpStreamingDecoder decoder,
            QwpWalAppender appender,
            WalTableUpdateDetails tud,
            String tableName,
            String extraColumn,
            boolean isAppend
    ) throws Exception {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(1);
            if (extraColumn != null) {
                table.getOrCreateColumn(extraColumn, QwpConstants.TYPE_LONG, false).addLong(2);
            }
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
            table.nextRow();
            final int length = encoder.encode(table);
            final QwpMessageCursor message = decoder.decode(encoder.getBuffer().getBufferPtr(), length);
            final QwpTableBlockCursor block = message.nextTable();
            if (isAppend) {
                appender.appendToWalStreaming(AllowAllSecurityContext.INSTANCE, block, tud);
            }
            return block.getSchema();
        }
    }

    // A view block joined the commit batch while the view had REFRESH LIMIT. SET REFRESH LIMIT 0 applies and a new SET
    // REFRESH LIMIT waits in the view's WAL before the batch commits: the view's commit refuses the block with a write
    // error, which the client retries, since the WAL apply gives the view the limit back without user action.
    private void assertCommitBatchRefusesViewWhoseLimitIsPendingAfterJoin(String expectedError) throws Exception {
        assertMemoryLeak(() -> {
            createBackfillableView();
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final long viewSeqTxn;
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareViewFrame(state, null, parseFloorPartialTimestamp("2024-09-10T08:00"));
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("v")));
                viewSeqTxn = seqTxn("v");
                Assert.assertFalse(state.commitBatch());
                Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                TestUtils.assertEquals(expectedError, state.getErrorText());
                Assert.assertEquals(0, state.getCommitBatchFailureSequence());
                state.abandonCommitBatch();
                state.clear();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertViewRowsUnchanged();
        });
    }

    // A frozen-zone view block joins the batch; ALTER ... SET REFRESH LIMIT 0 then applies before the batch commits.
    // The view's commit refuses it with the backfill gate's message, as a terminal SCHEMA_MISMATCH rather than a
    // retriable write error, so no replay commits the frames before it again.
    private void assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoin(String expectedError) throws Exception {
        assertMemoryLeak(() -> {
            createBackfillableView();
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final long viewSeqTxn;
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareViewFrame(state, null, parseFloorPartialTimestamp("2024-09-10T08:00"));
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
                drainWalAndMatViewQueues();
                Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("v")));
                viewSeqTxn = seqTxn("v");
                Assert.assertFalse(state.commitBatch());
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                TestUtils.assertEquals(expectedError, state.getErrorText());
                Assert.assertEquals(0, state.getCommitBatchFailureSequence());
                state.abandonCommitBatch();
                state.clear();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertViewRowsUnchanged();
        });
    }

    // As assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoin(), with a view block of Files.PAGE_SIZE / 16 + 1 rows,
    // whose 16-byte WAL timestamps span two WAL append pages of Files.PAGE_SIZE, and the rollback of the refused
    // transaction failing: the files facade fails the mmap that remaps its first page. The batch gets the same answer, and
    // its error line, which batchErrorLine starts, carries the fault as suppressed on the refusal; the WAL writer logs
    // the fault, which distressed it, as a critical line with its stack trace.
    private void assertCommitBatchRefusesViewWhoseLimitWasRemovedAfterJoinRollbackFault(String expectedError, String batchErrorLine) throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        assertMemoryLeak(ff, () -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            LineHttpProcessorConfiguration config = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final long viewSeqTxn;
            final int walId;
            final LogCapture capture = new LogCapture();
            try {
                try (QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, config)) {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    final long[] viewTimestamps = new long[(int) (Files.PAGE_SIZE / 16 + 1)];
                    final long frozenLo = parseFloorPartialTimestamp("2024-09-10T08:00");
                    for (int i = 0; i < viewTimestamps.length; i++) {
                        viewTimestamps[i] = frozenLo + i;
                    }
                    prepareViewFrame(state, null, viewTimestamps);
                    Assert.assertTrue(state.joinCommitBatch(0));
                    state.clearMessageState();
                    final WalWriter viewWriter = state.getCommitBatchWriter(0);
                    Assert.assertEquals(viewTimestamps.length, viewWriter.getUncommittedRowCount());
                    walId = viewWriter.getWalId();
                    // the view's own validator, which arms the files facade to fail the thread's next mmap when it refuses
                    final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
                    viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                        try {
                            validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                        } catch (CairoException e) {
                            ff.faultThread = Thread.currentThread();
                            throw e;
                        }
                    });
                    execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
                    drainWalAndMatViewQueues();
                    Assert.assertFalse(engine.isBackfillableMatView(viewToken));
                    viewSeqTxn = seqTxn("v");
                    capture.start();
                    Assert.assertFalse(state.commitBatch());
                    Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                    TestUtils.assertEquals(expectedError, state.getErrorText());
                    Assert.assertEquals(0, state.getCommitBatchFailureSequence());
                    Assert.assertEquals(1, ff.faultCount.get());
                    Assert.assertTrue(viewWriter.isDistressed());
                    state.abandonCommitBatch();
                    state.clear();
                }
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE("Z C i\\.q\\.c\\.w\\.WalWriter "));
                final String criticalLineRegex = "Z C i\\.q\\.c\\.w\\.WalWriter could not roll back the refused transaction, WAL writer will be closed \\[table=v~\\d+, walId="
                        + walId + ", ex=" + MMAP_FAULT_REGEX + "\\r?\\n(\\tat [^\\n]*\\n)+]\\r?\\n";
                Assert.assertEquals(criticalLineRegex, 1, capture.countLoggedRE(criticalLineRegex));
                final String batchErrorLineRegex = "Z E i\\.q\\.c\\.q\\.s\\.QwpIngressProcessorState \\[1] " + batchErrorLine + " \\[table=v~\\d+, firstSeq=0]: "
                        + Pattern.quote("io.questdb.cairo.CairoException: [-1] cannot modify materialized view [view=v]")
                        + "\\r?\\n(\\tat [^\\n]*\\n)+\\tSuppressed: " + MMAP_FAULT_REGEX + "\\r?\\n";
                Assert.assertEquals(batchErrorLineRegex, 1, capture.countLoggedRE(batchErrorLineRegex));
            } finally {
                capture.stop();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertViewRowsUnchanged();
        });
    }

    // Renames table round_trip away and back, the first rename ahead of the second lookup when isFirstRenameBeforeLookup,
    // and appends a block that adds a column through the entry that lookup served: the row lands in round_trip.
    private void assertRenameRoundTripKeepsColumnAddRows(boolean isFirstRenameBeforeLookup) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE round_trip (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (
                    QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
                    QwpWalAppender appender = new QwpWalAppender(true, 127, 50);
                    QwpStreamingDecoder decoder = new QwpStreamingDecoder()
            ) {
                decoder.setSchemaCache(cache);
                final Utf8String tableName = new Utf8String("round_trip");
                // the first lookup caches the table's entry
                Assert.assertNotNull(cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, tableName, null, null, 1));
                if (isFirstRenameBeforeLookup) {
                    execute("RENAME TABLE round_trip TO round_trip_tmp");
                }
                final WalTableUpdateDetails tud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, tableName, null, null, 1);
                Assert.assertNotNull(tud);
                Assert.assertEquals(isFirstRenameBeforeLookup, tud.isRenamedAtLookup());
                if (!isFirstRenameBeforeLookup) {
                    execute("RENAME TABLE round_trip TO round_trip_tmp");
                }
                execute("RENAME TABLE round_trip_tmp TO round_trip");

                appendOneRow(decoder, appender, tud, "round_trip", "extra", true);
                Assert.assertEquals(1, tud.getWriter().getUncommittedRowCount());
                tud.commit(false);
            }
            drainWalQueue();
            assertQuery("SELECT * FROM round_trip").noLeakCheck().timestamp("ts").expectSize().returns("""
                    val\tts\textra
                    1\t1970-01-01T00:00:01.000000Z\t2
                    """);
        });
    }

    private void assertViewRowsUnchanged() throws Exception {
        assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                price\tts
                1.0\t2024-09-10T09:00:00.000000Z
                2.0\t2024-09-10T12:00:00.000000Z
                """);
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets with REFRESH LIMIT
    // 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00. A plain WAL table t takes other rows.
    private static void createBackfillableView() throws Exception {
        execute("CREATE TABLE base_price (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES (1.0, '2024-09-10T09:10'), (2.0, '2024-09-10T12:00')");
        execute("CREATE MATERIALIZED VIEW v AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        execute("CREATE TABLE t (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalAndMatViewQueues();
        Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
    }

    @Test
    public void testMatViewCapCommitThenEvictionKeepsUnackedFlag() throws Exception {
        // When a view commits at the cap inside QwpWalAppender and is evicted before reportCommittedTxn runs,
        // onEntryRemoved latches the unacked-mat-view-commit flag so a subsequent managed-zone refusal on another
        // view still escalates to terminal SCHEMA_MISMATCH.
        assertMemoryLeak(() -> {
            createBackfillableView();
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v2 SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final LineHttpProcessorConfiguration capConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                @Override
                public long getQwpMaxUncommittedRows() {
                    return 2;
                }
            };
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(4096, 4096, engine, capConfig)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareNamedViewFrame(state, "v", frozenTs, frozenTs + 1_000_000L, frozenTs + 2_000_000L);
                state.processPreparedMessage();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.clearMessageState();

                // Drop and recreate v so the next lookup evicts v's cached TUD before reportCommittedTxn runs.
                execute("DROP MATERIALIZED VIEW v");
                execute("CREATE MATERIALIZED VIEW v AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                drainWalAndMatViewQueues();

                prepareTwoNamedViewsFrame(state, "v", frozenTs, "v2", parseFloorPartialTimestamp("2024-09-10T12:45"));
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                state.clear();
            }
        });
    }

    @Test
    public void testMatViewCommitBatchNonOverlappingRemainsRetriable() throws Exception {
        // Under nosync (no prepare phase), commitBatchEntriesUnderFence commits entry 0 (v) before validating
        // entry 1 (v2). Because v only received rows in frame 0 and v2 fails with managedZoneRefusal in frame 1,
        // onCommitBatchFailed advances the cumulative ack watermark to 0, covering v's committed rows. Frame 1's
        // refusal therefore stays retriable NOT_ACCEPTING_WRITES.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            createBackfillableView();
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v2 SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final TableToken v2Token = engine.verifyTableName("v2");
            final LineHttpProcessorConfiguration config =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(4096, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareNamedViewFrame(state, "v", frozenTs);
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                prepareNamedViewFrame(state, "v2", frozenTs);
                Assert.assertTrue(state.joinCommitBatch(1));
                state.clearMessageState();

                final WalWriter v2Writer = state.getCommitBatchWriter(1);
                v2Writer.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v2]");
                });
                try {
                    Assert.assertFalse(state.commitBatch());
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                    Assert.assertEquals(0, state.getHighestProcessedSequence());
                    Assert.assertEquals(1, state.getCommitBatchFailureSequence());
                } finally {
                    v2Writer.setPreCommitValidator(new MatViewBackfillValidator(engine, v2Token));
                    state.abandonCommitBatch();
                    state.clear();
                }
            }
        });
    }

    @Test
    public void testMatViewCommitBatchOverlappingBecomesTerminal() throws Exception {
        // Under nosync (no prepare phase), commitBatchEntriesUnderFence commits entry 0 (v) before validating
        // entry 1 (v2). Because v received rows in both frame 0 and frame 1 and v2 fails with managedZoneRefusal
        // in frame 1, v's frame-1 rows are already committed above the ack watermark (0). Frame 1's refusal must
        // escalate to terminal SCHEMA_MISMATCH so the client does not replay frame 1 and duplicate v's rows.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            createBackfillableView();
            execute("CREATE MATERIALIZED VIEW v2 AS (SELECT last(price) price, ts FROM base_price SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v2 SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final TableToken v2Token = engine.verifyTableName("v2");
            final LineHttpProcessorConfiguration config =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(4096, 4096, engine, config)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                prepareNamedViewFrame(state, "v", frozenTs);
                Assert.assertTrue(state.joinCommitBatch(0));
                state.clearMessageState();

                prepareTwoNamedViewsFrame(state, "v", frozenTs + 1_000_000L, "v2", frozenTs);
                Assert.assertTrue(state.joinCommitBatch(1));
                state.clearMessageState();

                final WalWriter v2Writer = state.getCommitBatchWriter(1);
                v2Writer.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v2]");
                });
                try {
                    Assert.assertFalse(state.commitBatch());
                    Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                    Assert.assertEquals(0, state.getHighestProcessedSequence());
                    Assert.assertEquals(1, state.getCommitBatchFailureSequence());
                } finally {
                    v2Writer.setPreCommitValidator(new MatViewBackfillValidator(engine, v2Token));
                    state.abandonCommitBatch();
                    state.clear();
                }
            }
        });
    }

    @Test
    public void testMatViewRowlessDeferredFrameKeepsCommittedViewRowsUnacked() throws Exception {
        // When a rowless deferred frame clamps setHighestProcessedSequence below a cap-committed view frame,
        // the unacked-mat-view-commit flag must stay set so a later managed-zone refusal is terminal SCHEMA_MISMATCH.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final LineHttpProcessorConfiguration capConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
                @Override
                public long getQwpMaxUncommittedRows() {
                    return 2;
                }
            };
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T01:00");
            try (QwpIngressProcessorState state = new QwpIngressProcessorState(4096, 4096, engine, capConfig)) {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                // Frame 0: rowless deferred frame clamps the cumulative watermark at -1.
                state.markRowlessDeferredSequence(0);

                // Frame 1: view rows commit at cap (3 >= 2).
                prepareNamedViewFrame(state, "v", frozenTs, frozenTs + 1_000_000L, frozenTs + 2_000_000L);
                state.processPreparedMessage();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                state.commitIfMaxUncommittedRowsReached();
                Assert.assertTrue(state.getErrorText(), state.isOk());
                Assert.assertTrue(state.refreshDeferredAckCoverage());
                // Clamped by firstRowlessDeferredSequence=0; does not cover frame 1.
                state.setHighestProcessedSequence(1);
                Assert.assertEquals(-1, state.getHighestProcessedSequence());
                state.clearMessageState();

                // Frame 2: managed-zone refusal must be terminal SCHEMA_MISMATCH.
                prepareNamedViewFrame(state, "v", parseFloorPartialTimestamp("2024-09-10T12:45"));
                state.processPreparedMessage();
                Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                state.clear();
            }
        });
    }

    private static void prepareNamedViewFrame(QwpIngressProcessorState state, String viewName, long... viewTimestamps) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(1, new GlobalSymbolDictionary(), -1, -1);
            try (QwpTableBuffer view = new QwpTableBuffer(viewName)) {
                final QwpTableBuffer.ColumnBuffer price = view.getOrCreateColumn("price", QwpConstants.TYPE_DOUBLE, false);
                final QwpTableBuffer.ColumnBuffer timestamp = view.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                for (long viewTimestamp : viewTimestamps) {
                    price.addDouble(5.0);
                    timestamp.addLong(viewTimestamp);
                    view.nextRow();
                }
                encoder.addTable(view);
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    private static void prepareTwoNamedViewsFrame(
            QwpIngressProcessorState state,
            String firstViewName,
            long firstTs,
            String secondViewName,
            long secondTs
    ) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(2, new GlobalSymbolDictionary(), -1, -1);
            try (QwpTableBuffer v1 = new QwpTableBuffer(firstViewName)) {
                v1.getOrCreateColumn("price", QwpConstants.TYPE_DOUBLE, false).addDouble(5.0);
                v1.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(firstTs);
                v1.nextRow();
                encoder.addTable(v1);
            }
            try (QwpTableBuffer v2 = new QwpTableBuffer(secondViewName)) {
                v2.getOrCreateColumn("price", QwpConstants.TYPE_DOUBLE, false).addDouble(6.0);
                v2.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(secondTs);
                v2.nextRow();
                encoder.addTable(v2);
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    // Prepares a frame with a block of the plain table, when named, of one row, then a block of view v with one row
    // per timestamp.
    private static void prepareViewFrame(QwpIngressProcessorState state, String plainTableName, long... viewTimestamps) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(plainTableName != null ? 2 : 1, new GlobalSymbolDictionary(), -1, -1);
            if (plainTableName != null) {
                try (QwpTableBuffer table = new QwpTableBuffer(plainTableName)) {
                    table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(1);
                    table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                    table.nextRow();
                    encoder.addTable(table);
                }
            }
            try (QwpTableBuffer view = new QwpTableBuffer("v")) {
                final QwpTableBuffer.ColumnBuffer price = view.getOrCreateColumn("price", QwpConstants.TYPE_DOUBLE, false);
                final QwpTableBuffer.ColumnBuffer timestamp = view.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                for (long viewTimestamp : viewTimestamps) {
                    price.addDouble(5.0);
                    timestamp.addLong(viewTimestamp);
                    view.nextRow();
                }
                encoder.addTable(view);
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    // Prepares a frame with a one-row block of plain table t, then a one-row block of view v without the designated
    // timestamp column, whose row takes the server's time.
    private static void prepareViewFrameWithoutTimestamp(QwpIngressProcessorState state) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(2, new GlobalSymbolDictionary(), -1, -1);
            try (QwpTableBuffer table = new QwpTableBuffer("t")) {
                table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(1);
                table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
                table.nextRow();
                encoder.addTable(table);
            }
            try (QwpTableBuffer view = new QwpTableBuffer("v")) {
                view.getOrCreateColumn("price", QwpConstants.TYPE_DOUBLE, false).addDouble(5.0);
                view.nextRow();
                encoder.addTable(view);
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    private static long seqTxn(String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    private static void prepareEvolvedBlock(QwpIngressProcessorState state, String name) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(name)) {
            table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(7);
            table.getOrCreateColumn("extra", QwpConstants.TYPE_LONG, false).addLong(8);
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(2_000_000L);
            table.nextRow();
            int length = encoder.encode(table);
            long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    private static void prepareArrayBlock(
            QwpIngressProcessorState state,
            Consumer<QwpTableBuffer.ColumnBuffer> addValue,
            long timestampMicros
    ) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer("arrays")) {
            addValue.accept(table.getOrCreateColumn("arr", QwpConstants.TYPE_DOUBLE_ARRAY, true));
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(timestampMicros);
            table.nextRow();
            int length = encoder.encode(table);
            long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    private static void prepareDecimalBlock(
            QwpIngressProcessorState state,
            String tableName,
            String columnName,
            byte typeCode,
            int scale,
            int wireScale,
            long timestampMicros
    ) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(timestampMicros);
            final QwpTableBuffer.ColumnBuffer column = table.getOrCreateColumn(columnName, typeCode, false);
            switch (typeCode) {
                case QwpConstants.TYPE_DECIMAL64 -> column.addDecimal64(Decimal64.fromLong(123, scale));
                case QwpConstants.TYPE_DECIMAL128 -> column.addDecimal128(Decimal128.fromLong(123, scale));
                default -> column.addDecimal256(Decimal256.fromLong(123, scale));
            }
            table.nextRow();
            int length = encoder.encode(table);
            long address = encoder.getBuffer().getBufferPtr();
            // the decimal column comes last: [scale][value]
            long scaleAddress = address + length - QwpConstants.getFixedTypeSize(typeCode) - 1;
            Assert.assertEquals(scale, Unsafe.getByte(scaleAddress));
            Unsafe.putByte(scaleAddress, (byte) wireScale);
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    // Buffers one frame with a block of rows of each named table, whose flags byte also
    // carries flags. Prepares nothing.
    private static void addLongRows(QwpIngressProcessorState state, byte flags, int rows, String... names) {
        final int[] rowsPerTable = new int[names.length];
        Arrays.fill(rowsPerTable, rows);
        addLongRowsPerTable(state, flags, names, rowsPerTable);
    }

    private static void addLongRowsPerTable(QwpIngressProcessorState state, byte flags, String[] names, int[] rowsPerTable) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(names.length, new GlobalSymbolDictionary(), -1, -1);
            for (int i = 0; i < names.length; i++) {
                try (QwpTableBuffer table = new QwpTableBuffer(names[i])) {
                    var value = table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false);
                    var timestamp = table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                    for (int row = 0; row < rowsPerTable[i]; row++) {
                        value.addLong(row);
                        timestamp.addLong(1_000_000L + row);
                        table.nextRow();
                    }
                    encoder.addTable(table);
                }
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            final long flagsAddress = address + QwpConstants.HEADER_OFFSET_FLAGS;
            Unsafe.putByte(flagsAddress, (byte) (Unsafe.getByte(flagsAddress) | flags));
            state.addData(address, address + length);
        }
    }

    // Drives a frame without FLAG_DEFER_COMMIT that carries FLAG_STRICT and rows rows of
    // each named table, none when rows is 0, in the order handleBinaryMessage uses: the
    // frame joins the commit batch if it can, which then commits, and otherwise goes the
    // normal path. Returns whether the frame succeeded; leaves a failed one's state as is.
    private static boolean processCommitFrame(QwpIngressProcessorState state, long seq, int rows, String... names) {
        if (rows == 0) {
            addLongRowsPerTable(state, QwpConstants.FLAG_STRICT, new String[0], new int[0]);
        } else {
            addLongRows(state, QwpConstants.FLAG_STRICT, rows, names);
        }
        state.prepareMessage();
        if (state.joinCommitBatch(seq)) {
            state.clearMessageState();
            return state.commitBatch();
        }
        if (!state.isOk()) {
            return false;
        }
        state.processPreparedMessage();
        if (state.isOk()) {
            state.commit();
        }
        if (!state.isOk()) {
            return false;
        }
        state.clear();
        return true;
    }

    // Drives a FLAG_DEFER_COMMIT frame of rows rows of each named table through the state
    // as handleBinaryMessage does. Returns whether it succeeded; leaves a failed frame's
    // state as is, for the caller to inspect and clear().
    private static boolean processDeferredFrame(QwpIngressProcessorState state, byte flags, int rows, String... names) {
        addLongRows(state, flags, rows, names);
        Assert.assertTrue(state.isDeferCommit());
        state.processMessage();
        if (state.isOk()) {
            state.commitIfMaxUncommittedRowsReached();
        }
        if (!state.isOk()) {
            return false;
        }
        state.clearMessageState();
        return true;
    }

    private static String strictCapError(String table, long rows, long maxRows) {
        return "strict transaction too large [table=" + table + ", rows=" + rows + ", maxUncommittedRows=" + maxRows
                + "]; the server commits a table on its own once qwp.max.uncommitted.rows of its rows are uncommitted, "
                + "which would split the transaction, so it discarded the transaction's uncommitted rows instead. "
                + "Raise qwp.max.uncommitted.rows on the server";
    }

    private static void prepareLongBlocks(QwpIngressProcessorState state, int rows, String... names) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(names.length, new GlobalSymbolDictionary(), -1, -1);
            for (String name : names) {
                try (QwpTableBuffer table = new QwpTableBuffer(name)) {
                    var value = table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false);
                    var timestamp = table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                    for (int row = 0; row < rows; row++) {
                        value.addLong(row);
                        timestamp.addLong(1_000_000L + row);
                        table.nextRow();
                    }
                    encoder.addTable(table);
                }
            }
            int length = encoder.finishMessage();
            long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    // Prepares a frame with one block of table s: s SYMBOL, in delta-dictionary mode, and val
    // LONG. It ships the dictionary's entries above confirmedMaxId. Asserts nothing.
    private static void prepareSymbolBlock(QwpIngressProcessorState state, GlobalSymbolDictionary dict, int confirmedMaxId, String symbol) {
        final int symbolId = dict.getOrAddSymbol(symbol);
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer("s")) {
            table.getOrCreateColumn("s", QwpConstants.TYPE_SYMBOL, false).addSymbolWithGlobalId(symbol, symbolId);
            table.getOrCreateColumn("val", QwpConstants.TYPE_LONG, false).addLong(1);
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
            table.nextRow();
            encoder.beginMessage(1, dict, confirmedMaxId, dict.size() - 1);
            encoder.addTable(table);
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
    }

    // Prepares a frame with one block per (table, value) pair: val written as a VARCHAR,
    // which the table's LONG column parses, in one row, or no row when the value is null.
    private static void prepareVarcharBlocks(QwpIngressProcessorState state, String... tableValuePairs) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            encoder.beginMessage(tableValuePairs.length / 2, new GlobalSymbolDictionary(), -1, -1);
            for (int i = 0; i < tableValuePairs.length; i += 2) {
                try (QwpTableBuffer table = new QwpTableBuffer(tableValuePairs[i])) {
                    final QwpTableBuffer.ColumnBuffer value = table.getOrCreateColumn("val", QwpConstants.TYPE_VARCHAR, false);
                    final QwpTableBuffer.ColumnBuffer timestamp = table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                    if (tableValuePairs[i + 1] != null) {
                        value.addString(tableValuePairs[i + 1]);
                        timestamp.addLong(1_000_000L);
                        table.nextRow();
                    }
                    encoder.addTable(table);
                }
            }
            final int length = encoder.finishMessage();
            final long address = encoder.getBuffer().getBufferPtr();
            state.addData(address, address + length);
        }
        state.prepareMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
    }

    private static void assertReason(String msg, String expected, CharSequence actual) {
        if (expected == null || expected.isEmpty()) {
            Assert.assertEquals(msg, 0, actual.length());
        } else {
            Assert.assertEquals(msg, expected, actual.toString());
        }
    }

    private void assertMalformedUtf8DeltaSymbolReturnsParseError(byte[] symbol, String expectedSeq) throws Exception {
        assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            capture.start();
            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                // delta start 0, one symbol, its length, its bytes
                final byte[] payload = new byte[3 + symbol.length];
                payload[1] = 1;
                payload[2] = (byte) symbol.length;
                System.arraycopy(symbol, 0, payload, 3, symbol.length);
                byte[] message = wrapQwpPayload(payload, QwpConstants.FLAG_DELTA_SYMBOL_DICT);
                message[6] = 0; // tableCount=0; the payload contains only the delta dictionary
                addNativeData(state, message);
                state.processMessage();

                final String error = "cannot convert invalid UTF-8 sequence to UTF-16 [seq=" + expectedSeq + ']';
                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                TestUtils.assertEquals(error, state.getErrorText());
                capture.drain();
                capture.assertLogged("] QWP v1 parse error: " + error);
            } finally {
                state.onDisconnected();
                state.close();
                capture.stop();
            }
        });
    }

    private void assertMalformedUtf8ColumnReturnsParseError(
            String tableName,
            String targetColumnType,
            byte qwpColumnType
    ) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE " + tableName + " (val " + targetColumnType
                    + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
            try {
                state.of(1, AllowAllSecurityContext.INSTANCE);
                try (
                        QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                        QwpTableBuffer tableBuffer = new QwpTableBuffer(tableName)
                ) {
                    QwpTableBuffer.ColumnBuffer valueColumn =
                            tableBuffer.getOrCreateColumn("val", qwpColumnType, false);
                    QwpTableBuffer.ColumnBuffer timestampColumn =
                            tableBuffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
                    if (qwpColumnType == QwpConstants.TYPE_SYMBOL) {
                        valueColumn.addSymbol("ok");
                    } else {
                        valueColumn.addString("ok");
                    }
                    timestampColumn.addLong(1_000_000_000_000L);
                    tableBuffer.nextRow();

                    if (qwpColumnType == QwpConstants.TYPE_SYMBOL) {
                        valueColumn.addSymbol("ab");
                    } else {
                        valueColumn.addString("ab");
                    }
                    timestampColumn.addLong(1_000_000_000_001L);
                    tableBuffer.nextRow();

                    int messageSize = encoder.encode(tableBuffer);
                    QwpBufferWriter buffer = encoder.getBuffer();
                    long messageAddress = buffer.getBufferPtr();
                    corruptQwpUtf8Value(messageAddress, messageSize, qwpColumnType);
                    state.addData(messageAddress, messageAddress + messageSize);
                    state.processMessage();
                }

                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
                Assert.assertTrue(state.getErrorText().contains("invalid UTF8 in value for"));
                // Commit anything left in the writer so the query below proves the columnar
                // cancellation removed the malformed row, independently of disconnect rollback.
                state.commit();
                Assert.assertEquals(QwpIngressProcessorState.Status.PARSE_ERROR, state.getStatus());
            } finally {
                state.onDisconnected();
                state.close();
            }

            TestUtils.drainWalQueue(engine);
            assertQuery("SELECT * FROM " + tableName)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("val\tts\n");
        });
    }

    private static void corruptQwpUtf8Value(long messageAddress, int messageSize, byte qwpColumnType)
            throws QwpParseException {
        try (QwpStreamingDecoder decoder = new QwpStreamingDecoder()) {
            QwpMessageCursor message = decoder.decode(messageAddress, messageSize);
            Assert.assertTrue(message.hasNextTable());
            QwpTableBlockCursor table = message.nextTable();
            Assert.assertTrue(table.hasNextRow());
            table.nextRow();
            Assert.assertTrue(table.hasNextRow());
            table.nextRow();

            for (int i = 0, n = table.getColumnCount(); i < n; i++) {
                if (table.getColumnDef(i).getTypeCode() == qwpColumnType) {
                    DirectUtf8Sequence value;
                    if (qwpColumnType == QwpConstants.TYPE_SYMBOL) {
                        QwpSymbolColumnCursor cursor = table.getSymbolColumn(i);
                        value = cursor.getSymbolUtf8();
                    } else {
                        QwpStringColumnCursor cursor = table.getStringColumn(i);
                        value = cursor.getUtf8Value();
                    }
                    Assert.assertNotNull(value);
                    Assert.assertTrue(value.size() > 0);
                    Unsafe.putByte(value.ptr() + value.size() - 1, (byte) 0xC3);
                    return;
                }
            }
            Assert.fail("QWP value column not found");
        }
    }

    private static int sendStateConst(String name) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField(name);
        f.setAccessible(true);
        return f.getInt(null);
    }

    private static void setSendState(QwpIngressProcessorState state, int value) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField("sendState");
        f.setAccessible(true);
        f.setInt(state, value);
    }

    private static FakeConsumerTudCache installFakeTudCache(
            QwpIngressProcessorState state, io.questdb.cairo.CairoEngine engine, LineHttpProcessorConfiguration lineConfig
    ) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField("tudCache");
        f.setAccessible(true);
        Misc.free((QwpTudCache) f.get(state));
        FakeConsumerTudCache fake = new FakeConsumerTudCache(engine, lineConfig);
        f.set(state, fake);
        return fake;
    }

    /**
     * A line config whose max-uncommitted-rows cap is overridden, so
     * {@link QwpIngressProcessorState} builds its own TUD cache with that cap --
     * no reflection, and the cache still gets its committed-txn consumer wired.
     * <p>
     * The QWP WAL path takes the cap from the connection, not the table:
     * {@code TableUpdateDetails.getMetaMaxUncommittedRows} falls through to the
     * connection default because {@code metadataService} is null for a
     * multi-writer WAL writer, so {@code WITH maxUncommittedRows} has no effect
     * here. This is what decides whether the appender's force-commit fires.
     */
    private static LineHttpProcessorConfiguration lineConfigWithCap(long maxUncommittedRows) {
        return new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
            @Override
            public long getQwpMaxUncommittedRows() {
                return maxUncommittedRows;
            }
        };
    }

    /**
     * Drives one FLAG_DEFER_COMMIT frame through the state in the order
     * {@code QwpIngressUpgradeProcessor.handleBinaryMessage} uses, and returns
     * the ack decision it would reach. That the processor actually wires this up
     * is covered end-to-end by {@code QwpAckSeqTxnCoverageBlackBoxTest}.
     *
     * @return true if a cumulative OK ack may cover this frame
     */
    private static boolean driveDeferredFrame(QwpIngressProcessorState state, String tableName, int value) {
        addEncodedRow(state, tableName, value, QwpConstants.FLAG_DEFER_COMMIT);
        Assert.assertTrue(state.isDeferCommit());
        state.processMessage();
        Assert.assertTrue(state.getErrorText(), state.isOk());
        state.commitIfMaxUncommittedRowsReached();
        Assert.assertTrue(state.getErrorText(), state.isOk());
        boolean ackable = state.refreshDeferredAckCoverage();
        state.clearMessageState();
        return ackable;
    }

    // tudOf() looks tables up under a table limit of 2.
    private static void assertTooManyTables(QwpTudCache cache, String tableName) {
        try {
            cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, new Utf8String(tableName), null, null, 2);
            Assert.fail("the table limit must refuse " + tableName);
        } catch (CairoException e) {
            TestUtils.assertEquals("too many distinct tables, limit: 2", e.getFlyweightMessage());
        }
    }

    private static WalTableUpdateDetails tudOf(QwpTudCache cache, String tableName) {
        WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                AllowAllSecurityContext.INSTANCE, new Utf8String(tableName), null, null, 2
        );
        Assert.assertNotNull(tud);
        return tud;
    }

    /**
     * Builds a state with one table ({@code tableName}, on-disk dir
     * {@code dirName}) already committed and sitting in the pending
     * durable-ack set, via the same FakeConsumerTudCache + commit() path the
     * other collectDurableProgress tests use. durableAckEnabled is left true
     * (needed for recordCommittedTable to populate pendingDurableDirNames);
     * callers are still expected to (re-)set it and the tier explicitly.
     */
    private static QwpIngressProcessorState newStateWithPendingTable(String tableName, String dirName) throws Exception {
        return newStateWithPendingTable(tableName, dirName, 1L);
    }

    private static QwpIngressProcessorState newStateWithPendingTable(String tableName, String dirName, long seqTxn) throws Exception {
        LineHttpProcessorConfiguration lineConfig =
                new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
        QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
        state.of(1, AllowAllSecurityContext.INSTANCE);
        state.setDurableAckEnabled(true);
        FakeConsumerTudCache fake = installFakeTudCache(state, engine, lineConfig);
        fake.queueCommit(new String[]{tableName}, new String[]{dirName}, new long[]{seqTxn});
        state.setHighestProcessedSequence(0);
        state.commit();
        return state;
    }

    private static void addEncodedRow(QwpIngressProcessorState state, String tableName, int value, byte flags) {
        try (QwpTableBuffer buffer = new QwpTableBuffer(tableName);
             QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
            QwpTableBuffer.ColumnBuffer valueColumn = buffer.getOrCreateColumn("val", QwpConstants.TYPE_INT, false);
            QwpTableBuffer.ColumnBuffer timestampColumn =
                    buffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
            valueColumn.addInt(value);
            timestampColumn.addLong(1_000_000L + value);
            buffer.nextRow();

            int size = encoder.encode(buffer);
            long ptr = encoder.getBuffer().getBufferPtr();
            Unsafe.putByte(ptr + QwpConstants.HEADER_OFFSET_FLAGS, flags);
            state.addData(ptr, ptr + size);
        }
    }

    private static void addNativeData(QwpIngressProcessorState state, byte[] data) {
        long ptr = Unsafe.malloc(data.length, MemoryTag.NATIVE_HTTP_CONN);
        try {
            for (int i = 0; i < data.length; i++) {
                Unsafe.putByte(ptr + i, data[i]);
            }
            state.addData(ptr, ptr + data.length);
        } finally {
            Unsafe.free(ptr, data.length, MemoryTag.NATIVE_HTTP_CONN);
        }
    }

    @SuppressWarnings("unchecked")
    private static int getCacheSize(QwpTudCache cache) throws Exception {
        Field field = QwpTudCache.class.getDeclaredField("tableUpdateDetails");
        field.setAccessible(true);
        return ((LowerCaseUtf8SequenceObjHashMap<WalTableUpdateDetails>) field.get(cache)).size();
    }

    @SuppressWarnings("unchecked")
    private static WalTableUpdateDetails getCachedTud(QwpTudCache cache, String tableName) throws Exception {
        Field field = QwpTudCache.class.getDeclaredField("tableUpdateDetails");
        field.setAccessible(true);
        return ((LowerCaseUtf8SequenceObjHashMap<WalTableUpdateDetails>) field.get(cache)).get(new Utf8String(tableName));
    }

    private static @NotNull QwpTableBlockCursor getQwpTableBlockCursor(long addr) throws QwpParseException {
        final QwpArrayColumnCursor arrayCursor = new QwpArrayColumnCursor();
        arrayCursor.of(addr, 2, 1, QwpConstants.TYPE_DOUBLE_ARRAY);

        return new QwpTableBlockCursor() {
            @Override
            public QwpArrayColumnCursor getArrayColumn(int index) {
                return arrayCursor;
            }

            @Override
            public int getRowCount() {
                return 1;
            }
        };
    }

    private static void replaceWriterWithFailingClose(WalTableUpdateDetails tud) throws Exception {
        Field writerField = TableUpdateDetails.class.getDeclaredField("writerAPI");
        writerField.setAccessible(true);

        // Free the real writer to avoid native memory leaks.
        Misc.free((TableWriterAPI) writerField.get(tud));

        writerField.set(tud, Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (_, method, _) -> {
                    if ("close".equals(method.getName())) {
                        // Simulates the evicted writer's close() rolling back
                        // its buffered rows and hitting ENOSPC/EIO on the
                        // real file IO.
                        throw CairoException.critical(5).put("simulated close failure");
                    }
                    throw new UnsupportedOperationException(method.getName());
                }
        ));
    }

    private static void replaceWriterWithFailingCloseWalWriter(WalTableUpdateDetails tud) throws Exception {
        // A REAL WalWriter subclass, not a TableWriterAPI proxy: evictStaleTud
        // only attempts salvage when tud.getWriter() instanceof WalWriter, so no
        // proxy reaches the salvage arm at all. Unlike
        // replaceWriterWithFailingCommitWalWriter, nothing about the commit is
        // faked -- the caller installs this writer BEFORE buffering its row, so
        // the row lives here and the salvage commits it for real. Only the close
        // that follows the salvage fails.
        TableToken token = tud.getTableToken();
        Field writerField = TableUpdateDetails.class.getDeclaredField("writerAPI");
        writerField.setAccessible(true);

        // Free the real writer to avoid native memory leaks.
        Misc.free((TableWriterAPI) writerField.get(tud));

        writerField.set(tud, new WalWriter(
                engine.getConfiguration(),
                token,
                engine.getTableSequencerAPI(),
                engine.getDdlListener(token),
                engine.getWalDirectoryPolicy(),
                engine.getWalLocker(),
                engine.getRecentWriteTracker(),
                engine.getTelemetryWal()
        ) {
            @Override
            public void close() {
                // Release the real resources first so the test stays leak-free,
                // then simulate the rollback-on-close file IO hitting
                // ENOSPC/EIO on the way out.
                super.close();
                throw CairoException.critical(5).put("simulated close failure");
            }
        });
    }

    private static void replaceWriterWithFailingCommitWalWriter(WalTableUpdateDetails tud) throws Exception {
        // A REAL WalWriter subclass, not a TableWriterAPI proxy: evictStaleTud
        // only attempts salvage when tud.getWriter() instanceof WalWriter, so
        // no proxy can reach salvageBufferedRows' commit-failure arm. The
        // constructor resolves the live (renamed) table's sequencer through
        // the cached token's directory and rebinds to the current metadata
        // token, so goActive() finds the writer current and the injected
        // failure fires inside the salvage commit itself.
        TableToken token = tud.getTableToken();
        Field writerField = TableUpdateDetails.class.getDeclaredField("writerAPI");
        writerField.setAccessible(true);

        // Free the real writer to avoid native memory leaks.
        Misc.free((TableWriterAPI) writerField.get(tud));

        writerField.set(tud, new WalWriter(
                engine.getConfiguration(),
                token,
                engine.getTableSequencerAPI(),
                engine.getDdlListener(token),
                engine.getWalDirectoryPolicy(),
                engine.getWalLocker(),
                engine.getRecentWriteTracker(),
                engine.getTelemetryWal()
        ) {
            @Override
            public long getUncommittedRowCount() {
                // TableUpdateDetails.commit() short-circuits on zero; report a
                // pending row so the commit below is reached. This also keeps
                // tud.isFirstRow() false, the salvage precondition.
                return 1;
            }

            @Override
            public void commit() {
                throw CairoException.nonCritical().put("simulated salvage commit failure");
            }
        });
    }

    private static void replaceWriterWithFake(WalTableUpdateDetails tud, boolean isTableDropped) throws Exception {
        TableToken tableToken = tud.getTableToken();
        Field writerField = TableUpdateDetails.class.getDeclaredField("writerAPI");
        writerField.setAccessible(true);

        // Free the real writer to avoid native memory leaks.
        Misc.free((TableWriterAPI) writerField.get(tud));

        writerField.set(tud, Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (_, method, _) -> switch (method.getName()) {
                    case "getUncommittedRowCount" -> 1L;
                    case "getWalId" -> 1;
                    case "getSegmentId" -> 0;
                    case "getLastSeqTxn" -> 0L;
                    // commit(false) -> commit(), commit(true) -> ic(); both must
                    // surface the same simulated failure.
                    case "commit", "ic" -> {
                        if (isTableDropped) {
                            throw CairoException.tableDropped(tableToken);
                        }
                        throw CairoException.nonCritical().put("simulated commit failure");
                    }
                    case "close", "rollback" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                }
        ));
    }

    private static void replaceWriterWithRawCairoException(
            WalTableUpdateDetails tud,
            int[] rawFailureCount,
            int successfulCallsBeforeFailure
    ) throws Exception {
        Field writerField = TableUpdateDetails.class.getDeclaredField("writerAPI");
        writerField.setAccessible(true);

        Misc.free((TableWriterAPI) writerField.get(tud));
        int[] callsBeforeFailure = {successfulCallsBeforeFailure};
        writerField.set(tud, Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (_, method, _) -> switch (method.getName()) {
                    case "getUncommittedRowCount" -> {
                        if (callsBeforeFailure[0] > 0) {
                            callsBeforeFailure[0]--;
                            yield 1L;
                        }
                        rawFailureCount[0]++;
                        throw CairoException.nonCritical().put("simulated raw commit failure");
                    }
                    case "getWalId" -> 1;
                    case "getSegmentId" -> 0;
                    case "close", "rollback" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                }
        ));
    }

    @SuppressWarnings("unchecked")
    private static ObjList<String> connectionSymbolDict(QwpIngressProcessorState state) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField("connectionSymbolDict");
        f.setAccessible(true);
        return (ObjList<String>) f.get(state);
    }

    /**
     * Encodes a delta-mode symbol dictionary registration -- a fresh
     * {@link GlobalSymbolDictionary}, one row per entry in {@code symbols} -- for
     * {@code tableName} and drives it through {@code state} exactly as a real client
     * would. {@code confirmedMaxId} is the last id the server already holds ({@code -1}
     * for a fresh dictionary), so the wire dict-block ships
     * {@code deltaStartId == confirmedMaxId + 1}.
     */
    private static void sendSymbolDelta(
            QwpIngressProcessorState state,
            String tableName,
            String[] symbols,
            int confirmedMaxId
    ) {
        GlobalSymbolDictionary globalDict = new GlobalSymbolDictionary();
        try (
                QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                QwpTableBuffer tableBuffer = new QwpTableBuffer(tableName)
        ) {
            QwpTableBuffer.ColumnBuffer valueColumn =
                    tableBuffer.getOrCreateColumn("val", QwpConstants.TYPE_SYMBOL, false);
            QwpTableBuffer.ColumnBuffer timestampColumn =
                    tableBuffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
            long ts = 1_000_000_000_000L;
            for (String symbol : symbols) {
                int globalId = globalDict.getOrAddSymbol(symbol);
                valueColumn.addSymbolWithGlobalId(symbol, globalId);
                timestampColumn.addLong(ts++);
                tableBuffer.nextRow();
            }

            int batchMaxId = globalDict.size() - 1;
            int messageSize = encoder.encodeWithDeltaDict(tableBuffer, globalDict, confirmedMaxId, batchMaxId);
            long messageAddress = encoder.getBuffer().getBufferPtr();
            state.addData(messageAddress, messageAddress + messageSize);
            state.processMessage();
        }
    }

    private static int symbolCacheTableCount(QwpIngressProcessorState state) throws Exception {
        Field f = QwpIngressProcessorState.class.getDeclaredField("symbolCache");
        f.setAccessible(true);
        return ((ConnectionSymbolCache) f.get(state)).getTableCount();
    }

    private static byte[] wrapQwpPayload(byte[] payload) {
        return wrapQwpPayload(payload, (byte) 0);
    }

    private static byte[] wrapQwpPayload(byte[] payload, byte flags) {
        return wrapQwpPayload(payload, flags, (short) 1);
    }

    private static byte[] wrapQwpPayload(byte[] payload, byte flags, short tableCount) {
        byte[] message = new byte[12 + payload.length];
        message[0] = 'Q';
        message[1] = 'W';
        message[2] = 'P';
        message[3] = '1';
        message[4] = 1; // version
        message[5] = flags;
        message[6] = (byte) tableCount;
        message[7] = (byte) (tableCount >>> 8);
        message[8] = (byte) payload.length;
        message[9] = (byte) (payload.length >>> 8);
        message[10] = (byte) (payload.length >>> 16);
        message[11] = (byte) (payload.length >>> 24);
        System.arraycopy(payload, 0, message, 12, payload.length);
        return message;
    }

    private static final class FakeConsumerTudCache extends QwpTudCache {
        private String[] commitDirNames;
        private long[] commitSeqTxns;
        private String[] commitTableNames;
        private Throwable commitThrow;
        private String[] maxRowsCommitDirNames;
        private long[] maxRowsCommitSeqTxns;
        private String[] maxRowsCommitTableNames;
        private Throwable maxRowsCommitThrow;
        private int hasUncommittedRowsCallCount;
        private int maxRowsCommitCallCount;

        FakeConsumerTudCache(io.questdb.cairo.CairoEngine engine, LineHttpProcessorConfiguration lineConfig) {
            super(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
        }

        @Override
        public void commitAll(CommittedTxnConsumer consumer) throws Throwable {
            if (consumer != null && commitTableNames != null) {
                for (int i = 0; i < commitTableNames.length; i++) {
                    consumer.accept(commitTableNames[i], commitDirNames[i], commitSeqTxns[i]);
                }
            }
            commitTableNames = null;
            commitDirNames = null;
            commitSeqTxns = null;
            if (commitThrow != null) {
                Throwable t = commitThrow;
                commitThrow = null;
                throw t;
            }
        }

        @Override
        public boolean hasUncommittedRows() {
            hasUncommittedRowsCallCount++;
            return false;
        }

        @Override
        public boolean commitIfMaxUncommittedRowsReached(CommittedTxnConsumer consumer) throws Throwable {
            maxRowsCommitCallCount++;
            if (consumer != null && maxRowsCommitTableNames != null) {
                for (int i = 0; i < maxRowsCommitTableNames.length; i++) {
                    consumer.accept(maxRowsCommitTableNames[i], maxRowsCommitDirNames[i], maxRowsCommitSeqTxns[i]);
                }
            }
            maxRowsCommitTableNames = null;
            maxRowsCommitDirNames = null;
            maxRowsCommitSeqTxns = null;
            if (maxRowsCommitThrow != null) {
                Throwable t = maxRowsCommitThrow;
                maxRowsCommitThrow = null;
                throw t;
            }
            return false;
        }

        void queueCommit(String[] tableNames, String[] dirNames, long[] seqTxns) {
            this.commitTableNames = tableNames;
            this.commitDirNames = dirNames;
            this.commitSeqTxns = seqTxns;
        }

        void queueCommitThrow(Throwable t) {
            this.commitThrow = t;
        }

        void queueMaxRowsCommit(String[] tableNames, String[] dirNames, long[] seqTxns) {
            this.maxRowsCommitTableNames = tableNames;
            this.maxRowsCommitDirNames = dirNames;
            this.maxRowsCommitSeqTxns = seqTxns;
        }

        void queueMaxRowsCommitThrow(Throwable t) {
            this.maxRowsCommitThrow = t;
        }

        int getMaxRowsCommitCallCount() {
            return maxRowsCommitCallCount;
        }
    }

    private static final class FakeDurableAckRegistry implements DurableAckRegistry {
        private final HashMap<String, Long> watermarks = new HashMap<>();

        @Override
        public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
            Long v = watermarks.get(tableDirName.toString());
            return v == null ? -1L : v;
        }

        // This shared fake does not model two independent frontiers: it
        // reports the same watermark for the local tier as for the uploaded
        // tier, so tests using it via set() get the same progress whichever
        // tier the connection under test negotiated (most leave the default
        // DurabilityTier.NONE, which reads this method). Tests that must tell
        // LOCAL and REPLICATED apart construct their own asymmetric
        // DurableAckRegistry instead.
        @Override
        public long getLocalDurableSeqTxn(CharSequence tableDirName) {
            return getReplicatedDurableSeqTxn(tableDirName);
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public boolean isTierSetAvailable(int tiers) {
            return true;
        }

        @Override
        public void onTableDropped(TableToken tableToken) {
            watermarks.put(tableToken.getDirName(), TABLE_GONE);
        }

        void set(String dirName, long seqTxn) {
            watermarks.put(dirName, seqTxn);
        }
    }

    // Fails the next mmap of the thread that a test arms it for, once, and counts the failures.
    private static final class RollbackFaultFacade extends TestFilesFacadeImpl {
        private final AtomicInteger faultCount = new AtomicInteger();
        private volatile Thread faultThread;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (faultThread == Thread.currentThread()) {
                faultThread = null;
                faultCount.incrementAndGet();
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }
    }

    private static final class TwoTierDurableAckRegistry implements DurableAckRegistry {
        private final HashMap<String, Long> local = new HashMap<>();
        private final HashMap<String, Long> replicated = new HashMap<>();

        @Override
        public long getLocalDurableSeqTxn(CharSequence tableDirName) {
            return local.getOrDefault(tableDirName.toString(), -1L);
        }

        @Override
        public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
            return replicated.getOrDefault(tableDirName.toString(), -1L);
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public boolean isTierSetAvailable(int tiers) {
            return true;
        }

        @Override
        public void onTableDropped(TableToken tableToken) {
            local.put(tableToken.getDirName(), TABLE_GONE);
            replicated.put(tableToken.getDirName(), TABLE_GONE);
        }

        void setLocal(String dirName, long seqTxn) {
            local.put(dirName, seqTxn);
        }

        void setReplicated(String dirName, long seqTxn) {
            replicated.put(dirName, seqTxn);
        }
    }
}
