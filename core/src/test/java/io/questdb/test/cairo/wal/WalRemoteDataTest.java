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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.mv.WalTxnRangeLoader;
import io.questdb.cairo.pool.RecentWriteTracker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.ColumnarRowAppender;
import io.questdb.cairo.wal.OperationExecutor;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.BinarySequence;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

public class WalRemoteDataTest extends AbstractCairoTest {
    private static final byte CUSTOM_NON_TRUNCATE_TYPE = 68;
    private static final byte CUSTOM_TRUNCATE_TYPE = 69;
    private static final SpyTableDefinitionExtension EXTENSION = new SpyTableDefinitionExtension();
    private static final SpyWalTxnTypeHandler TXN_HANDLER = new SpyWalTxnTypeHandler();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return TXN_HANDLER;
            }

            @Override
            protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
                return EXTENSION;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        EXTENSION.reset();
        TXN_HANDLER.reset();
        engine.getRecentWriteTracker().clear();
    }

    @Test
    public void testCoalesceRemoteDataBlockBoundariesAndReverseLoop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            // 1. Strictly increasing block of 10 REMOTE_DATA txns in epoch 1:
            // must coalesce into 1 block and call isRemoteSourceTxnAlreadyApplied at most once.
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");
            try (WalWriter writer = engine.getWalWriter(token)) {
                for (int i = 1; i <= 10; i++) {
                    appendIntRow(writer, i, baseTs + i * 1_000_000L);
                    writer.commitRemoteData(1L, i, Numbers.LONG_NULL);
                }
            }
            EXTENSION.resetCounters();
            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(10L, 1L, 10L), EXTENSION.appliedEvents.get(0));
            Assert.assertTrue(
                    "strictly increasing REMOTE_DATA block should check isRemoteSourceTxnAlreadyApplied O(1) times, actual="
                            + EXTENSION.alreadyAppliedChecks.get(),
                    EXTENSION.alreadyAppliedChecks.get() <= 1
            );

            // 2. Trailing duplicate: REMOTE_DATA(1, 11) followed by duplicate REMOTE_DATA(1, 11) in the same apply batch.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 11, baseTs + 11_000_000L);
                writer.commitRemoteData(1L, 11L, Numbers.LONG_NULL);
                appendIntRow(writer, 11_999, baseTs + 11_500_000L);
                writer.commitRemoteData(1L, 11L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(11L, 1L, 11L), EXTENSION.appliedEvents.get(0));

            // 3. Regressive sourceTxn: REMOTE_DATA(1, 15) followed by REMOTE_DATA(1, 12) in the same apply batch.
            // Watermark must advance to 15 and NOT regress to 12, and row for 12 must be skipped.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 15, baseTs + 15_000_000L);
                writer.commitRemoteData(1L, 15L, Numbers.LONG_NULL);
                appendIntRow(writer, 12_999, baseTs + 15_500_000L);
                writer.commitRemoteData(1L, 12L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(13L, 1L, 15L), EXTENSION.appliedEvents.get(0));

            // 4. Cross-epoch boundary: REMOTE_DATA(1, 16) followed by REMOTE_DATA(2, 1) must NOT coalesce.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 16, baseTs + 16_000_000L);
                writer.commitRemoteData(1L, 16L, Numbers.LONG_NULL);
                appendIntRow(writer, 201, baseTs + 17_000_000L);
                writer.commitRemoteData(2L, 1L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(2, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(15L, 1L, 16L), EXTENSION.appliedEvents.get(0));
            Assert.assertEquals(new AppliedRemoteEvent(16L, 2L, 1L), EXTENSION.appliedEvents.get(1));

            // 5. Multi-chunk seed (-1, -1, 50) coalesces into one block when 50 is unapplied.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 301, baseTs + 18_000_000L);
                writer.commitRemoteData(2L, -1L, Numbers.LONG_NULL);
                appendIntRow(writer, 302, baseTs + 19_000_000L);
                writer.commitRemoteData(2L, -1L, Numbers.LONG_NULL);
                appendIntRow(writer, 350, baseTs + 20_000_000L);
                writer.commitRemoteData(2L, 50L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(19L, 2L, 50L), EXTENSION.appliedEvents.get(0));

            // 6. REMOTE_DATA(2, -1) followed by already-applied REMOTE_DATA(2, 50) must break before 50 and skip 50.
            //    REMOTE_DATA(2, 0) followed by already-applied REMOTE_DATA(2, 50) must also break before 50 and skip 50.
            //    Tagged REMOTE_DATA(2, 60) followed by untagged REMOTE_DATA(2, -1) must break before -1.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 401, baseTs + 21_000_000L);
                writer.commitRemoteData(2L, -1L, Numbers.LONG_NULL);
                appendIntRow(writer, 499, baseTs + 21_500_000L);
                writer.commitRemoteData(2L, 50L, Numbers.LONG_NULL);
                appendIntRow(writer, 402, baseTs + 22_000_000L);
                writer.commitRemoteData(2L, 0L, Numbers.LONG_NULL);
                appendIntRow(writer, 498, baseTs + 22_500_000L);
                writer.commitRemoteData(2L, 50L, Numbers.LONG_NULL);
                appendIntRow(writer, 460, baseTs + 23_000_000L);
                writer.commitRemoteData(2L, 60L, Numbers.LONG_NULL);
                appendIntRow(writer, 461, baseTs + 24_000_000L);
                writer.commitRemoteData(2L, -1L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(2, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(22L, 2L, 0L), EXTENSION.appliedEvents.get(0));
            Assert.assertEquals(new AppliedRemoteEvent(24L, 2L, 60L), EXTENSION.appliedEvents.get(1));

            assertQuery("SELECT x FROM t ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            1
                            2
                            3
                            4
                            5
                            6
                            7
                            8
                            9
                            10
                            11
                            15
                            16
                            201
                            301
                            302
                            350
                            401
                            402
                            460
                            461
                            """);

            final RecentWriteTracker.WriteStats stats = engine.getRecentWriteTracker().getWriteStats(token);
            Assert.assertNotNull(stats);
            Assert.assertEquals(0L, stats.getWalRowCount());
        });
    }

    @Test
    public void testDuplicateRemoteDataReplaceRangeNotDoubleSkipped() throws Exception {
        assertMemoryLeak(() -> {
            // Case 1: Retried duplicate REMOTE_DATA(epoch=1, sourceTxn=50, REPLACE_RANGE, [t0, t1))
            // at two consecutive seqTxns must apply ONCE and never be double-skipped.
            execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken t1 = engine.verifyTableName("t1");
            final long t0 = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");
            final long t1Hi = parseFloorPartialTimestamp("2026-01-01T02:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(t1)) {
                appendIntRow(writer, 100, t0 + 1_000_000L);
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
            }
            drainWalQueue();

            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(t1)) {
                appendIntRow(writer, 500, t0 + 2_000_000L);
                writer.commitRemoteData(1L, 50L, Numbers.LONG_NULL, t0, t1Hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);

                appendIntRow(writer, 500, t0 + 2_000_000L);
                writer.commitRemoteData(1L, 50L, Numbers.LONG_NULL, t0, t1Hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();

            assertQuery("SELECT x, ts FROM t1 ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            500\t2026-01-01T00:00:02.000000Z
                            """);
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(2L, 1L, 50L), EXTENSION.appliedEvents.get(0));

            // Case 2: New REMOTE_DATA(epoch=1, sourceTxn=50, DEFAULT) inside [t0, t1) followed by
            // already-applied duplicate REMOTE_DATA(epoch=1, sourceTxn=45, REPLACE_RANGE, [t0, t1))
            // must preserve sourceTxn=50's rows and skip sourceTxn=45.
            execute("CREATE TABLE t2 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken t2 = engine.verifyTableName("t2");
            EXTENSION.setWatermark(t2, 1L, 45L);
            EXTENSION.appliedEvents.clear();

            try (WalWriter writer = engine.getWalWriter(t2)) {
                appendIntRow(writer, 501, t0 + 5_000_000L);
                writer.commitRemoteData(1L, 50L, Numbers.LONG_NULL);

                appendIntRow(writer, 450, t0 + 3_000_000L);
                writer.commitRemoteData(1L, 45L, Numbers.LONG_NULL, t0, t1Hi, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();

            assertQuery("SELECT x, ts FROM t2 ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            501\t2026-01-01T00:00:05.000000Z
                            """);
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(1L, 1L, 50L), EXTENSION.appliedEvents.get(0));
            Assert.assertEquals(0L, engine.getRecentWriteTracker().getWriteStats(t2).getWalRowCount());
        });
    }

    @Test
    public void testRemoteDataAlwaysForcesFullCommitAndSkipsDuplicate() throws Exception {
        for (boolean mergeAppendEnabled : new boolean[]{false, true}) {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(mergeAppendEnabled));
            setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
            setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
            assertMemoryLeak(() -> {
                EXTENSION.reset();
                final String tableName = mergeAppendEnabled ? "t_merge_on" : "t_merge_off";
                execute("CREATE TABLE " + tableName + " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = engine.verifyTableName(tableName);
                final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

                // Commit baseline tagged REMOTE_DATA(1, 10) so watermark is 10.
                try (WalWriter writer = engine.getWalWriter(token)) {
                    appendIntRow(writer, 10, baseTs);
                    writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
                }
                drainWalQueue();
                Assert.assertEquals(1, EXTENSION.appliedEvents.size());
                Assert.assertEquals(0, readLagRowCount(token));

                // Queue an untagged REMOTE_DATA at baseTs+2s followed by an O3 duplicate REMOTE_DATA(1, 10) at baseTs+1s.
                // Both tagged and untagged REMOTE_DATA force full commit, so lag stays 0 and duplicate skip succeeds cleanly.
                EXTENSION.appliedEvents.clear();
                try (WalWriter writer = engine.getWalWriter(token)) {
                    appendIntRow(writer, 20, baseTs + 2_000_000L);
                    writer.commitRemoteData(1L, -1L, Numbers.LONG_NULL);
                    appendIntRow(writer, 999, baseTs + 1_000_000L);
                    writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
                }

                runApplyOnce(token);
                Assert.assertEquals("untagged REMOTE_DATA must force full commit and leave zero WAL lag", 0, readLagRowCount(token));
                runApplyOnce(token);
                drainWalQueue();

                engine.releaseInactive();
                assertQuery("SELECT x, ts FROM " + tableName + " ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                10\t2026-01-01T00:00:00.000000Z
                                20\t2026-01-01T00:00:02.000000Z
                                """);
                Assert.assertEquals(0, EXTENSION.appliedEvents.size());
                final RecentWriteTracker.WriteStats stats = engine.getRecentWriteTracker().getWriteStats(token);
                Assert.assertNotNull(stats);
                Assert.assertEquals(
                        "RecentWriteTracker pending WAL rows must return to 0 after skipping duplicate (mergeAppend=" + mergeAppendEnabled + ")",
                        0L,
                        stats.getWalRowCount()
                );
            });
            execute("DROP TABLE IF EXISTS t_merge_on");
            execute("DROP TABLE IF EXISTS t_merge_off");
        }
    }

    @Test
    public void testO3DedupDataFollowedByDuplicateRemoteDataFlushesLagBeforeRemoteData() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 0);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, 10);
        assertMemoryLeak(() -> {
            EXTENSION.reset();
            execute("CREATE TABLE t_o3_dedup_remote (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
            final TableToken token = engine.verifyTableName("t_o3_dedup_remote");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            // 1. Apply baseline REMOTE_DATA(1, 10) at baseTs so watermark is 10.
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 10, baseTs);
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(0, readLagRowCount(token));

            // 2. Queue O3 DATA txns followed by an already-applied duplicate REMOTE_DATA(1, 10) in one look-ahead window.
            //    WalTxnDetails must detect the DATA -> REMOTE_DATA transition and force a full commit on the preceding
            //    DATA txn so zero WAL lag remains before the duplicate REMOTE_DATA is skipped.
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 20, baseTs + 3_000_000L);
                writer.commit();
                appendIntRow(writer, 30, baseTs + 2_000_000L);
                writer.commit();
                appendIntRow(writer, 999, baseTs + 2_000_000L);
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
            }

            // Apply txn 2 (DATA at +3s), then txn 3 (O3 DATA at +2s, which precedes REMOTE_DATA so WalTxnDetails forces full commit).
            runApplyOnce(token);
            runApplyOnce(token);
            Assert.assertEquals("preceding DATA txn before REMOTE_DATA must flush WAL lag via FORCE_FULL_COMMIT", 0, readLagRowCount(token));

            // Apply txn 4 (duplicate REMOTE_DATA(1, 10)) and verify it skips cleanly without corrupting DEDUP rows.
            runApplyOnce(token);
            drainWalQueue();

            assertQuery("SELECT x, ts FROM t_o3_dedup_remote ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            10\t2026-01-01T00:00:00.000000Z
                            30\t2026-01-01T00:00:02.000000Z
                            20\t2026-01-01T00:00:03.000000Z
                            """);
            Assert.assertEquals(0, EXTENSION.appliedEvents.size());
            Assert.assertEquals(0, readLagRowCount(token));
        });
    }

    @Test
    public void testDuplicateRemoteDataCommitsPriorPollWalLag() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 0);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, 1);
        assertMemoryLeak(() -> {
            EXTENSION.reset();
            execute("CREATE TABLE t_prior_lag (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_prior_lag");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            // 1. Apply baseline REMOTE_DATA(1, 10) at baseTs so watermark is 10.
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 10, baseTs);
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            Assert.assertEquals(0, readLagRowCount(token));

            // 2. Queue two O3 DATA txns so the first apply poll parks txn 2 in WAL lag.
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 20, baseTs + 3_000_000L);
                writer.commit();
                appendIntRow(writer, 30, baseTs + 2_000_000L);
                writer.commit();
            }
            runApplyOnce(token);
            Assert.assertTrue("prior poll O3 DATA txn must leave buffered WAL lag", readLagRowCount(token) > 0);

            // 3. Direct commitWalLag flushes buffered lag cleanly, and a subsequent duplicate REMOTE_DATA(1, 10) skips cleanly.
            try (TableWriter tw = getWriter(token)) {
                Assert.assertTrue(tw.hasWalLag());
                tw.commitWalLag(engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl());
                Assert.assertFalse(tw.hasWalLag());
            }
            EXTENSION.appliedEvents.clear();
            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 999, baseTs + 1_000_000L);
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL);
            }
            drainWalQueue();

            Assert.assertFalse("table must not be suspended", engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals("WAL lag must be flushed before skipping duplicate", 0, readLagRowCount(token));
            Assert.assertEquals(0, EXTENSION.appliedEvents.size());
            assertQuery("SELECT x, ts FROM t_prior_lag ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            10\t2026-01-01T00:00:00.000000Z
                            30\t2026-01-01T00:00:02.000000Z
                            20\t2026-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testFinishRemoteColumnarWriteBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                // Negative and shift-overflow row counts must throw IllegalArgumentException at segmentRowCount == 0.
                // Check 1L << 62 first so pre-fix fails immediately instead of looping on huge null backfills.
                for (long badCount : new long[]{-1L, 1L << 62, 1L << 60, Long.MAX_VALUE, (Long.MAX_VALUE >>> 5) + 1L}) {
                    Assert.assertThrows(
                            "badCount=" + badCount,
                            IllegalArgumentException.class,
                            () -> writer.finishRemoteColumnarWrite(badCount, baseTs, baseTs, false)
                    );
                }

                // rowCount == 0 after dirtying a raw mutator must be a no-op AND keep dirty state so rollback rewinds.
                writer.getColumnPrimaryMemory(0).putInt(12345);
                writer.finishRemoteColumnarWrite(0, baseTs, baseTs, false);
                writer.rollback();
                Assert.assertEquals(0L, writer.getColumnPrimaryMemory(0).getAppendOffset());
                writer.rollback();

                // Write 1 row so segmentRowCount == 1, then test (Long.MAX_VALUE >>> 5) - segmentRowCount + 1 overflow.
                writer.getColumnPrimaryMemory(0).putInt(10);
                writer.getColumnPrimaryMemory(1).putLong128(baseTs, 0L);
                writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false);
                writer.commitRemoteData(0L, -1L, Numbers.LONG_NULL);

                final long maxAllowed = (Long.MAX_VALUE >>> 5) - 1L;
                Assert.assertThrows(
                        IllegalArgumentException.class,
                        () -> writer.finishRemoteColumnarWrite(maxAllowed + 1L, baseTs, baseTs, false)
                );

                // Multi-batch finishRemoteColumnarWrite in the same txn (rowCount=2 then rowCount=3, with OOO merge).
                final MemoryMA xMem = writer.getColumnPrimaryMemory(0);
                final MemoryMA tsMem = writer.getColumnPrimaryMemory(1);
                xMem.putInt(20);
                xMem.putInt(30);
                tsMem.putLong128(baseTs + 2_000_000L, 1L);
                tsMem.putLong128(baseTs + 3_000_000L, 2L);
                writer.finishRemoteColumnarWrite(2, baseTs + 2_000_000L, baseTs + 3_000_000L, false);

                xMem.putInt(40);
                xMem.putInt(50);
                xMem.putInt(60);
                tsMem.putLong128(baseTs + 1_000_000L, 3L);
                tsMem.putLong128(baseTs + 4_000_000L, 4L);
                tsMem.putLong128(baseTs + 5_000_000L, 5L);
                writer.finishRemoteColumnarWrite(3, baseTs + 1_000_000L, baseTs + 5_000_000L, false);
                writer.commitRemoteData(1L, 0L, Numbers.LONG_NULL);

                // Boundary sourceEpoch and sourceTxn values.
                xMem.putInt(70);
                tsMem.putLong128(baseTs + 6_000_000L, 6L);
                writer.finishRemoteColumnarWrite(1, baseTs + 6_000_000L, baseTs + 6_000_000L, false);
                writer.commitRemoteData(2L, Long.MAX_VALUE, Numbers.LONG_NULL);
            }

            drainWalQueue();
            assertQuery("SELECT x, ts FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            10\t2026-01-01T00:00:00.000000Z
                            40\t2026-01-01T00:00:01.000000Z
                            20\t2026-01-01T00:00:02.000000Z
                            30\t2026-01-01T00:00:03.000000Z
                            50\t2026-01-01T00:00:04.000000Z
                            60\t2026-01-01T00:00:05.000000Z
                            70\t2026-01-01T00:00:06.000000Z
                            """);
            Assert.assertEquals(2, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(2L, 1L, 0L), EXTENSION.appliedEvents.get(0));
            Assert.assertEquals(new AppliedRemoteEvent(3L, 2L, Long.MAX_VALUE), EXTENSION.appliedEvents.get(1));
        });
    }

    @Test
    public void testFinishRemoteColumnarWriteDuringQwpColumnarThrows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s STRING, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                final ColumnarRowAppender appender = writer.getColumnarRowAppender();
                appender.beginColumnarWrite(1);
                try {
                    TestUtils.assertContains(
                            Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                            "during columnar write"
                    );
                    TestUtils.assertContains(
                            Assert.assertThrows(CairoException.class, () -> writer.getColumnPrimaryMemory(0)).getFlyweightMessage(),
                            "during columnar write"
                    );
                    TestUtils.assertContains(
                            Assert.assertThrows(CairoException.class, () -> writer.getColumnSecondaryMemory(1)).getFlyweightMessage(),
                            "during columnar write"
                    );
                    TestUtils.assertContains(
                            Assert.assertThrows(CairoException.class, () -> writer.getColumnPrimaryMemory(3)).getFlyweightMessage(),
                            "during columnar write"
                    );
                    TestUtils.assertContains(
                            Assert.assertThrows(CairoException.class, () -> writer.resolveSymbolForRemote(2, "abc")).getFlyweightMessage(),
                            "during columnar write"
                    );
                } finally {
                    appender.cancelColumnarWrite();
                }

                final TableWriter.Row row = writer.newRow(baseTs);
                row.putInt(0, 42);
                row.putStr(1, "ok");
                row.putSym(2, "sym1");
                row.append();
                writer.commit();
            }

            drainWalQueue();
            assertQuery("SELECT x, s, sym, ts FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\ts\tsym\tts
                            42\tok\tsym1\t2026-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFinishRemoteColumnarWriteRejectsSizeMismatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s STRING, b BINARY, v VARCHAR, a DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                // 1. Missing designated timestamp column.
                writer.getColumnPrimaryMemory(0).putInt(1);
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                        "designated timestamp"
                );
                writer.rollback();

                // 2. Over-written fixed column (2 ints written for rowCount=1).
                writer.getColumnPrimaryMemory(0).putInt(1);
                writer.getColumnPrimaryMemory(0).putInt(2);
                writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                        "size mismatch"
                );
                writer.rollback();

                // 3. Partial fixed column (1 int written for rowCount=2).
                writer.getColumnPrimaryMemory(0).putInt(1);
                writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                writer.getColumnPrimaryMemory(5).putLong128(baseTs + 1_000L, 1L);
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(2, baseTs, baseTs + 1_000L, false)).getFlyweightMessage(),
                        "size mismatch"
                );
                writer.rollback();

                // 4. Lied setRowValueNotNullColumnar without writing bytes.
                writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                writer.setRowValueNotNullColumnar(0, 0L);
                TestUtils.assertContains(
                        Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                        "size mismatch"
                );
                writer.rollback();

                // 5. Over-written & partial var-size columns (STRING, BINARY, VARCHAR, DOUBLE[]).
                try (DirectArray arr = new DirectArray(configuration)) {
                    arr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                    arr.setDimLen(0, 1);
                    arr.applyShape();
                    arr.putDouble(0, 1.5);

                    for (int varCol : new int[]{1, 2, 3, 4}) {
                        // Over-write: write 2 values for rowCount=1.
                        writeVarColValue(writer, varCol, "v1", arr);
                        writeVarColValue(writer, varCol, "v2", arr);
                        writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                        TestUtils.assertContains(
                                Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                                "size mismatch"
                        );
                        writer.rollback();

                        // Partial: write 1 value for rowCount=2.
                        writeVarColValue(writer, varCol, "v1", arr);
                        writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                        writer.getColumnPrimaryMemory(5).putLong128(baseTs + 1_000L, 1L);
                        TestUtils.assertContains(
                                Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(2, baseTs, baseTs + 1_000L, false)).getFlyweightMessage(),
                                "size mismatch"
                        );
                        writer.rollback();

                        // Var-size primary-only dirty write at segmentRowCount == 0.
                        writer.getColumnPrimaryMemory(varCol).putLong(0xDEADBEEFL);
                        writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                        TestUtils.assertContains(
                                Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false)).getFlyweightMessage(),
                                "data size mismatch"
                        );
                        writer.rollback();
                    }

                    // Commit 1 valid row so segmentRowCount == 1, then test var-size primary-only dirty write at segmentRowCount > 0.
                    writer.getColumnPrimaryMemory(0).putInt(10);
                    writeVarColValue(writer, 1, "row0_s", arr);
                    writeVarColValue(writer, 2, "row0_b", arr);
                    writeVarColValue(writer, 3, "row0_v_long_string_out_of_line", arr);
                    writeVarColValue(writer, 4, null, arr);
                    writer.getColumnPrimaryMemory(5).putLong128(baseTs, 0L);
                    writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false);
                    writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);

                    for (int varCol : new int[]{1, 2, 3, 4}) {
                        writer.getColumnPrimaryMemory(varCol).putLong(0xCAFEBABEL);
                        writer.getColumnPrimaryMemory(5).putLong128(baseTs + 1_000_000L, 1L);
                        TestUtils.assertContains(
                                Assert.assertThrows(CairoException.class, () -> writer.finishRemoteColumnarWrite(1, baseTs + 1_000_000L, baseTs + 1_000_000L, false)).getFlyweightMessage(),
                                "data size mismatch"
                        );
                        writer.rollback();
                    }

                    // Follow up with a clean row where var-size columns are omitted (backfilled with nulls)
                    // to prove rollback restored both .d and .i cleanly.
                    writer.getColumnPrimaryMemory(0).putInt(20);
                    writer.getColumnPrimaryMemory(5).putLong128(baseTs + 2_000_000L, 1L);
                    writer.finishRemoteColumnarWrite(1, baseTs + 2_000_000L, baseTs + 2_000_000L, false);
                    writer.commitRemoteData(1L, 2L, Numbers.LONG_NULL);
                }
            }

            drainWalQueue();
            assertQuery("SELECT x, s, b, v, a, ts FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\ts\tb\tv\ta\tts
                            10\trow0_s\t00000000 72 6f 77 30 5f 62\trow0_v_long_string_out_of_line\t[1.5]\t2026-01-01T00:00:00.000000Z
                            20\t\t\t\tnull\t2026-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testLiveViewAndRangeLoaderGapPaths() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // 1. WalTxnRangeLoader over built-in TRUNCATE + LiveViewRefreshJob.drainBaseWal with non-truncate
        //    custom event 68 + LiveViewRefreshJob.drainBaseWal over mat view TRUNCATE + isBaseTruncateApplied catch.
        final AtomicBoolean failLvStateWrite = new AtomicBoolean(false);
        final AtomicBoolean failBaseTxnOpenRo = new AtomicBoolean(false);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "t_nosym_base") && Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME) && failBaseTxnOpenRo.compareAndSet(true, false)) {
                    throw CairoException.nonCritical().put("injected reader failure");
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (failLvStateWrite.get() && Utf8s.endsWithAscii(name, LiveViewState.LIVE_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            TXN_HANDLER.truncateTypes.clear();
            TXN_HANDLER.truncateTypes.add(CUSTOM_TRUNCATE_TYPE);

            // Built-in TRUNCATE detection in WalTxnRangeLoader.
            execute("CREATE TABLE t_builtin_trunc (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken baseToken = engine.verifyTableName("t_builtin_trunc");
            execute("INSERT INTO t_builtin_trunc VALUES ('2026-01-01T00:00:00.000000Z', 'a', 1.0)");
            drainWalQueue();
            final long txn1 = engine.getTableSequencerAPI().getTxnTracker(baseToken).getSeqTxn();
            execute("TRUNCATE TABLE t_builtin_trunc");
            drainWalQueue();
            final long txn2 = engine.getTableSequencerAPI().getTxnTracker(baseToken).getSeqTxn();

            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();
                loader.load(engine, path, baseToken, intervals, txn1, txn2);
                Assert.assertTrue("built-in TRUNCATE must set hasTruncate", loader.hasTruncate());
            }

            // LiveView drainBaseWal walking past a non-truncate custom event (68).
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_non_trunc FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM t_builtin_trunc
                    """);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                try (WalWriter w = engine.getWalWriter(baseToken)) {
                    final TableWriter.Row r1 = w.newRow(parseFloorPartialTimestamp("2026-01-01T01:00:00.000000Z"));
                    r1.putSym(1, "a");
                    r1.putDouble(2, 2.0);
                    r1.append();
                    w.commit();
                    w.appendCustomEvent(CUSTOM_NON_TRUNCATE_TYPE, mem -> mem.putLong(11L));
                    final TableWriter.Row r2 = w.newRow(parseFloorPartialTimestamp("2026-01-01T02:00:00.000000Z"));
                    r2.putSym(1, "a");
                    r2.putDouble(2, 3.0);
                    r2.append();
                    w.commit();
                }
                drainWalQueue();
                driveLiveViewRefresh(job);
            }
            assertQuery("SELECT ts, k, s FROM lv_non_trunc ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2026-01-01T01:00:00.000000Z\ta\t2.0
                            2026-01-01T02:00:00.000000Z\ta\t5.0
                            """);
            execute("DROP LIVE VIEW lv_non_trunc");

            // Non-symbol base table with unapplied custom truncate 69 (writerTxn < truncateSeqTxn) and
            // reader openRO(_txn) throwing CairoException -> hits isBaseTruncateApplied catch + log branch.
            execute("CREATE TABLE t_nosym_base (ts TIMESTAMP, k INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken noSymToken = engine.verifyTableName("t_nosym_base");
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_nosym FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM t_nosym_base
                    """);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO t_nosym_base VALUES ('2026-01-01T00:00:00.000000Z', 1, 1.0)");
                drainWalQueue();
                driveLiveViewRefresh(job);
            }
            try (WalWriter w = engine.getWalWriter(noSymToken)) {
                w.appendCustomEvent(CUSTOM_TRUNCATE_TYPE, mem -> mem.putLong(12L));
            }
            engine.releaseInactive();
            // Warm TableMetadataPool so isDedupBase() does not open _txn; ReaderPool stays cold so
            // isBaseTruncateApplied() -> engine.getReader(noSymToken) hits the injected openRO(_txn) failure.
            try (var ignored = engine.getTableMetadata(noSymToken)) {
                // metadata cached in pool
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                failBaseTxnOpenRo.set(true);
                setCurrentMicros(currentMicros + 200_000L);
                job.run();
                Assert.assertFalse("fault must have fired on base _txn openRO", failBaseTxnOpenRo.get());
            }
            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            lv_nosym\tactive\t
                            """);
            execute("DROP LIVE VIEW lv_nosym");

            // Mat-view TRUNCATE re-derived via drainBaseWal (including isBaseTruncateApplied catch branch).
            execute("CREATE TABLE mv_raw_base (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_raw_src AS (SELECT ts, k, avg(v) AS av FROM mv_raw_base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues(engine);
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_mv_raw FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, avg(av) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS a
                    FROM mv_raw_src
                    """);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO mv_raw_base VALUES ('2026-01-01T00:00:00.000000Z', 'a', 1.0)");
                drainWalAndMatViewQueues(engine);
                driveLiveViewRefresh(job);
            }
            execute("TRUNCATE TABLE mv_raw_base");
            execute("INSERT INTO mv_raw_base VALUES ('2026-01-01T05:00:00.000000Z', 'a', 50.0)");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_raw_src FULL");
            drainMatViewQueue(engine);
            failLvStateWrite.set(true);
            try {
                drainWalQueue();
            } finally {
                failLvStateWrite.set(false);
            }
            // Reset view graph so drainBaseWal re-derives the mat-view TRUNCATE invalidation.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveLiveViewRefresh(job);
            }
            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_name\tview_status\tinvalidation_reason\n"
                            + "lv_mv_raw\tinvalid\t" + LiveViewRefreshJob.BASE_MAT_VIEW_REBUILT_REASON + "\n");
        });
    }

    @Test
    public void testLiveViewCustomTruncateDrainAppliedBaseMatrix() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // (a) Custom isTruncate(69) on plain DEDUP base table (drainAppliedBase) -> invalidates LV
        //     with BASE_TABLE_TRUNCATED_REASON without double-emitting post-truncate rows.
        assertMemoryLeak(() -> {
            TXN_HANDLER.truncateTypes.clear();
            TXN_HANDLER.truncateTypes.add(CUSTOM_TRUNCATE_TYPE);

            execute("CREATE TABLE base_dedup (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            final TableToken baseToken = engine.verifyTableName("base_dedup");
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_dedup FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM base_dedup
                    """);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base_dedup (ts, k, v) VALUES
                            ('2026-01-01T00:00:00.000000Z', 'a', 1.0),
                            ('2026-01-01T01:00:00.000000Z', 'a', 2.0)
                        """);
                drainWalQueue();
                driveLiveViewRefresh(job);

                assertQuery("SELECT ts, k, s FROM lv_dedup ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tk\ts
                                2026-01-01T00:00:00.000000Z\ta\t1.0
                                2026-01-01T01:00:00.000000Z\ta\t3.0
                                """);

                // Append custom truncate 69 + post-truncate reseed row, apply base WAL, then run LV job.
                try (WalWriter w = engine.getWalWriter(baseToken)) {
                    w.appendCustomEvent(CUSTOM_TRUNCATE_TYPE, mem -> mem.putLong(1L));
                    final TableWriter.Row r = w.newRow(parseFloorPartialTimestamp("2026-01-01T02:00:00.000000Z"));
                    r.putSym(1, "a");
                    r.putDouble(2, 100.0);
                    r.append();
                    w.commit();
                }
                drainWalQueue();
                driveLiveViewRefresh(job);
            }

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_name\tview_status\tinvalidation_reason\n"
                            + "lv_dedup\tinvalid\t" + LiveViewRefreshJob.BASE_TABLE_TRUNCATED_REASON + "\n");
            assertQuery("SELECT ts, k, s FROM lv_dedup ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2026-01-01T00:00:00.000000Z\ta\t1.0
                            2026-01-01T01:00:00.000000Z\ta\t3.0
                            """);
            execute("DROP LIVE VIEW lv_dedup");
            execute("DROP TABLE base_dedup");
        });

        // (b) Built-in WalTxnType.TRUNCATE on a materialized view base via drainAppliedBase
        //     (re-deriving an unpersisted invalidation) -> invalidates LV with BASE_MAT_VIEW_REBUILT_REASON.
        final AtomicBoolean failLvStateWrite = new AtomicBoolean(false);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failLvStateWrite.get() && Utf8s.endsWithAscii(name, LiveViewState.LIVE_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE base_mv (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv_src AS (SELECT ts, k, avg(v) AS av FROM base_mv SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues(engine);

            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_mv_applied FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, avg(av) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS a
                    FROM mv_src
                    """);
            try (LiveViewRefreshJob job = new AppliedBaseLiveViewRefreshJob(engine)) {
                execute("""
                        INSERT INTO base_mv (ts, k, v) VALUES
                            ('2026-01-01T00:00:00.000000Z', 'a', 1.0),
                            ('2026-01-01T01:00:00.000000Z', 'a', 2.0)
                        """);
                drainWalAndMatViewQueues(engine);
                driveLiveViewRefresh(job);
            }

            execute("TRUNCATE TABLE base_mv");
            execute("INSERT INTO base_mv (ts, k, v) VALUES ('2026-01-01T05:00:00.000000Z', 'a', 100.0)");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW mv_src FULL");
            drainMatViewQueue(engine);
            // Fail _lv.s persistence during ApplyWal2TableJob's invalidation, then reload view graph
            // so the LV comes back valid and drainAppliedBase must detect the mat view's TRUNCATE.
            failLvStateWrite.set(true);
            try {
                drainWalQueue();
            } finally {
                failLvStateWrite.set(false);
            }

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new AppliedBaseLiveViewRefreshJob(engine)) {
                driveLiveViewRefresh(job);
            }

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_name\tview_status\tinvalidation_reason\n"
                            + "lv_mv_applied\tinvalid\t" + LiveViewRefreshJob.BASE_MAT_VIEW_REBUILT_REASON + "\n");
            execute("DROP LIVE VIEW lv_mv_applied");
            execute("DROP MATERIALIZED VIEW mv_src");
            execute("DROP TABLE base_mv");
        });

        // (c) Custom handler returning true for built-in WalTxnType.TRUNCATE on a plain table must STILL
        //     preserve freeze-and-continue semantics on BOTH drainBaseWal and drainAppliedBase.
        assertMemoryLeak(() -> {
            TXN_HANDLER.truncateTypes.clear();
            TXN_HANDLER.truncateTypes.add(WalTxnType.TRUNCATE);

            execute("CREATE TABLE plain_raw (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE plain_dedup (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_plain_raw FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM plain_raw
                    """);
            execute("""
                    CREATE LIVE VIEW lv_plain_dedup FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM plain_dedup
                    """);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO plain_raw VALUES ('2026-01-01T00:00:00.000000Z', 'a', 1.0)");
                execute("INSERT INTO plain_dedup VALUES ('2026-01-01T00:00:00.000000Z', 'a', 1.0)");
                drainWalQueue();
                driveLiveViewRefresh(job);

                execute("TRUNCATE TABLE plain_raw");
                execute("TRUNCATE TABLE plain_dedup");
                execute("INSERT INTO plain_raw VALUES ('2026-01-01T01:00:00.000000Z', 'a', 2.0)");
                execute("INSERT INTO plain_dedup VALUES ('2026-01-01T01:00:00.000000Z', 'a', 2.0)");
                drainWalQueue();
                driveLiveViewRefresh(job);
            }

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views() ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tinvalidation_reason
                            lv_plain_dedup\tactive\t
                            lv_plain_raw\tactive\t
                            """);
            assertQuery("SELECT ts, k, s FROM lv_plain_raw ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2026-01-01T00:00:00.000000Z\ta\t1.0
                            2026-01-01T01:00:00.000000Z\ta\t3.0
                            """);
            assertQuery("SELECT ts, k, s FROM lv_plain_dedup ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2026-01-01T00:00:00.000000Z\ta\t1.0
                            2026-01-01T01:00:00.000000Z\ta\t3.0
                            """);
        });
    }

    @Test
    public void testLiveViewCustomTruncateDrainBaseWal() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            TXN_HANDLER.truncateTypes.clear();
            TXN_HANDLER.truncateTypes.add(CUSTOM_TRUNCATE_TYPE);

            execute("CREATE TABLE base_tbl (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken baseToken = engine.verifyTableName("base_tbl");
            setCurrentMicros(0L);
            execute("""
                    CREATE LIVE VIEW lv_raw FLUSH EVERY 100ms START FROM NOW AS
                    SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                    FROM base_tbl
                    """);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base_tbl (ts, k, v) VALUES
                            ('2026-01-01T00:00:00.000000Z', 'a', 1.0),
                            ('2026-01-01T01:00:00.000000Z', 'a', 2.0)
                        """);
                drainWalQueue();
                driveLiveViewRefresh(job);

                // Append a pre-truncate row, a custom truncate event (69), and a post-truncate row
                // to the base WAL WITHOUT applying the base WAL yet.
                try (WalWriter w = engine.getWalWriter(baseToken)) {
                    final TableWriter.Row pre = w.newRow(parseFloorPartialTimestamp("2026-01-01T02:00:00.000000Z"));
                    pre.putSym(1, "a");
                    pre.putDouble(2, 3.0);
                    pre.append();
                    w.commit();

                    w.appendCustomEvent(CUSTOM_TRUNCATE_TYPE, mem -> mem.putLong(42L));

                    final TableWriter.Row post = w.newRow(parseFloorPartialTimestamp("2026-01-01T03:00:00.000000Z"));
                    post.putSym(1, "a");
                    post.putDouble(2, 100.0);
                    post.append();
                    w.commit();
                }

                // Drive LV BEFORE base ApplyWal2TableJob runs: LV must drain the pre-truncate row (02:00),
                // STOP at the unapplied custom truncate 69, stay active, and NOT emit the post-truncate row (03:00).
                driveLiveViewRefresh(job);
                assertQuery("SELECT ts, k, s FROM lv_raw ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tk\ts
                                2026-01-01T00:00:00.000000Z\ta\t1.0
                                2026-01-01T01:00:00.000000Z\ta\t3.0
                                2026-01-01T02:00:00.000000Z\ta\t6.0
                                """);
                assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                view_name\tview_status\tinvalidation_reason
                                lv_raw\tactive\t
                                """);

                // Now apply base WAL (handler applies custom truncate 69) and drive LV again:
                // LV must invalidate with BASE_TABLE_TRUNCATED_REASON and never emit the 03:00 row.
                drainWalQueue();
                driveLiveViewRefresh(job);
            }

            assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_name\tview_status\tinvalidation_reason\n"
                            + "lv_raw\tinvalid\t" + LiveViewRefreshJob.BASE_TABLE_TRUNCATED_REASON + "\n");
            assertQuery("SELECT ts, k, s FROM lv_raw ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\ts
                            2026-01-01T00:00:00.000000Z\ta\t1.0
                            2026-01-01T01:00:00.000000Z\ta\t3.0
                            2026-01-01T02:00:00.000000Z\ta\t6.0
                            """);
        });
    }

    @Test
    public void testRawRemoteMutatorsRollbackBeforeFinish() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s STRING, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                // 1. Rollback after each individual raw remote mutator without finishRemoteColumnarWrite.
                writer.getColumnPrimaryMemory(0).putInt(777);
                writer.rollback();
                Assert.assertEquals(0L, writer.getColumnPrimaryMemory(0).getAppendOffset());
                writer.rollback();

                writer.getColumnSecondaryMemory(1).putLong(888L);
                writer.rollback();
                Assert.assertEquals(Long.BYTES, writer.getColumnSecondaryMemory(1).getAppendOffset());
                writer.rollback();

                writer.getColumnPrimaryMemory(3).putLong128(baseTs, 0L);
                writer.rollback();
                Assert.assertEquals(0L, writer.getColumnPrimaryMemory(3).getAppendOffset());
                writer.rollback();

                writer.resolveSymbolForRemote(2, "leaked_sym");
                writer.resolveSymbolForRemote(2, null);
                writer.rollback();

                // 2. rollbackToSavepoint() with dirty raw remote columnar write after savepoint.
                final TableWriter.Row row1 = writer.newRow(baseTs);
                row1.putInt(0, 1);
                row1.putStr(1, "saved");
                row1.putSym(2, "keep");
                row1.append();
                writer.markSavepoint();

                writer.getColumnPrimaryMemory(0).putInt(999);
                writer.getColumnPrimaryMemory(1).putStr("discard");
                writer.getColumnSecondaryMemory(1).putLong(9999L);
                writer.getColumnPrimaryMemory(3).putLong128(baseTs + 1_000_000L, 1L);
                writer.rollbackToSavepoint();

                final TableWriter.Row row2 = writer.newRow(baseTs + 2_000_000L);
                row2.putInt(0, 2);
                row2.putStr(1, "after_sp");
                row2.putSym(2, "keep2");
                row2.append();
                writer.commit();

                // 3. Empty WAL_DEDUP_MODE_REPLACE_RANGE commit with dirty remote columnar write must rewind offsets.
                writer.getColumnPrimaryMemory(0).putInt(555);
                writer.getColumnPrimaryMemory(3).putLong128(baseTs + 3_000_000L, 2L);
                writer.resolveSymbolForRemote(2, "leaked_empty_replace");
                writer.commitRemoteData(1L, 10L, Numbers.LONG_NULL, baseTs + 10_000_000L, baseTs + 20_000_000L, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);

                // Subsequent row must land at exact row index 2 with no offset corruption.
                final TableWriter.Row row3 = writer.newRow(baseTs + 4_000_000L);
                row3.putInt(0, 3);
                row3.putStr(1, "clean_after_replace");
                row3.putSym(2, "keep3");
                row3.append();
                writer.commit();
            }

            drainWalQueue();
            assertQuery("SELECT x, s, sym, ts FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\ts\tsym\tts
                            1\tsaved\tkeep\t2026-01-01T00:00:00.000000Z
                            2\tafter_sp\tkeep2\t2026-01-01T00:00:02.000000Z
                            3\tclean_after_replace\tkeep3\t2026-01-01T00:00:04.000000Z
                            """);

            try (TableReader reader = getReader(token)) {
                final SymbolMapReader symReader = reader.getSymbolMapReader(2);
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("leaked_sym"));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("leaked_empty_replace"));
                Assert.assertFalse(symReader.containsNullValue());
            }
        });
    }

    @Test
    public void testRollbackAfterFinishRemoteColumnarWriteAndSavepointResetsSymbolMaps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_sym_rb (x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_sym_rb");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                // 1. finishRemoteColumnarWrite() clears isRemoteColumnarDirty; rollback() must
                // still reset symbol maps via hasRemoteWritesInTxn so reused WalWriter does not
                // leak rolled-back remote symbols into the next transaction.
                final int leakedSymId = writer.resolveSymbolForRemote(1, "leaked_after_finish");
                writer.getColumnPrimaryMemory(0).putInt(10);
                writer.getColumnPrimaryMemory(1).putInt(leakedSymId);
                writer.getColumnPrimaryMemory(2).putLong128(baseTs, 0L);
                writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false);
                writer.rollback();

                // 2. rollbackToSavepoint() must clear isRemoteColumnarDirty; rolling back the
                // transaction afterwards must still reset remote-interned symbols via hasRemoteWritesInTxn.
                final TableWriter.Row rowSp = writer.newRow(baseTs);
                rowSp.putInt(0, 20);
                rowSp.putSym(1, "keep_sp");
                rowSp.append();
                writer.markSavepoint();
                writer.resolveSymbolForRemote(1, "leaked_after_savepoint");
                writer.getColumnPrimaryMemory(0).putInt(99);
                writer.rollbackToSavepoint();
                writer.rollback();

                // 3. Reusing the same WalWriter for a clean commit must not contain any leaked symbols.
                final TableWriter.Row cleanRow = writer.newRow(baseTs + 1_000_000L);
                cleanRow.putInt(0, 30);
                cleanRow.putSym(1, "clean_sym");
                cleanRow.append();
                writer.commit();
            }

            drainWalQueue();
            assertQuery("SELECT x, sym, ts FROM t_sym_rb ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tsym\tts
                            30\tclean_sym\t2026-01-01T00:00:01.000000Z
                            """);

            try (TableReader reader = getReader(token)) {
                final SymbolMapReader symReader = reader.getSymbolMapReader(1);
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("leaked_after_finish"));
                Assert.assertEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("leaked_after_savepoint"));
                Assert.assertNotEquals(SymbolTable.VALUE_NOT_FOUND, symReader.keyOf("clean_sym"));
            }
        });
    }

    @Test
    public void testWalTolerableApplyPreservesPreTxnCommitAction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_tolerable (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_tolerable VALUES (1, '2026-01-01T00:00:00.000000Z')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t_tolerable");

            final AtomicInteger actionRuns = new AtomicInteger(0);
            final long[] observedTargetSeqTxn = new long[]{-1L};
            final io.questdb.griffin.engine.ops.AlterOperation tolerableOp = new io.questdb.griffin.engine.ops.AlterOperation() {
                @Override
                public long apply(io.questdb.cairo.wal.MetadataService svc, boolean contextAllowsAnyStructureChanges) {
                    throw CairoException.partitionManipulationRecoverable().put("simulated tolerable partition failure");
                }

                @Override
                public int getCmdType() {
                    return io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE;
                }
            };
            final io.questdb.griffin.engine.ops.AlterOperation nonTolerableOp = new io.questdb.griffin.engine.ops.AlterOperation() {
                @Override
                public long apply(io.questdb.cairo.wal.MetadataService svc, boolean contextAllowsAnyStructureChanges) {
                    throw CairoException.nonCritical().put("simulated fatal failure");
                }

                @Override
                public int getCmdType() {
                    return io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE;
                }
            };

            try (TableWriter writer = getWriter(token)) {
                final long nextSeqTxn = writer.getAppliedSeqTxn() + 1;
                writer.stagePreTxnCommitAction(nextSeqTxn, (tt, committedSeqTxn, targetSeqTxn, commitMode) -> {
                    actionRuns.incrementAndGet();
                    observedTargetSeqTxn[0] = targetSeqTxn;
                });

                Assert.assertEquals(0L, writer.apply(tolerableOp, nextSeqTxn));
                Assert.assertEquals("pre-txn commit action must run before commitSeqTxn on WAL-tolerable failure", 1, actionRuns.get());
                Assert.assertEquals(nextSeqTxn, observedTargetSeqTxn[0]);
                Assert.assertEquals(nextSeqTxn, writer.getAppliedSeqTxn());

                // Non-tolerable failure must NOT run the staged pre-txn commit action.
                final long failSeqTxn = nextSeqTxn + 1;
                writer.stagePreTxnCommitAction(failSeqTxn, (tt, committedSeqTxn, targetSeqTxn, commitMode) -> actionRuns.incrementAndGet());
                Assert.assertThrows(CairoException.class, () -> writer.apply(nonTolerableOp, failSeqTxn));
                Assert.assertEquals("non-tolerable failure must clear staged action without running it", 1, actionRuns.get());
                Assert.assertEquals(nextSeqTxn, writer.getAppliedSeqTxn());
            }
        });
    }

    @Test
    public void testRebaseDefinitionFilesDefaultAndCustomOverride() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        for (String commitMode : new String[]{"nosync", "adaptive"}) {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
            assertMemoryLeak(() -> {
                EXTENSION.reset();
                EXTENSION.definitionFileNames.add("_ext_a");
                EXTENSION.definitionFileNames.add("_ext_b");
                EXTENSION.initialFileContents.put("_ext_a", "initial_a_txn_99");
                EXTENSION.initialFileContents.put("_ext_b", "initial_b_omit_me");

                // 1. Default rebaseDefinitionFiles copies all existing definition files into both table root and txn_seq/.
                execute("CREATE TABLE reb_def (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO reb_def VALUES (1, '2026-01-01T00:00:00.000000Z')");
                drainWalQueue();
                execute("ALTER TABLE reb_def SUSPEND WAL");

                final TableToken defaultRebased = engine.rebaseWalTable(engine.verifyTableName("reb_def"));
                Assert.assertEquals("initial_a_txn_99", readTableFile(defaultRebased, "_ext_a"));
                Assert.assertEquals("initial_b_omit_me", readTableFile(defaultRebased, "_ext_b"));
                Assert.assertEquals("initial_a_txn_99", readSeqFile(defaultRebased, "_ext_a"));
                Assert.assertEquals("initial_b_omit_me", readSeqFile(defaultRebased, "_ext_b"));

                // 2. Custom override: rewrites _ext_a to reset content and omits _ext_b completely.
                //    WalUtils must NOT copy _ext_a or _ext_b verbatim into dstDir or dstSeqDir.
                EXTENSION.customRebaseHandler = (ff, srcDir, dstDir, dstSeqDir, tableToken) -> {
                    final int srcLen = srcDir.size();
                    final int dstLen = dstDir.size();
                    final int dstSeqLen = dstSeqDir.size();
                    // Verify WalUtils excluded definition files from verbatim root copy before invoking the hook.
                    Assert.assertFalse(ff.exists(dstDir.trimTo(dstLen).concat("_ext_a").$()));
                    Assert.assertFalse(ff.exists(dstDir.trimTo(dstLen).concat("_ext_b").$()));
                    Assert.assertFalse(ff.exists(dstSeqDir.trimTo(dstSeqLen).concat("_ext_a").$()));
                    Assert.assertFalse(ff.exists(dstSeqDir.trimTo(dstSeqLen).concat("_ext_b").$()));
                    dstDir.trimTo(dstLen);
                    dstSeqDir.trimTo(dstSeqLen);

                    writeUtf8File(ff, dstDir, "_ext_a", "rebased_reset_txn_0");
                    writeUtf8File(ff, dstSeqDir, "_ext_a", "rebased_reset_txn_0");
                    Assert.assertEquals(srcLen, srcDir.size());
                    Assert.assertEquals(dstLen, dstDir.size());
                    Assert.assertEquals(dstSeqLen, dstSeqDir.size());
                };

                execute("CREATE TABLE reb_custom (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO reb_custom VALUES (2, '2026-01-01T00:00:00.000000Z')");
                drainWalQueue();
                execute("ALTER TABLE reb_custom SUSPEND WAL");

                final TableToken customRebased = engine.rebaseWalTable(engine.verifyTableName("reb_custom"));
                Assert.assertEquals("rebased_reset_txn_0", readTableFile(customRebased, "_ext_a"));
                Assert.assertEquals("rebased_reset_txn_0", readSeqFile(customRebased, "_ext_a"));
                Assert.assertNull("omitted definition file must not exist in rebased table root", readTableFile(customRebased, "_ext_b"));
                Assert.assertNull("omitted definition file must not exist in rebased txn_seq", readSeqFile(customRebased, "_ext_b"));

                // Persistence across reopen.
                engine.releaseInactive();
                Assert.assertEquals("rebased_reset_txn_0", readTableFile(customRebased, "_ext_a"));
                Assert.assertEquals("rebased_reset_txn_0", readSeqFile(customRebased, "_ext_a"));
                assertQuery("SELECT x, ts FROM reb_custom ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                2\t2026-01-01T00:00:00.000000Z
                                """);
            });
            execute("DROP TABLE IF EXISTS reb_def");
            execute("DROP TABLE IF EXISTS reb_custom");
        }
    }

    @Test
    public void testRebaseDefinitionFilesFailureCleansUpStaging() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            EXTENSION.definitionFileNames.add("_ext_fail");
            EXTENSION.initialFileContents.put("_ext_fail", "before_fail");
            EXTENSION.customRebaseHandler = (ff, srcDir, dstDir, dstSeqDir, tableToken) -> {
                throw CairoException.nonCritical().put("injected rebaseDefinitionFiles failure");
            };

            execute("CREATE TABLE reb_fail (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO reb_fail VALUES (42, '2026-01-01T00:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE reb_fail SUSPEND WAL");

            final TableToken oldToken = engine.verifyTableName("reb_fail");
            final CairoException ex = Assert.assertThrows(CairoException.class, () -> engine.rebaseWalTable(oldToken));
            TestUtils.assertContains(ex.getFlyweightMessage(), "injected rebaseDefinitionFiles failure");

            // Old table must remain intact and staging directory must have no leftover clone.
            Assert.assertEquals(oldToken, engine.verifyTableName("reb_fail"));
            Assert.assertEquals("before_fail", readTableFile(oldToken, "_ext_fail"));
            try (Path stagingDir = new Path()) {
                stagingDir.of(root).concat(TableUtils.REBASE_TMP_DIR);
                final FilesFacade ff = configuration.getFilesFacade();
                if (ff.exists(stagingDir.$())) {
                    final long pFind = ff.findFirst(stagingDir.$());
                    int entries = 0;
                    if (pFind > 0) {
                        try {
                            do {
                                if (Files.notDots(ff.findName(pFind))) {
                                    entries++;
                                }
                            } while (ff.findNext(pFind) > 0);
                        } finally {
                            ff.findClose(pFind);
                        }
                    }
                    Assert.assertEquals("failed rebase must clean up staging clone directory", 0, entries);
                }
            }
            assertQuery("SELECT x, ts FROM reb_fail ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            42\t2026-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testRemoteColumnarWriteAndRollbackAllTypes() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        assertMemoryLeak(() -> {
            // Covers all 6 fixed-width shift classes (shl=0..5), SYMBOL, and all 4 var-size types.
            execute("""
                    CREATE TABLE all_types (
                        b_bool BOOLEAN,
                        b_byte BYTE,
                        s_short SHORT,
                        c_char CHAR,
                        i_int INT,
                        f_float FLOAT,
                        l_long LONG,
                        d_double DOUBLE,
                        t_ts TIMESTAMP,
                        u_uuid UUID,
                        dec128 DECIMAL(20, 2),
                        l256 LONG256,
                        dec256 DECIMAL(40, 2),
                        sym SYMBOL,
                        str STRING,
                        bin BINARY,
                        vc VARCHAR,
                        arr DOUBLE[],
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            final TableToken token = engine.verifyTableName("all_types");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token);
                 DirectArray arr = new DirectArray(configuration)) {
                arr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                arr.setDimLen(0, 2);
                arr.applyShape();
                arr.putDouble(0, 1.25);
                arr.putDouble(1, 2.5);

                // Row 0: every column populated via raw remote columnar mutators (committed as REMOTE_DATA(1, 1)).
                writer.getColumnPrimaryMemory(0).putBool(true);
                writer.getColumnPrimaryMemory(1).putByte((byte) 7);
                writer.getColumnPrimaryMemory(2).putShort((short) 123);
                writer.getColumnPrimaryMemory(3).putChar('Z');
                writer.getColumnPrimaryMemory(4).putInt(456);
                writer.getColumnPrimaryMemory(5).putFloat(1.5f);
                writer.getColumnPrimaryMemory(6).putLong(789L);
                writer.getColumnPrimaryMemory(7).putDouble(3.25);
                writer.getColumnPrimaryMemory(8).putLong(baseTs + 10_000_000L);
                writer.getColumnPrimaryMemory(9).putLong128(1L, 2L);
                writer.getColumnPrimaryMemory(10).putDecimal128(0L, 12345L);
                writer.getColumnPrimaryMemory(11).putLong256(1L, 2L, 3L, 4L);
                writer.getColumnPrimaryMemory(12).putDecimal256(0L, 0L, 0L, 67890L);
                final int symKey = writer.resolveSymbolForRemote(13, "alpha");
                writer.getColumnPrimaryMemory(13).putInt(symKey);
                StringTypeDriver.appendValue(writer.getColumnSecondaryMemory(14), writer.getColumnPrimaryMemory(14), "hello");
                writer.getColumnSecondaryMemory(15).putLong(writer.getColumnPrimaryMemory(15).putBin(new ByteArrayBin(new byte[]{1, 2, 3})));
                VarcharTypeDriver.appendValue(writer.getColumnSecondaryMemory(16), writer.getColumnPrimaryMemory(16), new Utf8String("vc_value_long_enough"));
                ArrayTypeDriver.appendValue(writer.getColumnSecondaryMemory(17), writer.getColumnPrimaryMemory(17), arr);
                writer.getColumnPrimaryMemory(18).putLong128(baseTs + 20_000_000L, 0L);
                writer.finishRemoteColumnarWrite(1, baseTs + 20_000_000L, baseTs + 20_000_000L, false);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);

                // Row 1: omit all non-timestamp columns -> null backfill (including SYMBOL null flag).
                writer.getColumnPrimaryMemory(18).putLong128(baseTs + 10_000_000L, 1L);
                writer.finishRemoteColumnarWrite(1, baseTs + 10_000_000L, baseTs + 10_000_000L, false);
                writer.commitRemoteData(1L, -1L, Numbers.LONG_NULL);
            }
            drainWalQueue();

            // Row 2: another all-types row at +15s followed by O3 duplicate REMOTE_DATA(1, 1) at +12s.
            try (WalWriter writer = engine.getWalWriter(token);
                 DirectArray arr = new DirectArray(configuration)) {
                arr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                arr.setDimLen(0, 1);
                arr.applyShape();
                arr.putDouble(0, 9.5);

                writer.getColumnPrimaryMemory(0).putBool(false);
                writer.getColumnPrimaryMemory(1).putByte((byte) 9);
                writer.getColumnPrimaryMemory(2).putShort((short) 321);
                writer.getColumnPrimaryMemory(3).putChar('A');
                writer.getColumnPrimaryMemory(4).putInt(654);
                writer.getColumnPrimaryMemory(5).putFloat(2.5f);
                writer.getColumnPrimaryMemory(6).putLong(987L);
                writer.getColumnPrimaryMemory(7).putDouble(6.5);
                writer.getColumnPrimaryMemory(8).putLong(baseTs + 15_000_000L);
                writer.getColumnPrimaryMemory(9).putLong128(3L, 4L);
                writer.getColumnPrimaryMemory(10).putDecimal128(0L, 54321L);
                writer.getColumnPrimaryMemory(11).putLong256(5L, 6L, 7L, 8L);
                writer.getColumnPrimaryMemory(12).putDecimal256(0L, 0L, 0L, 98765L);
                final int symKey = writer.resolveSymbolForRemote(13, "beta");
                writer.getColumnPrimaryMemory(13).putInt(symKey);
                StringTypeDriver.appendValue(writer.getColumnSecondaryMemory(14), writer.getColumnPrimaryMemory(14), "world");
                writer.getColumnSecondaryMemory(15).putLong(writer.getColumnPrimaryMemory(15).putBin(new ByteArrayBin(new byte[]{4, 5})));
                VarcharTypeDriver.appendValue(writer.getColumnSecondaryMemory(16), writer.getColumnPrimaryMemory(16), new Utf8String("vc_row2_long_string"));
                ArrayTypeDriver.appendValue(writer.getColumnSecondaryMemory(17), writer.getColumnPrimaryMemory(17), arr);
                writer.getColumnPrimaryMemory(18).putLong128(baseTs + 15_000_000L, 0L);
                writer.finishRemoteColumnarWrite(1, baseTs + 15_000_000L, baseTs + 15_000_000L, false);
                writer.commitRemoteData(1L, 2L, Numbers.LONG_NULL);

                // Duplicate REMOTE_DATA(1, 1) at +12s (< +15s) is skipped cleanly because REMOTE_DATA leaves zero lag.
                writer.getColumnPrimaryMemory(18).putLong128(baseTs + 12_000_000L, 1L);
                writer.finishRemoteColumnarWrite(1, baseTs + 12_000_000L, baseTs + 12_000_000L, false);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);
            }
            runApplyOnce(token);
            Assert.assertEquals(0, readLagRowCount(token));
            runApplyOnce(token);
            drainWalQueue();

            assertQuery("SELECT b_bool, b_byte, s_short, c_char, i_int, f_float, l_long, d_double, t_ts, u_uuid, dec128, l256, dec256, sym, str, bin, vc, arr, ts FROM all_types ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            b_bool\tb_byte\ts_short\tc_char\ti_int\tf_float\tl_long\td_double\tt_ts\tu_uuid\tdec128\tl256\tdec256\tsym\tstr\tbin\tvc\tarr\tts
                            false\t0\t0\t\tnull\tnull\tnull\tnull\t\t\t\t\t\t\t\t\t\tnull\t2026-01-01T00:00:10.000000Z
                            false\t9\t321\tA\t654\t2.5\t987\t6.5\t2026-01-01T00:00:15.000000Z\t00000000-0000-0004-0000-000000000003\t543.21\t0x08000000000000000700000000000000060000000000000005\t987.65\tbeta\tworld\t00000000 04 05\tvc_row2_long_string\t[9.5]\t2026-01-01T00:00:15.000000Z
                            true\t7\t123\tZ\t456\t1.5\t789\t3.25\t2026-01-01T00:00:10.000000Z\t00000000-0000-0002-0000-000000000001\t123.45\t0x04000000000000000300000000000000020000000000000001\t678.90\talpha\thello\t00000000 01 02 03\tvc_value_long_enough\t[1.25,2.5]\t2026-01-01T00:00:20.000000Z
                            """);

            try (TableReader reader = getReader(token)) {
                Assert.assertTrue("null backfill of SYMBOL column must update null flag", reader.getSymbolMapReader(13).containsNullValue());
            }

            // TIMESTAMP_NS table test (designated nanosecond timestamp columnar write + duplicate skip).
            execute("CREATE TABLE ts_ns_tbl (x INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken nsToken = engine.verifyTableName("ts_ns_tbl");
            final long nsBase = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z") * 1000L;
            try (WalWriter writer = engine.getWalWriter(nsToken)) {
                writer.getColumnPrimaryMemory(0).putInt(100);
                writer.getColumnPrimaryMemory(1).putLong128(nsBase + 2_000_000_000L, 0L);
                writer.finishRemoteColumnarWrite(1, nsBase + 2_000_000_000L, nsBase + 2_000_000_000L, false);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);
            }
            drainWalQueue();
            try (WalWriter writer = engine.getWalWriter(nsToken)) {
                writer.getColumnPrimaryMemory(0).putInt(50);
                writer.getColumnPrimaryMemory(1).putLong128(nsBase + 1_500_000_000L, 0L);
                writer.finishRemoteColumnarWrite(1, nsBase + 1_500_000_000L, nsBase + 1_500_000_000L, false);
                writer.commitRemoteData(1L, 2L, Numbers.LONG_NULL);

                writer.getColumnPrimaryMemory(0).putInt(999);
                writer.getColumnPrimaryMemory(1).putLong128(nsBase + 1_000_000_000L, 1L);
                writer.finishRemoteColumnarWrite(1, nsBase + 1_000_000_000L, nsBase + 1_000_000_000L, false);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);
            }
            runApplyOnce(nsToken);
            Assert.assertEquals(0, readLagRowCount(nsToken));
            runApplyOnce(nsToken);
            drainWalQueue();

            assertQuery("SELECT x, ts FROM ts_ns_tbl ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            50\t2026-01-01T00:00:01.500000000Z
                            100\t2026-01-01T00:00:02.000000000Z
                            """);
        });
    }

    @Test
    public void testRemoteDataLagCrashSafety() throws Exception {
        // Server default: CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED=false allows WAL lag.
        // Tagged REMOTE_DATA must flush _remote strictly BEFORE _txn flips (write-ahead),
        // and immediately commit _txn (never remaining uncommitted in WAL lag).
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_crash (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_crash");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            final List<Long> readerSeqTxnAtCallbacks = new ArrayList<>();
            EXTENSION.onAppliedHook = event -> {
                try (TableReader reader = getReader(token)) {
                    readerSeqTxnAtCallbacks.add(reader.getSeqTxn());
                }
            };

            try (WalWriter writer = engine.getWalWriter(token)) {
                appendIntRow(writer, 1, baseTs + 2_000_000L);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);
                appendIntRow(writer, 2, baseTs + 1_000_000L);
                writer.commitRemoteData(1L, 2L, Numbers.LONG_NULL);
            }
            runApplyOnce(token);

            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(
                    "onBeforeRemoteSourceTxnCommit must fire strictly before _txn flips to txn 1",
                    0L,
                    readerSeqTxnAtCallbacks.get(0).longValue()
            );
            try (TableReader reader = getReader(token)) {
                Assert.assertEquals("tagged REMOTE_DATA txn 1 must commit _txn immediately without staying in WAL lag", 1L, reader.getSeqTxn());
            }

            runApplyOnce(token);
            drainWalQueue();
            Assert.assertEquals(2, EXTENSION.appliedEvents.size());
            Assert.assertEquals(
                    "onBeforeRemoteSourceTxnCommit must fire strictly before _txn flips to txn 2",
                    1L,
                    readerSeqTxnAtCallbacks.get(1).longValue()
            );
            try (TableReader reader = getReader(token)) {
                Assert.assertEquals("tagged REMOTE_DATA txn 2 must commit _txn immediately", 2L, reader.getSeqTxn());
            }

            // Releasing and reopening must preserve both committed rows.
            engine.releaseInactive();
            assertQuery("SELECT x, ts FROM t_crash ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            2\t2026-01-01T00:00:01.000000Z
                            1\t2026-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testWalTxnDetailsAndApplyGapPaths() throws Exception {
        assertMemoryLeak(() -> {
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            // 1. Direct WalTxnDetails.calculateInsertTransactionBlock with NONE/null
            //    + coalescing REMOTE_DATA followed by regular DATA (exercises isNextRemoteData==false and
            //    ApplyWal2TableJob non-REMOTE_DATA txn in a block).
            execute("CREATE TABLE t_mix (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tMix = engine.verifyTableName("t_mix");
            try (WalWriter w = engine.getWalWriter(tMix)) {
                appendIntRow(w, 1, baseTs + 1_000_000L);
                w.commitRemoteData(1L, -1L, Numbers.LONG_NULL);
                appendIntRow(w, 2, baseTs + 2_000_000L);
                w.commitRemoteData(1L, 5L, Numbers.LONG_NULL);
                appendIntRow(w, 3, baseTs + 3_000_000L);
                w.commit();
            }
            try (
                    WalTxnDetails details = new WalTxnDetails(configuration, 1000);
                    TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tMix, 0);
                    Path tempPath = new Path()
            ) {
                tempPath.of(root).concat(tMix);
                details.readObservableTxnMeta(tempPath, cursor, tempPath.size(), 0, Long.MIN_VALUE, Long.MAX_VALUE);
                final TableWriterPressureControl pc = engine.getTableSequencerAPI().getTxnTracker(tMix).getMemPressureControl();
                final int blockSize = details.calculateInsertTransactionBlock(1, pc, 1000, Long.MIN_VALUE, false, null, TableDefinitionExtension.NONE, null, -1L);
                Assert.assertEquals(3, blockSize);
            }
            drainWalQueue();
            Assert.assertEquals(1, EXTENSION.appliedEvents.size());
            Assert.assertEquals(new AppliedRemoteEvent(2L, 1L, 5L), EXTENSION.appliedEvents.get(0));
            assertQuery("SELECT x, ts FROM t_mix ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            1\t2026-01-01T00:00:01.000000Z
                            2\t2026-01-01T00:00:02.000000Z
                            3\t2026-01-01T00:00:03.000000Z
                            """);

            // 2. Regular DATA txn covered by a subsequent regular DATA REPLACE_RANGE txn is skipped as before.
            execute("CREATE TABLE t_rep (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tRep = engine.verifyTableName("t_rep");
            try (WalWriter w = engine.getWalWriter(tRep)) {
                appendIntRow(w, 10, baseTs + 1_000_000L);
                w.commit();
                appendIntRow(w, 20, baseTs + 2_000_000L);
                w.commitWithParams(baseTs, baseTs + 10_000_000L, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();
            assertQuery("SELECT x, ts FROM t_rep ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            20\t2026-01-01T00:00:02.000000Z
                            """);
        });
    }

    @Test
    public void testWalTxnRangeLoaderCustomTruncate() throws Exception {
        assertMemoryLeak(() -> {
            TXN_HANDLER.truncateTypes.clear();
            TXN_HANDLER.truncateTypes.add(CUSTOM_TRUNCATE_TYPE);

            execute("CREATE TABLE t_range (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t_range");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            final long txnAfterNonTrunc;
            final long txnAfterCustomTrunc;
            try (WalWriter w = engine.getWalWriter(token)) {
                appendIntRow(w, 1, baseTs);
                w.commit();
                txnAfterNonTrunc = w.appendCustomEvent(CUSTOM_NON_TRUNCATE_TYPE, mem -> mem.putLong(7L));
                w.appendCustomEvent(CUSTOM_TRUNCATE_TYPE, mem -> mem.putLong(9L));
                appendIntRow(w, 2, baseTs + 10_000_000L);
                w.commit();
            }
            txnAfterCustomTrunc = engine.getTableSequencerAPI().getTxnTracker(token).getSeqTxn();
            drainWalQueue();

            try (
                    WalTxnRangeLoader loader = new WalTxnRangeLoader(engine.getConfiguration());
                    Path path = new Path()
            ) {
                final LongList intervals = new LongList();

                // Range containing data + non-truncate custom event 68 -> hasTruncate() must be false.
                loader.load(engine, path, token, intervals, 0, txnAfterNonTrunc);
                Assert.assertFalse("non-truncate custom event must not set hasTruncate", loader.hasTruncate());

                // Range spanning custom truncate event 69 -> hasTruncate() must be true.
                intervals.clear();
                loader.load(engine, path, token, intervals, txnAfterNonTrunc, txnAfterCustomTrunc);
                Assert.assertTrue("custom truncate event must set hasTruncate", loader.hasTruncate());

                // Clean reload must reset hasTruncate back to false.
                intervals.clear();
                loader.load(engine, path, token, intervals, 0, txnAfterNonTrunc);
                Assert.assertFalse("clean reload must reset hasTruncate to false", loader.hasTruncate());
            }
        });
    }

    @Test
    public void testWalWriterColumnarGapPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_gap (x INT, drop_me INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t_gap DROP COLUMN drop_me");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t_gap");
            final long baseTs = parseFloorPartialTimestamp("2026-01-01T00:00:00.000000Z");

            try (WalWriter writer = engine.getWalWriter(token)) {
                // 1. All active columns written directly with a dropped column present (needsBackfill == false).
                final int tsIdx = writer.getMetadata().getTimestampIndex();
                writer.getColumnPrimaryMemory(0).putInt(1);
                StringTypeDriver.appendValue(writer.getColumnSecondaryMemory(2), writer.getColumnPrimaryMemory(2), "direct");
                writer.getColumnPrimaryMemory(tsIdx).putLong128(baseTs, 0L);
                writer.finishRemoteColumnarWrite(1, baseTs, baseTs, false);
                writer.commitRemoteData(1L, 1L, Numbers.LONG_NULL);

                // 2. Var-size column written directly while fixed column omitted + dropped column present (needsBackfill == true).
                StringTypeDriver.appendValue(writer.getColumnSecondaryMemory(2), writer.getColumnPrimaryMemory(2), "var_direct");
                writer.getColumnPrimaryMemory(tsIdx).putLong128(baseTs + 1_000_000L, 1L);
                writer.finishRemoteColumnarWrite(1, baseTs + 1_000_000L, baseTs + 1_000_000L, false);
                writer.commitRemoteData(1L, 2L, Numbers.LONG_NULL);

                // 3. rollbackToSavepoint() when nothing dirty, when segmentRowCount > savepointRowNum,
                //    and when hasDirtyColumns is true via unappended newRow(); plus rollback() with dirty unappended row.
                writer.markSavepoint();
                writer.rollbackToSavepoint();
                appendIntRow(writer, 123, baseTs + 2_000_000L);
                writer.rollbackToSavepoint();
                final TableWriter.Row unappended = writer.newRow(baseTs + 2_000_000L);
                unappended.putInt(0, 777);
                writer.rollbackToSavepoint();
                final TableWriter.Row dirtyNoAppend = writer.newRow(baseTs + 2_000_000L);
                dirtyNoAppend.putInt(0, 888);
                writer.rollback();
                appendIntRow(writer, 124, baseTs + 2_000_000L);
                writer.rollback();

                // 4. Empty REPLACE_RANGE commit when isRemoteColumnarDirty == false.
                writer.commitRemoteData(1L, 3L, Numbers.LONG_NULL, baseTs + 10_000_000L, baseTs + 20_000_000L, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);

                // 5. Distressed writer rollback() no-op (exercises rollback0() !isDistressed() false branch).
                Assert.assertThrows(RuntimeException.class, () -> writer.appendCustomEvent(CUSTOM_NON_TRUNCATE_TYPE, mem -> {
                    mem.putLong(1L);
                    throw new RuntimeException("distress writer");
                }));
                Assert.assertTrue(writer.isDistressed());
                writer.rollback();
            }

            drainWalQueue();
            assertQuery("SELECT x, s, ts FROM t_gap ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\ts\tts
                            1\tdirect\t2026-01-01T00:00:00.000000Z
                            null\tvar_direct\t2026-01-01T00:00:01.000000Z
                            """);
        });
    }

    private static void appendIntRow(WalWriter writer, int x, long ts) {
        final TableWriter.Row row = writer.newRow(ts);
        row.putInt(0, x);
        row.append();
    }

    private static void driveLiveViewRefresh(LiveViewRefreshJob job) {
        setCurrentMicros(currentMicros + 200_000L);
        int guard = 0;
        while (job.run() && ++guard < 64) {
            setCurrentMicros(currentMicros + 200_000L);
        }
    }

    private static int readLagRowCount(TableToken token) {
        try (TableWriter writer = getWriter(token)) {
            return writer.getTxWriter().getLagRowCount();
        }
    }

    @Nullable
    private static String readSeqFile(TableToken token, String fileName) {
        try (Path path = new Path()) {
            path.of(root).concat(token).concat(WalUtils.SEQ_DIR).concat(fileName);
            return readUtf8File(configuration.getFilesFacade(), path);
        }
    }

    @Nullable
    private static String readTableFile(TableToken token, String fileName) {
        try (Path path = new Path()) {
            path.of(root).concat(token).concat(fileName);
            return readUtf8File(configuration.getFilesFacade(), path);
        }
    }

    @Nullable
    private static String readUtf8File(FilesFacade ff, Path filePath) {
        if (!ff.exists(filePath.$())) {
            return null;
        }
        final long fd = ff.openRO(filePath.$());
        if (fd < 0) {
            return null;
        }
        try {
            final long len = ff.length(fd);
            if (len <= 0) {
                return "";
            }
            final long buf = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
            try {
                Assert.assertEquals(len, ff.read(fd, buf, len, 0));
                final byte[] bytes = new byte[(int) len];
                for (int i = 0; i < len; i++) {
                    bytes[i] = Unsafe.getByte(buf + i);
                }
                return new String(bytes, StandardCharsets.UTF_8);
            } finally {
                Unsafe.free(buf, len, MemoryTag.NATIVE_DEFAULT);
            }
        } finally {
            ff.close(fd);
        }
    }

    private static void runApplyOnce(TableToken token) {
        engine.getTableSequencerAPI().getTxnTracker(token).getMemPressureControl().setMaxBlockRowCount(1);
        try (ApplyWal2TableJob walApplyJob = createWalApplyJob(engine)) {
            walApplyJob.run();
        }
    }

    private static void writeUtf8File(FilesFacade ff, Path dir, String fileName, String content) {
        final int dirLen = dir.size();
        try {
            final long fd = ff.openRW(dir.concat(fileName).$(), configuration.getWriterFileOpenOpts());
            Assert.assertTrue(fd >= 0);
            try {
                final byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                final long buf = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < bytes.length; i++) {
                        Unsafe.getUnsafe().putByte(buf + i, bytes[i]);
                    }
                    Assert.assertEquals(bytes.length, ff.write(fd, buf, bytes.length, 0));
                } finally {
                    Unsafe.free(buf, bytes.length, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                ff.close(fd);
            }
        } finally {
            dir.trimTo(dirLen);
        }
    }

    private static void writeVarColValue(WalWriter writer, int colIdx, @Nullable String value, DirectArray arr) {
        final MemoryMA dataMem = writer.getColumnPrimaryMemory(colIdx);
        final MemoryMA auxMem = writer.getColumnSecondaryMemory(colIdx);
        switch (colIdx) {
            case 1 -> StringTypeDriver.appendValue(auxMem, dataMem, value);
            case 2 ->
                    auxMem.putLong(dataMem.putBin(new ByteArrayBin(value != null ? value.getBytes() : new byte[]{1})));
            case 3 -> VarcharTypeDriver.appendValue(auxMem, dataMem, value != null ? new Utf8String(value) : null);
            case 4 -> ArrayTypeDriver.appendValue(auxMem, dataMem, arr);
            default -> throw new IllegalArgumentException("unexpected colIdx: " + colIdx);
        }
    }

    @FunctionalInterface
    private interface RebaseHandler {
        void rebase(FilesFacade ff, Path srcDir, Path dstDir, Path dstSeqDir, TableToken tableToken);
    }

    private static final class AppliedBaseLiveViewRefreshJob extends LiveViewRefreshJob {
        private AppliedBaseLiveViewRefreshJob(CairoEngine engine) {
            super(0, engine, 1);
        }

        @Override
        protected boolean prefersAppliedBaseRefresh(TableToken baseTableToken) {
            return true;
        }
    }

    private record AppliedRemoteEvent(long localSeqTxn, long sourceEpoch, long sourceTxn) {
    }

    private static final class ByteArrayBin implements BinarySequence {
        private final byte[] bytes;

        private ByteArrayBin(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public byte byteAt(long index) {
            return bytes[(int) index];
        }

        @Override
        public long length() {
            return bytes.length;
        }
    }

    private static final class SpyTableDefinitionExtension implements TableDefinitionExtension {
        private final AtomicInteger alreadyAppliedChecks = new AtomicInteger();
        private final List<AppliedRemoteEvent> appliedEvents = new ArrayList<>();
        private final ObjList<String> definitionFileNames = new ObjList<>();
        private final ObjList<String> emptyNames = new ObjList<>();
        private final Map<String, String> initialFileContents = new HashMap<>();
        private final Map<String, long[]> watermarks = new HashMap<>();
        private RebaseHandler customRebaseHandler;
        private Consumer<AppliedRemoteEvent> onAppliedHook;

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return definitionFileNames;
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return emptyNames;
        }

        @Override
        public boolean isRemoteSourceTxnAlreadyApplied(TableToken tableToken, long committedSeqTxn, long sourceEpoch, long sourceTxn) {
            alreadyAppliedChecks.incrementAndGet();
            if (sourceTxn <= 0) {
                return false;
            }
            final long[] wm = watermarks.get(tableToken.getTableName());
            if (wm == null) {
                return false;
            }
            return sourceEpoch < wm[0] || (sourceEpoch == wm[0] && sourceTxn <= wm[1]);
        }

        @Override
        public Reader newReader() {
            return Reader.NONE;
        }

        @Override
        public void onBeforeRemoteSourceTxnCommit(
                TableToken tableToken,
                long committedSeqTxn,
                long localSeqTxn,
                long sourceEpoch,
                long sourceTxn,
                long sourceCommitTs,
                int commitMode
        ) {
            final AppliedRemoteEvent event = new AppliedRemoteEvent(localSeqTxn, sourceEpoch, sourceTxn);
            appliedEvents.add(event);
            final long[] wm = watermarks.get(tableToken.getTableName());
            if (wm == null || sourceEpoch > wm[0] || (sourceEpoch == wm[0] && sourceTxn > wm[1])) {
                watermarks.put(tableToken.getTableName(), new long[]{sourceEpoch, sourceTxn});
            }
            if (onAppliedHook != null) {
                onAppliedHook.accept(event);
            }
        }

        @Override
        public void rebaseDefinitionFiles(
                FilesFacade ff,
                Path srcDir,
                Path dstDir,
                Path dstSeqDir,
                TableToken tableToken
        ) {
            if (customRebaseHandler != null) {
                customRebaseHandler.rebase(ff, srcDir, dstDir, dstSeqDir, tableToken);
            } else {
                TableDefinitionExtension.super.rebaseDefinitionFiles(ff, srcDir, dstDir, dstSeqDir, tableToken);
            }
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
            try {
                for (int i = 0, n = definitionFileNames.size(); i < n; i++) {
                    final String fileName = definitionFileNames.getQuick(i);
                    final String content = initialFileContents.get(fileName);
                    if (content != null) {
                        path.trimTo(dirLen);
                        writeUtf8File(ff, path, fileName, content);
                    }
                }
            } finally {
                path.trimTo(dirLen);
            }
        }

        void reset() {
            alreadyAppliedChecks.set(0);
            appliedEvents.clear();
            definitionFileNames.clear();
            initialFileContents.clear();
            watermarks.clear();
            customRebaseHandler = null;
            onAppliedHook = null;
        }

        void resetCounters() {
            alreadyAppliedChecks.set(0);
            appliedEvents.clear();
        }

        void setWatermark(TableToken tableToken, long epoch, long sourceTxn) {
            watermarks.put(tableToken.getTableName(), new long[]{epoch, sourceTxn});
        }
    }

    private static final class SpyWalTxnTypeHandler implements WalTxnTypeHandler {
        private final List<Byte> truncateTypes = new ArrayList<>();

        @Override
        public int applyUnknownWalTxn(
                byte walTxnType,
                TableWriter writer,
                WalEventCursor cursor,
                long seqTxn,
                @Nullable OperationExecutor operationExecutor
        ) {
            if (walTxnType == CUSTOM_TRUNCATE_TYPE) {
                writer.truncate();
                writer.markSeqTxnCommitted(seqTxn);
                return 0;
            }
            if (walTxnType == CUSTOM_NON_TRUNCATE_TYPE) {
                return 0;
            }
            throw CairoException.nonCritical().put("unexpected custom walTxnType=").put(walTxnType);
        }

        @Override
        public boolean isTruncate(byte walTxnType) {
            return truncateTypes.contains(walTxnType);
        }

        void reset() {
            truncateTypes.clear();
        }
    }
}
