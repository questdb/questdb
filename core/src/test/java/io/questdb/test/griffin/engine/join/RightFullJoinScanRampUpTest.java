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

package io.questdb.test.griffin.engine.join;

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The scan ahead of a RIGHT or FULL join takes no LIMIT, so a LIMIT above the join reads it until
 * the join has its rows. Its parallel filter pulls and reduces ramped frames locally on the owner
 * thread up to cairo.sql.page.frame.ramp.start.rows scanned rows before preparing the remaining
 * frames for parallel dispatch, so a small LIMIT returns its first rows without opening every
 * partition, enumerating every frame, or waking workers. Once a read continues past that local
 * prefix, the remaining frames ramp up to their regular size and run in parallel. Reads that do
 * not stop early, and filters that feed no RIGHT or FULL join, keep their regular frames.
 * <p>
 * No worker pool runs in the single-threaded tests below: the query owner reduces the frames
 * itself, so a LIMIT satisfied by the first frame leaves only that single frame listed and
 * reduced. t holds one day of 1_000 rows, and with cairo.sql.page.frame.min.rows and max.rows of
 * 1_000 a regular frame holds the whole day. The test execution context runs one shared query
 * worker, so from a first frame of 10 rows each frame holds as many rows as the frames before it:
 * 10, 10, 20, 40, 80, 160, 320 and the 360 rows left. t.k is id % 5, so the ids that match w keys
 * 1 and 2 are 1, 2, 6, 7, 11, 12 and so on, and no t row matches w key 7.
 */
public class RightFullJoinScanRampUpTest extends AbstractCairoTest {
    private static final String FIRST_RAMPED_FRAME = "10";
    private static final String FULL_JOIN = "SELECT t.id, w.k FROM t FULL JOIN w ON t.k = w.k WHERE t.x > 0";
    private static final String RAMPED_FRAMES = "10 10 20 40 80 160 320 360";
    private static final String REGULAR_FRAMES = "1000";
    private static final String RIGHT_JOIN = "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x > 0";
    // The reduce task counter of the last page frame sequence that a cursor opened.
    private static volatile AtomicInteger reducedFrameCount;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        // room for every frame of t in flight
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 10);
        // The page frame sequence hands its reduce task counter to the strategy it binds.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                final WorkStealingStrategy strategy = WorkStealingStrategyFactory.getInstance(configuration, workerCount);
                return new WorkStealingStrategy() {
                    @Override
                    public WorkStealingStrategy of(AtomicInteger startedCounter) {
                        reducedFrameCount = startedCounter;
                        strategy.of(startedCounter);
                        return this;
                    }

                    @Override
                    public void onBeforeDirectSteal() {
                        strategy.onBeforeDirectSteal();
                    }

                    @Override
                    public boolean shouldSteal(int finishedCount) {
                        return strategy.shouldSteal(finishedCount);
                    }
                };
            }
        };
        super.setUp();
    }

    @Test
    public void testBindVariableLimitOnOneFactory() throws Exception {
        // the same factory runs with a positive, a negative and a positive LIMIT again, as a
        // prepared statement does: only the reads of the first rows stay on the lazy ramped prefix
        assertMemoryLeak(() -> {
            createTables();
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT $1")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
                bindVariableService.setLong(0, -3);
                assertReads(factory, "992\t2\n996\t1\n997\t2\n", REGULAR_FRAMES, 1);
                bindVariableService.setLong(0, 3);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
                bindVariableService.setLong(0, 5);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n7\t2\n11\t1\n", RAMPED_FRAMES, -1);
            }
        });
    }

    @Test
    public void testCancellationAndTimeoutDuringLocalFirstFrameReduction() throws Exception {
        // Exercises PageFrameSequence.nextLocal()'s post-reduceLocally() cancellation/timeout check.
        // Partition 0 splits along a column top at row 2 into Frame 0 (2 rows) and Frame 1 (8 rows),
        // fitting within the 10-row local budget while partitions 1..19 stay unopened.
        // Row 1 (k=1) matches w=(1), row 2 (k=2) does not. After reading row 1 from Frame 0, tripping
        // cancellation or timeout on a throttled breaker lets the join cursor pull Frame 1 through
        // nextLocal(), where reduceLocally() cancels the sequence and nextLocal() throws
        // buildInterruptionException() immediately without opening partitions 1..19.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, 1, 1, '2024-01-01T00:00:00.000000Z'), (2, 2, 2, '2024-01-01T00:01:00.000000Z')");
            execute("ALTER TABLE t ADD COLUMN pad INT");
            execute("INSERT INTO t SELECT (x + 2)::INT id, ((x + 2) % 5)::INT k, (x + 2)::INT x,"
                    + " dateadd('m', (x + 1)::INT, '2024-01-01T00:01:00.000000Z'::TIMESTAMP) ts, 0 pad"
                    + " FROM long_sequence(8)");
            execute("INSERT INTO t SELECT (x + 10)::INT id, ((x + 10) % 5)::INT k, (x + 10)::INT x,"
                    + " dateadd('d', x::INT, '2024-01-01T00:00:00.000000Z'::TIMESTAMP) ts, 0 pad"
                    + " FROM long_sequence(19)");
            execute("CREATE TABLE w (k INT)");
            execute("INSERT INTO w VALUES (1)");

            final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public int getCircuitBreakerThrottle() {
                    return 100;
                }
            };

            final int[] jitModes = JitUtil.isJitSupported()
                    ? new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}
                    : new int[]{SqlJitMode.JIT_MODE_DISABLED};

            final String cancelSql = "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x > 0 AND (t.pad IS NULL OR t.pad >= 0) LIMIT 3";

            for (int jitMode : jitModes) {
                for (boolean isTimeout : new boolean[]{false, true}) {
                    engine.releaseAllReaders();
                    try (
                            NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig);
                            SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                    ) {
                        breaker.resetTimer();
                        ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, breaker);
                        ctx.setJitMode(jitMode);

                        try (RecordCursorFactory factory = engine.select(cancelSql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1, cursor.getRecord().getInt(0));
                                Assert.assertEquals(1, cursor.getRecord().getInt(1));
                                Assert.assertEquals("2", scanFilter.frames());
                                Assert.assertEquals(1, reducedFrameCount.get());

                                if (isTimeout) {
                                    breaker.setTimeout(-100);
                                } else {
                                    breaker.cancel();
                                }

                                try {
                                    cursor.hasNext();
                                    Assert.fail("expected interruption CairoException for isTimeout=" + isTimeout);
                                } catch (CairoException e) {
                                    Assert.assertTrue("expected isInterruption()", e.isInterruption());
                                    if (isTimeout) {
                                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, e.getInterruptionReason());
                                        TestUtils.assertContains(e.getFlyweightMessage(), "timeout");
                                    } else {
                                        Assert.assertTrue("expected isCancellation()", e.isCancellation());
                                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled");
                                    }
                                }
                                // nextLocal() pulled Frame 1, cancelled before starting reduction, and
                                // threw immediately (cleaning up the frame sequence without escalating to
                                // prepareForDispatch() over partitions 1..19).
                                Assert.assertEquals(0, scanFilter.frameCount());
                                Assert.assertEquals(1, reducedFrameCount.get());
                            }
                        }
                    }
                    try (TableReader reader = engine.getReader("t")) {
                        Assert.assertEquals(20, reader.getPartitionCount());
                        Assert.assertEquals(1, reader.getOpenPartitionCount());
                    }
                }
            }
        });
    }

    @Test
    public void testColumnTopSplitStaysLocalWithinBudget() throws Exception {
        // Partition 0 splits along a column top at row 2 into frames of 2 and 8 rows; both fit
        // within the 10-row local budget so a small LIMIT never opens partitions 1..19.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, 1, '2024-01-01T00:00:00.000000Z'), (2, 2, '2024-01-01T00:01:00.000000Z')");
            execute("ALTER TABLE t ADD COLUMN x INT");
            execute("INSERT INTO t SELECT (x + 2)::INT id, ((x + 2) % 5)::INT k,"
                    + " dateadd('m', (x + 1)::INT, '2024-01-01T00:01:00.000000Z'::TIMESTAMP) ts, (x + 2)::INT x"
                    + " FROM long_sequence(8)");
            execute("INSERT INTO t SELECT (x + 10)::INT id, ((x + 10) % 5)::INT k,"
                    + " dateadd('d', x::INT, '2024-01-01T00:00:00.000000Z'::TIMESTAMP) ts, (x + 10)::INT x"
                    + " FROM long_sequence(19)");
            execute("CREATE TABLE w (k INT)");
            execute("INSERT INTO w VALUES (1), (2), (7)");

            engine.releaseAllReaders();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 2")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Rows 1 and 2 have x = NULL (before column top), so matches start at id = 6, 7 in frame 1.
                    assertRows(factory, cursor, "6\t1\n7\t2\n");
                    Assert.assertEquals("2 8", scanFilter.frames());
                    Assert.assertEquals(2, reducedFrameCount.get());
                }
            }
            try (TableReader reader = engine.getReader("t")) {
                Assert.assertEquals(20, reader.getPartitionCount());
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }
        });
    }

    @Test
    public void testConditionalIntervalAndParquetResidualRampsUpOnReorderedMaster() throws Exception {
        assertMemoryLeak(() -> {
            createMultiPartitionTables(engine, sqlExecutionContext, 20, 100);
            execute("CREATE TABLE a (k INT)");
            execute("INSERT INTO a VALUES (1)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (1), (2)");

            // a (joinModel 0) has no join keys and defers before the RIGHT JOIN, while t (joinModel 1,
            // i > 0) has keyed dependent c so t is reordered to orderedJoinModels[0] (the master scan).
            // hasRightOrFullJoin(t) is false on joinModel 1, so generateConditionalTableQuery()'s
            // rampUpLimitedReads() calls are load-bearing for both JIT and Java async residual filters
            // over interval and Parquet scans.
            final String intervalResidualSql = "SELECT t.id, w.k FROM a CROSS JOIN t JOIN c ON c.k = t.k"
                    + " RIGHT JOIN w ON w.k = t.k WHERE t.ts >= $1 AND t.x >= $2 LIMIT 3";
            final String parquetResidualSql = "SELECT t.id, w.k FROM a CROSS JOIN t JOIN c ON c.k = t.k"
                    + " RIGHT JOIN w ON w.k = t.k WHERE t.x >= $1 LIMIT 3";

            final int savedJit = sqlExecutionContext.getJitMode();
            final boolean savedPruning = sqlExecutionContext.isParquetRowGroupPruningEnabled();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    sqlExecutionContext.setJitMode(jitMode);
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2024-01-01");
                    bindVariableService.setInt(1, 1);

                    final StringSink plan = new StringSink();
                    TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + intervalResidualSql, plan);
                    final String planStr = plan.toString();
                    Assert.assertTrue("expected Conditional Filter + Interval scan in plan:\n" + planStr,
                            planStr.contains("Conditional Filter")
                                    && planStr.contains("Interval forward scan on: t"));
                    // Verify t (joinModel 1) was reordered ahead of a (joinModel 0): Conditional Filter
                    // appears before Frame forward scan on: a in the plan tree.
                    Assert.assertTrue("expected t reordered ahead of a in plan:\n" + planStr,
                            planStr.indexOf("Conditional Filter") < planStr.indexOf("Frame forward scan on: a"));

                    engine.releaseAllReaders();
                    try (RecordCursorFactory factory = select(intervalResidualSql)) {
                        final RecordCursorFactory scanFilter = findScanFilter(factory);
                        if (jitMode == SqlJitMode.JIT_MODE_ENABLED) {
                            Assert.assertTrue(scanFilter instanceof AsyncJitFilteredRecordCursorFactory);
                        } else {
                            Assert.assertTrue(scanFilter instanceof AsyncFilteredRecordCursorFactory);
                        }
                        assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
                        try (TableReader reader = engine.getReader("t")) {
                            Assert.assertEquals(20, reader.getPartitionCount());
                            Assert.assertEquals(1, reader.getOpenPartitionCount());
                        }
                        // NULL binds fall back to the unfiltered delegate and preserve the NULL-extended w row.
                        bindVariableService.setStr(0, null);
                        bindVariableService.setInt(1, Numbers.INT_NULL);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertRows(factory, cursor, "null\t7\n");
                        }
                    }
                }

                // Convert non-active partitions 0..18 of t to Parquet and verify Parquet pushdown +
                // residual async/JIT filter on the reordered joinModel 1 master scan also ramps up.
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                try (TableReader reader = engine.getReader("t")) {
                    Assert.assertTrue("expected Parquet partitions in t", reader.hasParquetPartitions());
                }
                sqlExecutionContext.setParquetRowGroupPruningEnabled(true);
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    sqlExecutionContext.setJitMode(jitMode);
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);

                    final StringSink plan = new StringSink();
                    TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + parquetResidualSql, plan);
                    final String planStr = plan.toString();
                    final int firstScan = planStr.indexOf("Frame forward scan on: t");
                    final int secondScan = firstScan < 0 ? -1 : planStr.indexOf("Frame forward scan on: t", firstScan + 1);
                    Assert.assertTrue("expected Conditional Filter with Parquet-pruned + unfiltered scan on reordered t in plan:\n" + planStr,
                            planStr.contains("Conditional Filter")
                                    && secondScan > firstScan
                                    && planStr.indexOf("Conditional Filter") < planStr.indexOf("Frame forward scan on: a"));

                    engine.releaseAllReaders();
                    try (RecordCursorFactory factory = select(parquetResidualSql)) {
                        final RecordCursorFactory scanFilter = findScanFilter(factory);
                        if (jitMode == SqlJitMode.JIT_MODE_ENABLED) {
                            Assert.assertTrue(scanFilter instanceof AsyncJitFilteredRecordCursorFactory);
                        } else {
                            Assert.assertTrue(scanFilter instanceof AsyncFilteredRecordCursorFactory);
                        }
                        assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
                        try (TableReader reader = engine.getReader("t")) {
                            Assert.assertEquals(20, reader.getPartitionCount());
                            Assert.assertEquals(1, reader.getOpenPartitionCount());
                        }
                        bindVariableService.setInt(0, Numbers.INT_NULL);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertRows(factory, cursor, "null\t7\n");
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJit);
                sqlExecutionContext.setParquetRowGroupPruningEnabled(savedPruning);
            }
        });
    }

    @Test
    public void testCoveringIndexLegacyUnrankedEfClippedPreservesTrailingGensUnderConcurrentCommit() throws Exception {
        // A clipped legacy unranked EF covering generation (pre-10.2.0 format, without rank
        // trailer) makes countMatchesClamped() return LONG_NULL, forcing the single-key covering
        // cursor onto the parked-cursor traverse fallback. With a pre-warmed genLookup cache,
        // routing Frame 0/1 through nextLocal() unfrozen lets a concurrent commit invalidate
        // genLookup before the parked cursor advances to trailing generations, silently dropping
        // every trailing generation on cacheVersionAtOf mismatch. Skipping local-prefix ramp-up
        // enumerates all frames and freezes posting readers before Row 1.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 200);
        assertMemoryLeak(() -> {
            final String tsLo = "2024-01-01T00:01:00.000000Z";
            final String tsHi = "2024-01-01T23:59:59.000000Z";
            execute("CREATE TABLE t ("
                    + " k SYMBOL INDEX TYPE POSTING EF INCLUDE (v),"
                    + " v LONG,"
                    + " ts TIMESTAMP"
                    + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t2 (k SYMBOL)");
            execute("INSERT INTO t2 VALUES ('A')");

            final boolean prevRankTrailer = PostingIndexUtils.isEfRankTrailerEnabled;
            PostingIndexUtils.isEfRankTrailerEnabled = false;
            try {
                // Gen 0: 50 rows before tsLo (clipping) + 150 rows in [tsLo, tsHi).
                execute("INSERT INTO t"
                        + " SELECT 'A'::SYMBOL, x, dateadd('s', (x - 1)::INT, '2024-01-01T00:00:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(50)"
                        + " UNION ALL"
                        + " SELECT 'A'::SYMBOL, 100 + x, dateadd('s', (x - 1)::INT, '2024-01-01T00:01:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(150)");
                // Trailing gens 1..3: 100 + 100 + 50 = 250 rows in [tsLo, tsHi) -> 400 matching rows total (4 frames).
                execute("INSERT INTO t"
                        + " SELECT 'A'::SYMBOL, 1000 + x, dateadd('s', (x - 1)::INT, '2024-01-01T01:00:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(100)");
                execute("INSERT INTO t"
                        + " SELECT 'A'::SYMBOL, 2000 + x, dateadd('s', (x - 1)::INT, '2024-01-01T02:00:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(100)");
                execute("INSERT INTO t"
                        + " SELECT 'A'::SYMBOL, 3000 + x, dateadd('s', (x - 1)::INT, '2024-01-01T03:00:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(50)");
            } finally {
                PostingIndexUtils.isEfRankTrailerEnabled = prevRankTrailer;
            }

            execute("CREATE VIEW v_a AS (SELECT k, v, ts FROM t WHERE k = 'A'"
                    + " AND ts >= '" + tsLo + "' AND ts < '" + tsHi + "')");

            // Confirm Gen 0 is clipped legacy unranked EF so countMatchesClamped() declines the cheap path.
            try (TableReader reader = engine.getReader("t")) {
                reader.openPartition(0);
                final AbstractPostingIndexReader posting = (AbstractPostingIndexReader) reader.getIndexReader(0, 0, IndexReader.DIR_FORWARD);
                final int symKey = reader.getSymbolMapReader(0).keyOf("A");
                Assert.assertEquals(
                        Numbers.LONG_NULL,
                        posting.countMatchesClamped(TableUtils.toIndexKey(symKey), 50, 449, 449)
                );
            }

            final String baseSelect = "SELECT k, v, ts FROM t WHERE k = 'A'"
                    + " AND ts >= '" + tsLo + "' AND ts < '" + tsHi + "'";
            final String[] queries = {
                    "SELECT a.k, a.v, t2.k FROM v_a a RIGHT JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "SELECT a.k, a.v, t2.k FROM v_a a FULL JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "WITH cte_a AS (" + baseSelect + ")"
                            + " SELECT a.k, a.v, t2.k FROM cte_a a RIGHT JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "WITH cte_a AS (" + baseSelect + ")"
                            + " SELECT a.k, a.v, t2.k FROM cte_a a FULL JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "SELECT a.k, a.v, t2.k FROM (" + baseSelect + ") a"
                            + " RIGHT JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "SELECT a.k, a.v, t2.k FROM (" + baseSelect + ") a"
                            + " FULL JOIN t2 ON t2.k = a.k WHERE a.v >= $1 LIMIT 1000",
                    "SELECT a.k, a.v, t2.k FROM v_a a RIGHT JOIN t2 ON t2.k = a.k WHERE a.v >= year(now()) - 10000 LIMIT 1000"
            };

            final WorkerPool pool = new TestWorkerPool(4);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 4);
                int commitSeq = 0;
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    ctx.setJitMode(jitMode);
                    for (String sql : queries) {
                        // Pre-warm genLookup on the pooled reader before each query so the
                        // covering cursor enters cache-replay mode.
                        try (RecordCursorFactory warm = engine.select("SELECT v FROM v_a", ctx)) {
                            Assert.assertEquals(400, countRows(warm, ctx));
                        }

                        ctx.getBindVariableService().clear();
                        ctx.getBindVariableService().setLong(0, 0L);

                        assertQuery(sql)
                                .noLeakCheck()
                                .withContext(ctx)
                                .assertsPlanContaining("CoveringIndex on: k");

                        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(
                                        "metadata-only covering scan must list all 4 frames before Row 1",
                                        4,
                                        scanFilter.frameCount()
                                );
                                // Commit an unrelated key into the same active partition mid-stream.
                                commitSeq++;
                                engine.execute(
                                        "INSERT INTO t VALUES ('Z', 99999, dateadd('s', " + commitSeq
                                                + ", '2024-01-01T04:00:00.000000Z'::TIMESTAMP))",
                                        ctx
                                );
                                int rows = 1;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals("dropped trailing generations for: " + sql, 400, rows);
                            }
                        }
                    }
                }
            } finally {
                pool.halt();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testCoveringIndexLegacyUnrankedEfClippedWalFastLagPreservesTrailingGens() throws Exception {
        // Default adaptive posting index on a WAL table holding a clipped legacy unranked EF
        // generation followed by 10.2.0+ generations: a WAL fast-lag commit of an unrelated key
        // tags its sparse gen at the reader's current table txn, so reloadConditionally() would
        // still invalidate genLookup unless readers are frozen up front before Row 1.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 200);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t ("
                    + " k SYMBOL INDEX TYPE POSTING INCLUDE (v),"
                    + " v LONG,"
                    + " ts TIMESTAMP"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t2 (k SYMBOL)");
            execute("INSERT INTO t2 VALUES ('A')");

            // Gen 0 written in legacy unranked EF format: sparse 'A' postings mixed with 'B' so
            // the adaptive codec picks EF. 50 'A' rows before clipLo, 150 'A' rows in [clipLo, tsHi)
            // with Row 1 carrying v = 2000 (passes v >= $1) and rows 2..150 carrying v = 1.
            final boolean prevRankTrailer = PostingIndexUtils.isEfRankTrailerEnabled;
            PostingIndexUtils.isEfRankTrailerEnabled = false;
            try {
                execute("INSERT INTO t"
                        + " SELECT CASE WHEN x <= 50 OR (x >= 5000 AND x <= 5149) THEN 'A'::SYMBOL ELSE 'B'::SYMBOL END,"
                        + "        CASE WHEN x = 5000 THEN 2000L ELSE 1L END,"
                        + "        dateadd('u', (x - 1)::INT, '2024-01-01T00:00:00.000000Z'::TIMESTAMP)"
                        + " FROM long_sequence(10000)");
                drainWalQueue();
            } finally {
                PostingIndexUtils.isEfRankTrailerEnabled = prevRankTrailer;
            }

            // Subsequent 10.2.0+ commits (ranked trailer enabled): Gen 1 has 100 non-matching 'A'
            // rows (v = 1) pushing Gen 2's 20 matching 'A' rows (v = 2000) past Frame 1.
            execute("INSERT INTO t"
                    + " SELECT 'A'::SYMBOL, 1L, dateadd('u', (x - 1)::INT, '2024-01-01T01:00:00.000000Z'::TIMESTAMP)"
                    + " FROM long_sequence(100)");
            drainWalQueue();
            execute("INSERT INTO t"
                    + " SELECT 'A'::SYMBOL, 2000L, dateadd('u', (x - 1)::INT, '2024-01-01T02:00:00.000000Z'::TIMESTAMP)"
                    + " FROM long_sequence(20)");
            drainWalQueue();

            final String clipLo = "2024-01-01T00:00:00.000025Z";
            final String tsHi = "2024-01-01T23:59:59.000000Z";
            execute("CREATE VIEW v_a AS (SELECT k, v, ts FROM t WHERE k = 'A'"
                    + " AND ts >= '" + clipLo + "' AND ts < '" + tsHi + "')");

            try (TableReader reader = engine.getReader("t")) {
                reader.openPartition(0);
                final AbstractPostingIndexReader posting = (AbstractPostingIndexReader) reader.getIndexReader(0, 0, IndexReader.DIR_FORWARD);
                final int symKey = reader.getSymbolMapReader(0).keyOf("A");
                Assert.assertEquals(
                        Numbers.LONG_NULL,
                        posting.countMatchesClamped(TableUtils.toIndexKey(symKey), 25, 10_119, 10_119)
                );
            }

            final String sql = "SELECT a.k, a.v, t2.k FROM v_a a"
                    + " RIGHT JOIN t2 ON t2.k = a.k"
                    + " WHERE a.v >= $1"
                    + " LIMIT 10";

            final WorkerPool pool = new TestWorkerPool(4);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 4);
                int commitSeq = 0;
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    ctx.setJitMode(jitMode);
                    // Pre-warm genLookup on the pooled reader (25 + 150 + 100 + 20 = 295 rows).
                    try (RecordCursorFactory warm = engine.select("SELECT v FROM v_a", ctx)) {
                        Assert.assertEquals(295, countRows(warm, ctx));
                    }

                    ctx.getBindVariableService().clear();
                    ctx.getBindVariableService().setLong(0, 1000L);

                    assertQuery(sql)
                            .noLeakCheck()
                            .withContext(ctx)
                            .assertsPlanContaining("CoveringIndex on: k");

                    try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                        final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final Record record = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2000L, record.getLong(1));
                            Assert.assertEquals(
                                    "metadata-only covering scan must list all 3 frames before Row 1",
                                    3,
                                    scanFilter.frameCount()
                            );
                            // Apply a WAL fast-lag commit of an unrelated key into the same active partition.
                            commitSeq++;
                            engine.execute(
                                    "INSERT INTO t VALUES ('Z', 1, dateadd('s', " + commitSeq
                                            + ", '2024-01-01T03:00:00.000000Z'::TIMESTAMP))",
                                    ctx
                            );
                            drainWalQueue();

                            int rows = 1;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(2000L, record.getLong(1));
                                rows++;
                            }
                            Assert.assertEquals(10, rows);
                        }
                    }
                }
            } finally {
                pool.halt();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testCoveringIndexSingleKeySkipsLocalPrefixUnderConcurrentCommit() throws Exception {
        // Metadata-only single-key covering scans do not ramp frame sizes and must enumerate
        // all frames and freeze posting readers before decode starts. Skipping local-prefix
        // ramp-up prevents nextLocal() from decoding Frame 0 unfrozen and racing with a live
        // commit before Frame 1+ dispatches to workers.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 4);
                engine.execute(
                        "CREATE TABLE t ("
                                + " ts TIMESTAMP,"
                                + " sym SYMBOL INDEX TYPE POSTING INCLUDE (k, x),"
                                + " k INT,"
                                + " x INT"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        ctx
                );
                // Keep the writer open (no releaseAllWriters) so the active partition stays
                // unsealed with sparse gens and 'A' sits at slot > 0 behind 'Z1'..'Z20'.
                // 2,490 rows match sym = 'A' -> 3 frames (1000, 1000, 490) at maxRows = 1000.
                // Frame 0 has one join match (x = 22, k = 1); subsequent matches start in Frame 1 (x >= 2202).
                engine.execute(
                        "INSERT INTO t SELECT"
                                + " dateadd('s', (x * 10)::INT, '2024-01-01T00:00:00Z'::TIMESTAMP),"
                                + " CASE WHEN x <= 20 THEN 'Z' || x"
                                + "      WHEN x = 21 THEN 'B'"
                                + "      WHEN x % 2 = 0 THEN 'A'"
                                + "      ELSE 'Z' || ((x % 20) + 1)"
                                + " END,"
                                + " CASE WHEN x = 22 OR x > 2200 THEN 1 ELSE 3 END,"
                                + " x::INT"
                                + " FROM long_sequence(5000)",
                        ctx
                );
                engine.execute("CREATE TABLE w (k INT)", ctx);
                engine.execute("INSERT INTO w VALUES (1), (2), (7)", ctx);

                final String rightJoinSql = "SELECT s.x, w.k"
                        + " FROM (SELECT ts, sym, k, x FROM t WHERE sym = 'A') s"
                        + " RIGHT JOIN w ON s.k = w.k"
                        + " WHERE s.x >= $1"
                        + " LIMIT 5";
                final String fullJoinSql = "SELECT s.x, w.k"
                        + " FROM (SELECT ts, sym, k, x FROM t WHERE sym = 'A') s"
                        + " FULL JOIN w ON s.k = w.k"
                        + " WHERE s.x >= $1"
                        + " LIMIT 1005";
                final String multiKeySql = "SELECT s.x, w.k"
                        + " FROM (SELECT ts, sym, k, x FROM t WHERE sym IN ('A', 'B')) s"
                        + " RIGHT JOIN w ON s.k = w.k"
                        + " WHERE s.x >= $1"
                        + " LIMIT 5";

                int commitSeq = 0;
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    ctx.setJitMode(jitMode);
                    ctx.getBindVariableService().clear();
                    ctx.getBindVariableService().setInt(0, 1);

                    // Verify plan uses covering index under an async filter.
                    assertQuery(rightJoinSql)
                            .noLeakCheck()
                            .withContext(ctx)
                            .assertsPlanContaining("CoveringIndex on: sym");

                    // RIGHT JOIN ... LIMIT 5: all frames must be listed before row 1, and a live
                    // commit to the active partition after row 1 must not break remaining rows.
                    try (RecordCursorFactory factory = engine.select(rightJoinSql, ctx)) {
                        final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            final StringSink sink = new StringSink();
                            final Record record = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            TestUtils.println(record, factory.getMetadata(), sink);
                            Assert.assertTrue(
                                    "metadata-only covering scan must not stop after Frame 0 in nextLocal()",
                                    scanFilter.frameCount() >= 3
                            );
                            // Commit a live row into the same active unsealed partition mid-stream.
                            commitSeq++;
                            engine.execute(
                                    "INSERT INTO t VALUES (dateadd('s', " + commitSeq
                                            + ", '2024-01-01T20:00:00Z'::TIMESTAMP), 'A', 1, "
                                            + (90_000 + commitSeq) + ")",
                                    ctx
                            );
                            while (cursor.hasNext()) {
                                TestUtils.println(record, factory.getMetadata(), sink);
                            }
                            TestUtils.assertEquals("22\t1\n2202\t1\n2204\t1\n2206\t1\n2208\t1\n", sink);
                        }
                    }

                    // FULL JOIN ... LIMIT 1005: row 1 is in Frame 0, row 1005 is in Frame 1.
                    try (RecordCursorFactory factory = engine.select(fullJoinSql, ctx)) {
                        final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(22, cursor.getRecord().getInt(0));
                            Assert.assertEquals(1, cursor.getRecord().getInt(1));
                            Assert.assertTrue(scanFilter.frameCount() >= 3);
                            commitSeq++;
                            engine.execute(
                                    "INSERT INTO t VALUES (dateadd('s', " + commitSeq
                                            + ", '2024-01-01T20:00:00Z'::TIMESTAMP), 'A', 1, "
                                            + (90_000 + commitSeq) + ")",
                                    ctx
                            );
                            int count = 1;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(1005, count);
                        }
                    }

                    // Multi-key covering scan (IN) eagerly materializes frames (postingReader == null),
                    // so it must continue to work cleanly without tripping the nextLocal() assert.
                    try (RecordCursorFactory factory = engine.select(multiKeySql, ctx)) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            assertRows(factory, cursor, "22\t1\n2202\t1\n2204\t1\n2206\t1\n2208\t1\n");
                        }
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testDefaultRampStart() throws Exception {
        // cairo.sql.page.frame.ramp.start.rows defaults to 1_000 rows: one day of 100_000 rows in
        // regular frames of 100_000 rows keeps LIMIT 3 on the first 1_000-row frame, and ramps up
        // the rest once a read continues past frame 0.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, (String) null);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertMemoryLeak(() -> {
            // an embedded engine defaults to the same 1_000 rows
            Assert.assertEquals(1_000, new DefaultCairoConfiguration(root).getSqlPageFrameRampStartRows());
            createTables(100_000);
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", "1000", 1);
            }
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 400, 402")) {
                assertReads(factory, "1001\t1\n1002\t2\n", "1000 1000 2000 4000 8000 16000 32000 36000", -1);
            }
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            createTables(0);
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the WHERE drops the w rows that the RIGHT join NULL-extends
                    assertRows(factory, cursor, "");
                    Assert.assertEquals("", scanFilter.frames());
                    // the filter, which has no frame to collect, asks for its frames again, and the
                    // ramp-up leaves the frames that it listed once alone
                    cursor.toTop();
                    assertRows(factory, cursor, "");
                    Assert.assertEquals("", scanFilter.frames());
                }
            }
        });
    }

    @Test
    public void testErrorInLocalFirstFramePreservesTypeAndCleansUp() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k,"
                    + " CASE WHEN x = 3 THEN 'bad' ELSE x::STRING END s,"
                    + " timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000) ts"
                    + " FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE w (k INT)");
            execute("INSERT INTO w VALUES (1), (2)");
            try (RecordCursorFactory factory = select(
                    "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.s > 0 LIMIT 3"
            )) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncFilteredRecordCursorFactory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected ImplicitCastException");
                } catch (ImplicitCastException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "inconvertible value: `bad`");
                }
            }
        });
    }

    @Test
    public void testFiltersOutsideRightAndFullJoinsKeepRegularFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the filter takes the LIMIT itself
            try (RecordCursorFactory factory = select("SELECT id, k FROM t WHERE x > 0 LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n3\t3\n", REGULAR_FRAMES, 1);
            }
            // the filter takes the LIMIT as advice
            try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k WHERE t.x > 0 LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n3\tnull\n", REGULAR_FRAMES, 1);
            }
            // LIMIT lo, hi gives the filter no advice, and the join reads it until the LIMIT stops
            try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 0 LIMIT 1, 4")) {
                assertReads(factory, "2\t2\n6\t1\n7\t2\n", REGULAR_FRAMES, 1);
            }
            // an INNER join, or a filter after a LEFT join, drops rows, so the filter takes no LIMIT advice,
            // see JoinScanLimitTest, and the join reads it until the LIMIT stops
            try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t JOIN w ON t.k = w.k WHERE t.x > 0 LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", REGULAR_FRAMES, 1);
            }
            try (RecordCursorFactory factory = select("SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k WHERE t.x > 0 AND w.k > 0 LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", REGULAR_FRAMES, 1);
            }
        });
    }

    @Test
    public void testFullJoinLimitRampsUpScanFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // every row of t passes the filter, and the rows that match no w key come NULL-extended
            try (RecordCursorFactory factory = select(FULL_JOIN + " LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n3\tnull\n", FIRST_RAMPED_FRAME, 1);
            }
            try (RecordCursorFactory factory = select(FULL_JOIN + " LIMIT 8, 10")) {
                assertReads(factory, "9\tnull\n10\tnull\n", FIRST_RAMPED_FRAME, 1);
            }
            // reading past the 10-row first frame escalates to the full ramped frame sequence
            try (RecordCursorFactory factory = select(FULL_JOIN + " LIMIT 9, 12")) {
                assertReads(factory, "10\tnull\n11\t1\n12\t2\n", RAMPED_FRAMES, -1);
            }
        });
    }

    @Test
    public void testHighSelectivityFilterWithNoJoinMatchEscalatesToParallel() throws Exception {
        // Every row of t passes t.x > 0 (no frame comes back short from the filter), while the
        // join rejects every row; the cursor must still escalate after the 10-row local budget.
        assertMemoryLeak(() -> {
            createTables();
            execute("TRUNCATE TABLE w");
            execute("INSERT INTO w VALUES (99)");
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                assertReads(factory, "", RAMPED_FRAMES, -1);
            }
        });
    }

    @Test
    public void testJavaFilterRampsUpScanFrames() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            createTables();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncFilteredRecordCursorFactory);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
            }
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 5")) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncFilteredRecordCursorFactory);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n7\t2\n11\t1\n", RAMPED_FRAMES, -1);
            }
            try (RecordCursorFactory factory = select(FULL_JOIN + " LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n3\tnull\n", FIRST_RAMPED_FRAME, 1);
            }
        });
    }

    @Test
    public void testJitFilterRampsUpScanFrames() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            createTables();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncJitFilteredRecordCursorFactory);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
            }
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 1, 4")) {
                assertReads(factory, "2\t2\n6\t1\n7\t2\n", FIRST_RAMPED_FRAME, 1);
            }
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 5")) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncJitFilteredRecordCursorFactory);
                assertReads(factory, "1\t1\n2\t2\n6\t1\n7\t2\n11\t1\n", RAMPED_FRAMES, -1);
            }
        });
    }

    @Test
    public void testLimitPastFirstFramesReadsRampedFramesInOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // rows 156 to 160 of the join are ids 387, 391, 392, 396 and 397, rows 386 to 396 of t,
            // which frame 6 holds; the owner may reduce the frames it dispatched ahead of the reader
            // as well, so the test leaves their count unchecked
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 155, 160")) {
                assertReads(factory, "387\t2\n391\t1\n392\t2\n396\t1\n397\t2\n", RAMPED_FRAMES, -1);
            }
        });
    }

    @Test
    public void testParallelWorkersDoNotDispatchOnEarlyStop() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4);
                createMultiPartitionTables(engine, ctx, 20, 100);
                engine.releaseAllReaders();

                try (RecordCursorFactory factory = engine.select(RIGHT_JOIN + " LIMIT 3", ctx)) {
                    final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                        Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());
                        Assert.assertEquals(1, scanFilter.dispatchedTaskCount());
                        Assert.assertEquals(1, reducedFrameCount.get());
                    }
                }
                try (TableReader reader = engine.getReader("t")) {
                    Assert.assertEquals(20, reader.getPartitionCount());
                    Assert.assertEquals(1, reader.getOpenPartitionCount());
                }

                // Reading past frame 0 escalates and completes on the 4-worker pool.
                try (RecordCursorFactory factory = engine.select(RIGHT_JOIN + " LIMIT 155, 160", ctx)) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertRows(factory, cursor, "387\t2\n391\t1\n392\t2\n396\t1\n397\t2\n");
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testParquetMultiRowGroupLocalPrefixEscalatesToParallel() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 4);
                // 4 x 100-row Parquet row groups in one partition; active day 2 is dropped after conversion.
                engine.execute(
                        "CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x,"
                                + " (x % 3 = 0) b,"
                                + " CASE WHEN x % 7 = 0 THEN NULL ELSE ('v_' || x)::VARCHAR END v,"
                                + " CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 1)::DOUBLE] END arr,"
                                + " timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts"
                                + " FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        ctx
                );
                engine.execute("INSERT INTO t (id, k, x, ts) VALUES (999, 0, 0, '2024-01-02T00:00:00.000000Z')", ctx);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                engine.execute("ALTER TABLE t DROP PARTITION LIST '2024-01-02'", ctx);
                engine.execute("CREATE TABLE a (k INT)", ctx);
                engine.execute("INSERT INTO a VALUES (1), (2)", ctx);
                engine.execute("CREATE TABLE w (k INT)", ctx);
                engine.execute("INSERT INTO w VALUES (1), (2), (7)", ctx);

                final String hitSql = "SELECT t.id, w.k FROM t JOIN a ON t.k = a.k AND t.x > 0 RIGHT JOIN w ON a.k = w.k LIMIT 3";
                final String missToRg3Sql = "SELECT t.id, w.k FROM t JOIN a ON t.k = a.k AND t.x > 350 FULL JOIN w ON a.k = w.k LIMIT 3";
                final String zeroMatchFullSql = "SELECT t.id, w.k FROM t JOIN a ON t.k = a.k AND sin(t.x) > 2.0 FULL JOIN w ON a.k = w.k LIMIT 3";
                // Bind-parameterized WHERE over an ORDER BY ts DESC subquery goes through
                // generateConditionalFilterOverFactory(), which calls rampUpLimitedReads() on an
                // AsyncFilter backed by BwdTableReaderPageFrameCursor.
                final String descCondSql = "SELECT t.id, w.k FROM (SELECT * FROM t ORDER BY ts DESC) t RIGHT JOIN w ON t.k = w.k WHERE t.x >= $1 LIMIT 3";

                final int savedJit = ctx.getJitMode();
                try {
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                            continue;
                        }
                        ctx.setJitMode(jitMode);

                        // 1) Hit in first 10 rows stays local: 10-row prefix only, 0 workers woken.
                        try (RecordCursorFactory factory = engine.select(hitSql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                                Assert.assertEquals("10", scanFilter.frames());
                                Assert.assertEquals(1, scanFilter.dispatchedTaskCount());
                                Assert.assertEquals(1, reducedFrameCount.get());
                            }
                        }

                        // 2) Miss in [0, 10) escalates: RG 0 splits once into 10 + 90, RGs 1..3 stay 100.
                        // Disable Parquet RG pruning for missToRg3Sql so all 4 RGs are scanned in parallel.
                        ctx.setParquetRowGroupPruningEnabled(false);
                        try (RecordCursorFactory factory = engine.select(missToRg3Sql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "351\t1\n352\t2\n356\t1\n");
                                Assert.assertEquals("10 90 100 100 100", scanFilter.frames());
                                cursor.toTop();
                                assertRows(factory, cursor, "351\t1\n352\t2\n356\t1\n");
                            }
                        }
                        // With Parquet RG pruning enabled, RGs 0..2 are skipped and RG 3 (rows 300..400) becomes
                        // the first surviving RG, receiving the 10-row local prefix cut (10 + 90).
                        ctx.setParquetRowGroupPruningEnabled(true);
                        try (RecordCursorFactory factory = engine.select(missToRg3Sql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "351\t1\n352\t2\n356\t1\n");
                                Assert.assertEquals("10 90", scanFilter.frames());
                            }
                        }

                        // 3) Zero-match FULL JOIN: escalates after 10-row local prefix and emits NULL-extended w rows.
                        try (RecordCursorFactory factory = engine.select(zeroMatchFullSql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "null\t7\nnull\t2\nnull\t1\n");
                                Assert.assertEquals("10 90 100 100 100", scanFilter.frames());
                            }
                        }

                        // 4) Backward ORDER BY ts DESC: both early hit ($1 = 1) and full escalation ($1 = 500)
                        // cut only the leading (last) RG.
                        ctx.getBindVariableService().clear();
                        ctx.getBindVariableService().setInt(0, 1);
                        try (RecordCursorFactory factory = engine.select(descCondSql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "397\t2\n396\t1\n392\t2\n");
                                Assert.assertEquals("10", scanFilter.frames());
                                Assert.assertEquals(1, scanFilter.dispatchedTaskCount());
                            }
                            ctx.getBindVariableService().setInt(0, 500);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(factory, cursor, "");
                                Assert.assertEquals("10 90 100 100 100", scanFilter.frames());
                            }
                        }

                        // 5) Bit-packed BOOLEAN + VARCHAR + ARRAY spanning the split boundary (rows 8..16).
                        final String spanSql = "SELECT t.id, t.b, t.v, t.arr, w.k FROM t JOIN a ON t.k = a.k"
                                + " AND t.id >= 7 AND t.b = true RIGHT JOIN w ON a.k = w.k LIMIT 4";
                        try (RecordCursorFactory factory = engine.select(spanSql, ctx)) {
                            final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                assertRows(
                                        factory,
                                        cursor,
                                        "12\ttrue\tv_12\tnull\t2\n"
                                                + "21\ttrue\t\t[21.0,22.0]\t1\n"
                                                + "27\ttrue\tv_27\t[27.0,28.0]\t2\n"
                                                + "36\ttrue\tv_36\tnull\t1\n"
                                );
                                Assert.assertEquals("10 90 100 100 100", scanFilter.frames());
                            }
                        }
                    }
                } finally {
                    ctx.setJitMode(savedJit);
                    ctx.setParquetRowGroupPruningEnabled(true);
                    bindVariableService.clear();
                }

                // 6) External read_parquet() with 4 x 100-row groups: early hit stays local (10 rows),
                // miss escalates with single prefix cut (10 90 100 100 100).
                inputRoot = root;
                engine.execute(
                        "CREATE TABLE ext_t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x,"
                                + " timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts FROM long_sequence(400))",
                        ctx
                );
                try (
                        Path path = new Path();
                        PartitionDescriptor descriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("ext_t")
                ) {
                    path.of(root).concat("right_join_4rg.parquet");
                    PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                    PartitionEncoder.encodeWithOptions(
                            descriptor,
                            path,
                            ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_ZSTD, 3),
                            true,
                            true,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            0.0
                    );
                }
                final String extHitSql = "SELECT p.id, w.k FROM read_parquet('right_join_4rg.parquet') p"
                        + " JOIN a ON p.k = a.k AND p.x > 0 RIGHT JOIN w ON a.k = w.k LIMIT 3";
                final String extMissSql = "SELECT p.id, w.k FROM read_parquet('right_join_4rg.parquet') p"
                        + " JOIN a ON p.k = a.k AND sin(p.x) > 2.0 FULL JOIN w ON a.k = w.k LIMIT 3";
                try (RecordCursorFactory factory = engine.select(extHitSql, ctx)) {
                    final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                        Assert.assertEquals("10", scanFilter.frames());
                        Assert.assertEquals(1, scanFilter.dispatchedTaskCount());
                    }
                }
                try (RecordCursorFactory factory = engine.select(extMissSql, ctx)) {
                    final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertRows(factory, cursor, "null\t7\nnull\t2\nnull\t1\n");
                        Assert.assertEquals("10 90 100 100 100", scanFilter.frames());
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testParquetPrefixCapNonAlignedBitPackedAndColumnTop() throws Exception {
        // Non-byte-aligned rampStartRows = 7 splits bit-packed BOOLEAN, VARCHAR, ARRAY, and a
        // column top inside RG 0 under ZSTD compression; output must match rampStartRows = 0 identically.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try {
                final SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 4);
                engine.execute(
                        "CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, (x % 3 = 0) b,"
                                + " CASE WHEN x % 4 = 0 THEN NULL ELSE ('v_' || x)::VARCHAR END v,"
                                + " CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 1)::DOUBLE] END arr,"
                                + " timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts"
                                + " FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        ctx
                );
                engine.execute("ALTER TABLE t ADD COLUMN late_v VARCHAR", ctx);
                engine.execute(
                        "INSERT INTO t SELECT (x + 5)::INT, ((x + 5) % 5)::INT, ((x + 5) % 3 = 0),"
                                + " CASE WHEN (x + 5) % 4 = 0 THEN NULL ELSE ('v_' || (x + 5))::VARCHAR END,"
                                + " CASE WHEN (x + 5) % 6 = 0 THEN NULL ELSE ARRAY[(x + 5)::DOUBLE, (x + 6)::DOUBLE] END,"
                                + " timestamp_sequence('2024-01-01T00:00:05'::TIMESTAMP, 1_000_000L),"
                                + " CASE WHEN (x + 5) % 3 = 0 THEN NULL ELSE ('late_' || (x + 5))::VARCHAR END"
                                + " FROM long_sequence(295)",
                        ctx
                );
                engine.execute("INSERT INTO t (id, k, ts) VALUES (999, 0, '2024-01-02T00:00:00.000000Z')", ctx);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                engine.execute("ALTER TABLE t DROP PARTITION LIST '2024-01-02'", ctx);
                engine.execute("CREATE TABLE a (k INT)", ctx);
                engine.execute("INSERT INTO a VALUES (1), (2)", ctx);
                engine.execute("CREATE TABLE w (k INT)", ctx);
                engine.execute("INSERT INTO w VALUES (1), (2), (7)", ctx);

                final String[] queries = {
                        "SELECT t.id, t.b, t.v, t.late_v, t.arr, w.k FROM t JOIN a ON t.k = a.k AND t.b = true RIGHT JOIN w ON a.k = w.k LIMIT 15",
                        "SELECT t.id, t.b, t.v, t.late_v, t.arr, w.k FROM t JOIN a ON t.k = a.k AND t.id >= 8 FULL JOIN w ON a.k = w.k LIMIT 15",
                        "SELECT t.id, t.b, t.v, t.late_v, t.arr, w.k FROM (SELECT * FROM t ORDER BY ts DESC) t RIGHT JOIN w ON t.k = w.k WHERE t.id >= $1 AND t.b = false LIMIT 15"
                };

                ctx.getBindVariableService().clear();
                ctx.getBindVariableService().setInt(0, 1);
                final String[] expected = new String[queries.length];
                setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 0);
                for (int i = 0; i < queries.length; i++) {
                    final StringSink sink = new StringSink();
                    try (RecordCursorFactory factory = engine.select(queries[i], ctx);
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            TestUtils.println(record, factory.getMetadata(), sink);
                        }
                    }
                    expected[i] = sink.toString();
                }

                setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 7);
                for (int i = 0; i < queries.length; i++) {
                    try (RecordCursorFactory factory = engine.select(queries[i], ctx)) {
                        final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory, ctx));
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            assertRows(factory, cursor, expected[i]);
                            Assert.assertEquals("7 93 100 100", scanFilter.frames());
                            cursor.toTop();
                            assertRows(factory, cursor, expected[i]);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                pool.halt();
            }
        });
    }

    @Test
    public void testParquetPartitionsOnlyOpenFirstPartitionOnEarlyStop() throws Exception {
        assertMemoryLeak(() -> {
            createMultiPartitionTables(engine, sqlExecutionContext, 20, 100);
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            engine.releaseAllReaders();

            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                    // Leading Parquet row group caps its local prefix to rampStartRows (10 rows),
                    // opening only partition 0 without decoding the rest of the row group.
                    Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());
                    Assert.assertEquals(1, reducedFrameCount.get());
                }
            }
            try (TableReader reader = engine.getReader("t")) {
                Assert.assertEquals(20, reader.getPartitionCount());
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }
        });
    }

    @Test
    public void testRampUpOff() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 0);
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", REGULAR_FRAMES, 1);
            }
        });
    }

    @Test
    public void testReadAgainKeepsRampedFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                    // toTop() replays the local first frame without enumerating the remaining ones
                    cursor.toTop();
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n");
                    Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());
                }
                // the next cursor lists its frames anew
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", FIRST_RAMPED_FRAME, 1);
            }
        });
    }

    @Test
    public void testReadsThatDoNotStopEarlyKeepRegularFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // no LIMIT
            try (RecordCursorFactory factory = select("SELECT count() FROM (" + RIGHT_JOIN + ")")) {
                assertReads(factory, "400\n", REGULAR_FRAMES, 1);
            }
            // LIMIT -3 reads every row to find the last ones
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT -3")) {
                assertReads(factory, "992\t2\n996\t1\n997\t2\n", REGULAR_FRAMES, 1);
            }
            // the sort reads every row before the LIMIT
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " ORDER BY t.id DESC LIMIT 3")) {
                assertReads(factory, "997\t2\n996\t1\n992\t2\n", REGULAR_FRAMES, 1);
            }
        });
    }

    @Test
    public void testSingleFrameTableExhaustedAfterLocalPrefix() throws Exception {
        // Table holds exactly 10 rows (one local frame of rampFirstFrameRowCount rows); LIMIT 50
        // asks past frame 0 so prepareForDispatch() runs and finds zero additional frames.
        assertMemoryLeak(() -> {
            createTables(10);
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 50")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n7\t2\n");
                    Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());
                    Assert.assertEquals(1, reducedFrameCount.get());
                    cursor.toTop();
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n7\t2\n");
                    Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());
                }
            }
        });
    }

    @Test
    public void testSmallLimitOpensOnlyLeadingPartition() throws Exception {
        assertMemoryLeak(() -> {
            createMultiPartitionTables(engine, sqlExecutionContext, 50, 100);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String condRightJoin = "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x >= $1 LIMIT 3";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                    continue;
                }
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] pair : new String[][]{
                        {RIGHT_JOIN + " LIMIT 3", "1\t1\n2\t2\n6\t1\n"},
                        {FULL_JOIN + " LIMIT 3", "1\t1\n2\t2\n3\tnull\n"},
                        {condRightJoin, "1\t1\n2\t2\n6\t1\n"},
                }) {
                    engine.releaseAllReaders();
                    try (RecordCursorFactory factory = select(pair[0])) {
                        assertReads(factory, pair[1], FIRST_RAMPED_FRAME, 1);
                    }
                    try (TableReader reader = engine.getReader("t")) {
                        Assert.assertEquals(50, reader.getPartitionCount());
                        Assert.assertEquals(1, reader.getOpenPartitionCount());
                    }
                }
            }
        });
    }

    @Test
    public void testSmallPartitionsScanMultipleLocalFramesWithinBudget() throws Exception {
        // 20 daily partitions of 4 rows each (< rampStartRows = 10): LIMIT 3 matches ids 1, 2 in
        // partition 0 and id 6 in partition 1 (8 scanned rows < 10), opening only 2 partitions.
        assertMemoryLeak(() -> {
            createMultiPartitionTables(engine, sqlExecutionContext, 20, 4);
            engine.releaseAllReaders();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 3")) {
                assertReads(factory, "1\t1\n2\t2\n6\t1\n", "4 4", 2);
            }
            try (TableReader reader = engine.getReader("t")) {
                Assert.assertEquals(20, reader.getPartitionCount());
                Assert.assertEquals(2, reader.getOpenPartitionCount());
            }
        });
    }

    @Test
    public void testToTopReplaysLocalFramesAndEscalatesCleanly() throws Exception {
        assertMemoryLeak(() -> {
            createMultiPartitionTables(engine, sqlExecutionContext, 20, 100);
            engine.releaseAllReaders();
            try (RecordCursorFactory factory = select(RIGHT_JOIN + " LIMIT 5")) {
                final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Pass 1 stops after 2 rows (still inside the first 10-row local frame).
                    final StringSink sink = new StringSink();
                    final Record record = cursor.getRecord();
                    for (int i = 0; i < 2; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.println(record, factory.getMetadata(), sink);
                    }
                    TestUtils.assertEquals("1\t1\n2\t2\n", sink);
                    Assert.assertEquals(FIRST_RAMPED_FRAME, scanFilter.frames());

                    // Pass 2 replays frame 0 and then reads past it (5th match is id=11 in frame 1),
                    // escalating to prepareForDispatch() without skipping or duplicating frame 0.
                    cursor.toTop();
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n7\t2\n11\t1\n");
                    Assert.assertTrue(scanFilter.frameCount() > 20);

                    // Pass 3 after escalation replays the full cached frame list cleanly.
                    cursor.toTop();
                    assertRows(factory, cursor, "1\t1\n2\t2\n6\t1\n7\t2\n11\t1\n");
                }
            }
        });
    }

    @Test
    public void testZeroFilterMatchesInFirstFrameEscalatesToParallel() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select(
                    "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x > 500 LIMIT 3"
            )) {
                assertReads(factory, "501\t1\n502\t2\n506\t1\n", RAMPED_FRAMES, -1);
            }
        });
    }

    private static void assertRows(RecordCursorFactory factory, RecordCursor cursor, String expected) {
        final StringSink sink = new StringSink();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, factory.getMetadata(), sink);
        }
        TestUtils.assertEquals(expected, sink);
    }

    private static int countRows(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        int count = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                count++;
            }
        }
        return count;
    }

    private static void createMultiPartitionTables(
            CairoEngine engine,
            SqlExecutionContext ctx,
            int partitionCount,
            int rowsPerPartition
    ) throws Exception {
        final long totalRows = (long) partitionCount * rowsPerPartition;
        final long stepUs = 86_400_000_000L / rowsPerPartition;
        engine.execute(
                "CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x,"
                        + " timestamp_sequence('2024-01-01'::TIMESTAMP, " + stepUs + "L) ts"
                        + " FROM long_sequence(" + totalRows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                ctx
        );
        engine.execute("CREATE TABLE w (k INT)", ctx);
        engine.execute("INSERT INTO w VALUES (1), (2), (7)", ctx);
    }

    private static RecordCursorFactory findScanFilter(RecordCursorFactory factory) {
        return findScanFilter(factory, sqlExecutionContext);
    }

    private static RecordCursorFactory findScanFilter(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final RecordCursorFactory[] found = new RecordCursorFactory[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AsyncJitFilteredRecordCursorFactory || p instanceof AsyncFilteredRecordCursorFactory) {
                    Assert.assertNull("one parallel filter", found[0]);
                    found[0] = (RecordCursorFactory) p;
                }
                return super.child(p);
            }
        };
        sink.of(factory, ctx);
        Assert.assertNotNull("no parallel filter under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    // reads every row of the factory, which returns the expected rows, and checks the page frames
    // of its parallel filter and, unless the expected count is -1, the frames that the owner reduced
    // before the read ended
    private void assertReads(RecordCursorFactory factory, String expectedRows, String expectedFrames, int expectedReducedFrameCount) throws Exception {
        final AsyncScanFilter scanFilter = new AsyncScanFilter(findScanFilter(factory));
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            assertRows(factory, cursor, expectedRows);
            Assert.assertEquals(expectedFrames, scanFilter.frames());
            if (expectedReducedFrameCount > -1) {
                Assert.assertEquals(expectedReducedFrameCount, reducedFrameCount.get());
            }
        }
    }

    private void createTables() throws Exception {
        createTables(1_000);
    }

    private void createTables(int rowCount) throws Exception {
        execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x, timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000) ts"
                + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE w (k INT)");
        execute("INSERT INTO w VALUES (1), (2), (7)");
    }

    // the page frames that the open cursor of a parallel filter lists, by their rows
    private record AsyncScanFilter(RecordCursorFactory factory) {
        int dispatchedTaskCount() {
            return factory instanceof AsyncJitFilteredRecordCursorFactory jit
                    ? jit.getDispatchedTaskCount()
                    : ((AsyncFilteredRecordCursorFactory) factory).getDispatchedTaskCount();
        }

        int frameCount() {
            return factory instanceof AsyncJitFilteredRecordCursorFactory jit
                    ? jit.getFrameCount()
                    : ((AsyncFilteredRecordCursorFactory) factory).getFrameCount();
        }

        String frames() {
            final StringSink sink = new StringSink();
            final int frameCount = frameCount();
            for (int i = 0; i < frameCount; i++) {
                if (i > 0) {
                    sink.put(' ');
                }
                sink.put(factory instanceof AsyncJitFilteredRecordCursorFactory jit
                        ? jit.getFrameRowCount(i)
                        : ((AsyncFilteredRecordCursorFactory) factory).getFrameRowCount(i));
            }
            return sink.toString();
        }
    }
}
