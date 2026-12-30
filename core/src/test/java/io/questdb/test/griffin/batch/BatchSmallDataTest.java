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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A step of a parallel plan that finds at most one batch of rows, 2_048, runs on the thread of the query alone and
 * launches no task; one that finds more shares them in morsels that follow their number, between no more drivers than
 * find one. The rows of each query come from legacy, and the launches from the runtime of the workers.
 */
public class BatchSmallDataTest extends AbstractCairoTest {
    private static final int MORSEL_ROWS = TableScan.MORSEL_ROW_LIMIT;

    @After
    @Override
    public void tearDown() throws Exception {
        testMicrosClock = defaultMicrosecondClock;
        super.tearDown();
    }

    @Test
    public void testBriefReadOfALargeTableRunsOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            // the first driver runs alone for a time, which does not pass
            setCurrentMicros(0);
            for (String sql : new String[]{
                    "SELECT * FROM t LIMIT 5",
                    "SELECT v FROM t LIMIT 100_000, 100_005",
                    "SELECT v + 1 w FROM t LIMIT 2_048",
                    "SELECT * FROM t WHERE v % 3 = 0 LIMIT 5",
                    "SELECT * FROM t WHERE v % 3 = 0 LIMIT 10, 15",
                    "SELECT * FROM t WHERE s = 's7' LIMIT 5",
                    "SELECT * FROM t WHERE s = 's7' AND v % 3 = 0 LIMIT 5",
                    "SELECT * FROM t WHERE s IN ('s7', 's9') LIMIT 5",
                    "SELECT * FROM t WHERE s = 's7' ORDER BY ts DESC LIMIT 5",
                    "SELECT v, row_number() OVER () n FROM t LIMIT 5",
                    "SELECT v FROM t UNION ALL SELECT -v FROM t LIMIT 5",
            }) {
                assertLaunches(true, sql, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 1, assertRows(sql, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
            }
        });
    }

    @Test
    public void testBriefReadThatWaitsRunsOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            final AtomicInteger waits = new AtomicInteger();
            // a wait takes longer than the first driver runs alone, whose own work takes no time
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                if (stage != BatchTestHooks.OPEN_STEP && waits.getAndDecrement() > 0) {
                    sink.accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                            setCurrentMicros(currentMicros + 1_000);
                            wake.run();
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_PROGRESS;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }
            });
            try {
                setCurrentMicros(0);
                for (String sql : new String[]{
                        "SELECT * FROM t LIMIT 5",
                        "SELECT * FROM t WHERE v % 3 = 0 LIMIT 5",
                        "SELECT * FROM t WHERE s = 's7' LIMIT 5",
                }) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    TestUtils.printSql(compiler, context, sql, expected);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int count = 0; count < 4; count++) {
                            waits.set(count);
                            // the columns of the filter, those of the rows it keeps, and then the others join the driver
                            assertLaunches(count < 3, expected.toString(), factory, context, runtime);
                            Assert.assertTrue(sql, waits.get() <= 0);
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
            }
        });
    }

    @Test
    public void testBriefReadThatFindsFewRowsGoesOnWithEveryDriver() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            for (String sql : new String[]{
                    // no filter reads 24 MB in the time that the first driver runs alone
                    "SELECT * FROM t WHERE v > 2_999_990 LIMIT 5",
                    "SELECT * FROM t WHERE v < 0 LIMIT 5",
                    "SELECT * FROM t WHERE v > 2_999_990 LIMIT 3, 7",
                    "SELECT v FROM t WHERE v % 1_000_000 = 999_999 LIMIT 5",
                    // these read more than a batch
                    "SELECT * FROM t WHERE v % 3 = 0 LIMIT 5_000, 5_005",
                    "SELECT v FROM t LIMIT 100_000",
                    "SELECT v FROM t WHERE v % 3 = 0 LIMIT -5",
            }) {
                assertLaunches(false, sql, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 5, assertRows(sql, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
            }
        });
    }

    @Test
    public void testBriefReadUnderAMemoryLimitRunsOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            engine.execute("CREATE TABLE p AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            setCurrentMicros(0);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
            for (String sql : new String[]{
                    "SELECT * FROM p LIMIT 5",
                    "SELECT * FROM p WHERE v % 3 = 0 LIMIT 5",
                    "SELECT * FROM p WHERE s = 's7' LIMIT 5",
            }) {
                assertLaunches(true, sql, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 1, assertRows(sql, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
            }
        });
    }

    @Test
    public void testBriefReadWithBoundsOfTheExecution() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            setCurrentMicros(0);
            final BindVariableService binds = context.getBindVariableService();
            for (String table : new String[]{"t", "(SELECT * FROM t WHERE v % 3 = 0)"}) {
                binds.clear();
                binds.setLong("n", 1);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT v FROM " + table + " LIMIT :n", context).getRecordCursorFactory()) {
                    // one factory: few rows, many, none, the last ones, and few again
                    for (long rows : new long[]{5, 100_000, 0, -5, 2_048, 2_049}) {
                        binds.setLong("n", rows);
                        context.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink expected = new StringSink();
                        TestUtils.printSql(compiler, context, "SELECT v FROM " + table + " LIMIT " + rows, expected);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final PlanAnalysis evidence;
                        try (BatchMetrics scope = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                            evidence = scope.metrics();
                        }
                        if (rows > 0) {
                            Assert.assertEquals(table + ", rows=" + rows, rows <= 2_048 ? 1 : 5, evidence.getMetric(Metric.ACTIVE_DRIVERS));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testDriversAndMorselsFollowTheRows() throws Exception {
        setServerFrameRows();
        makeDriversSlow();
        // the rows of a table, the morsels its drivers claim and the most drivers that find one, of 5: those of 4 workers
        // and that of the query's thread
        assertOnWorkers((engine, compiler, context, runtime) -> {
            final long[][] tables = isExplicitRead()
                    ? new long[][]{
                    {2_049, 1, 1}, {16_384, 1, 1}, {MORSEL_ROWS, 1, 1}, {MORSEL_ROWS + 1, 2, 2},
                    // each driver has a frame of its own
                    {1_000_000, 5 * MorselCutTest.countMorselsOf(MORSEL_ROWS, 200_000), 5},
                    {3_000_000, 5 * MorselCutTest.countMorselsOf(MORSEL_ROWS, 600_000), 5},
            }
                    : new long[][]{
                    {2_049, 1, 1}, {16_384, 1, 1}, {16_385, 2, 2}, {49_153, 4, 4},
                    // the drivers share frames of 1_000_000 rows, cut finer for medium tables
                    {1_000_000, MorselCutTest.countMorselsOf(SegmentInput.morselRows(1_000_000, MORSEL_ROWS, 5, false), 1_000_000), 5},
                    {3_000_000, 3 * MorselCutTest.countMorselsOf(MORSEL_ROWS, 1_000_000), 5},
            };
            for (long[] table : tables) {
                engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(" + table[0] + "))", context);
                assertDrivers("SELECT count(*) c FROM t WHERE v % 3 <> 0", table[1], (int) table[2], compiler, context);
                engine.execute("DROP TABLE t", context);
            }
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE big AS (SELECT (x % 10)::INT k, x w FROM long_sequence(5_000))", context);
            // each row meets many others, which makes the morsels no shorter; the rows of big are one morsel of its own drivers
            final int twentyKMorsels = isExplicitRead() ? 1 : 2;
            assertDrivers("SELECT count(*) c FROM t CROSS JOIN big WHERE t.v <= 20 AND big.w <= 9", twentyKMorsels + 1, twentyKMorsels, compiler, context);
            assertDrivers("SELECT sum(v / 3.0) s FROM t", 2, 2, compiler, context);
        });
    }

    @Test
    public void testEachStepOfSmallTablesRunsOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            for (String sql : new String[]{
                    "SELECT k, v FROM a WHERE v % 3 = 0 ORDER BY v",
                    "SELECT count(*), sum(v) FROM a WHERE v > 7",
                    "SELECT k, count(*) c, sum(v) s FROM a GROUP BY k ORDER BY k",
                    "SELECT s, count(*) c FROM (SELECT k, sum(v) % 5 s FROM a GROUP BY k) GROUP BY s ORDER BY s",
                    "SELECT k, s FROM (SELECT k, sum(v) s FROM a GROUP BY k) WHERE s > 50_000 ORDER BY k",
                    "SELECT DISTINCT k FROM a ORDER BY k",
                    "SELECT a.v, b.w FROM a JOIN b ON a.k = b.k ORDER BY a.v, b.w",
                    "SELECT a.v, b.w FROM a LEFT JOIN b ON a.k = b.k AND b.w > 3 ORDER BY a.v, b.w",
                    "SELECT a.v, b.w FROM a FULL JOIN b ON a.k = b.k AND b.w > 3 ORDER BY a.v, b.w",
                    "SELECT count(*), sum(a.v + b.w) FROM a CROSS JOIN b",
                    "SELECT count(*), sum(a.v) FROM a JOIN b ON a.v > b.w * 10",
                    "SELECT k, sum(v) s FROM (SELECT k, v FROM a UNION ALL SELECT k, w FROM b) GROUP BY k ORDER BY k",
                    "SELECT a.k, count(*) c FROM a JOIN (SELECT k, max(w) m FROM b GROUP BY k) d ON a.k = d.k GROUP BY a.k ORDER BY a.k",
            }) {
                assertLaunches(true, sql, engine, compiler, context, runtime);
            }
            // Queries whose work bound exceeds one batch or that open a shared result under explicit I/O stay on the
            // owner in mapped mode while explicit I/O dispatches them to a worker.
            for (String sql : new String[]{
                    "SELECT b.k, sum(a.v) s FROM a JOIN b ON a.k = b.k JOIN b c ON b.k = c.k GROUP BY b.k ORDER BY b.k",
                    // shared rows that their readers take as they come, and some that are stored
                    "SELECT a.k, sum(a.v) s FROM a JOIN b ON a.k = b.k GROUP BY a.k HAVING sum(a.v) > (SELECT sum(a.v) / 9 FROM a JOIN b ON a.k = b.k) ORDER BY a.k",
                    "WITH g AS (SELECT k, sum(v) s FROM a GROUP BY k) SELECT k FROM g WHERE s = (SELECT max(s) FROM g) ORDER BY k",
            }) {
                assertLaunches(!isExplicitRead(), sql, engine, compiler, context, runtime);
            }
        });
    }

    @Test
    public void testFewRowsOfAnIndexRunOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            for (String type : new String[]{"BITMAP", "POSTING"}) {
                // four days of 6_000 rows; 'x' has 24 rows of each, and 'y' some of the last day alone
                engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 250 = 0 THEN 'x' WHEN x > 23_990 THEN 'y' ELSE 'z' END::SYMBOL s,"
                        + " x v, timestamp_sequence('2024-01-01', 14_400_000) ts FROM long_sequence(24_000)), INDEX(s TYPE " + type + ")"
                        + " TIMESTAMP(ts) PARTITION BY DAY", context);
                final String few = "SELECT v FROM t WHERE s = 'x'";
                assertLaunches(true, few, engine, compiler, context, runtime);
                assertLaunches(true, "SELECT v FROM t WHERE s IN ('x', 'y')", engine, compiler, context, runtime);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", context);
                // a Parquet partition decodes its pages for the few rows, unless it has none of them
                assertLaunches(false, few, engine, compiler, context, runtime);
                assertLaunches(true, "SELECT v FROM t WHERE s = 'y'", engine, compiler, context, runtime);
                engine.execute("DROP TABLE t", context);
            }
        });
    }

    @Test
    public void testLimitOverBucketsEndsItsInput() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // In explicit I/O mode each of the 201 partitions is its own morsel (201 + 1 final bucket);
            // in mapped mode TableScan coalesces >= 64 small native partitions (4 morsels of 3, 94 of 2, 1 of 1 -> 99 + 1).
            engine.execute("CREATE TABLE t AS (SELECT x v, (x * 864_000_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final long fullMorsels = isExplicitRead() ? 201 + 1 : 99 + 1;
            for (String call : new String[]{"count(*)", "sum(v)"}) {
                final String sql = "SELECT ts, " + call + " c FROM t SAMPLE BY 1d";
                Assert.assertEquals(sql, fullMorsels, assertRows(sql, compiler, context).getMetric(Metric.MORSELS));
                // the third bucket ends in the fourth partition, and 5 drivers run up to 20 morsels ahead of the one the query
                // reads
                final long morsels = assertRows(sql + " LIMIT 3", compiler, context).getMetric(Metric.MORSELS);
                Assert.assertTrue(sql + ", morsels=" + morsels, morsels <= 4 + 20);
            }
        });
    }

    @Test
    public void testMorselsOverBucketsAreThoseOfAnyScan() throws Exception {
        setServerFrameRows();
        makeDriversSlow();
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // one partition in 3 frames of 1_000_000 rows; the last bucket goes out after them in a morsel of its own
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v, (x * 10_000)::TIMESTAMP ts FROM long_sequence(3_000_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            // explicit reads cut the partition for 5 drivers
            final long morsels = isExplicitRead() ? 5 * MorselCutTest.countMorselsOf(MORSEL_ROWS, 600_000) : 3 * MorselCutTest.countMorselsOf(MORSEL_ROWS, 1_000_000);
            for (String sql : new String[]{
                    // the count looks at the rows where a bucket may end
                    "SELECT ts, count(*) c FROM t SAMPLE BY 1h",
                    "SELECT timestamp_floor('1h', ts) b, count(*) c, count(*) + 1 d FROM t GROUP BY b ORDER BY b",
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h",
                    "SELECT ts, count(*) c, sum(v) s FROM t SAMPLE BY 1h",
                    "SELECT ts, count(*) FILTER (WHERE v % 3 = 0) c FROM t SAMPLE BY 1h",
                    "SELECT ts, count(*) c FROM t WHERE v % 3 = 0 SAMPLE BY 1h",
            }) {
                assertDrivers(sql, morsels + 1, 5, compiler, context);
            }
            // the drivers order the groups, and one more morsel reads the few of them
            assertDrivers("SELECT ts, k, count(*) c FROM t SAMPLE BY 1h ORDER BY ts, k", morsels + 1 + 1, 5, compiler, context);
        });
    }

    @Test
    public void testOneFrameNeedsNoDriver() throws Exception {
        // a table of one frame and one batch: the thread of the query runs the filters and projections over its pages
        setServerFrameRows();
        assertOnWorkers((engine, compiler, context, runtime) -> {
            for (int rows : new int[]{1, 10, 2_048}) {
                engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x % 7 = 0 THEN NULL ELSE x::INT END i, x / 4.0 d, "
                        + "CASE WHEN x % 5 = 0 THEN NULL ELSE 's' || x % 3 END::SYMBOL s, CASE WHEN x % 6 = 0 THEN NULL ELSE 'a text of row ' || x END::VARCHAR v, "
                        + "CASE WHEN x % 4 = 0 THEN '' ELSE 'r' || x END u, x % 2 = 0 b, ARRAY[x::DOUBLE, 0.5] a, rnd_bin(3, 9, 2) bin, (x * 1_000)::TIMESTAMP ts "
                        + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                // no row of the frame has a value of it
                engine.execute("ALTER TABLE t ADD COLUMN late VARCHAR", context);
                for (String sql : new String[]{
                        "SELECT * FROM t",
                        "SELECT s, u, v FROM t",
                        "SELECT id * 2 + i x, upper(v) w, s FROM t",
                        "SELECT * FROM t WHERE i > 0",
                        "SELECT * FROM t WHERE i < 0",
                        "SELECT id FROM t WHERE s = 's1'",
                        "SELECT s, v, d FROM t WHERE s IN ('s2', NULL) AND id <> 2",
                        "SELECT s, late, u || v w FROM t WHERE v IS NULL OR id < 9",
                        "SELECT id + i x, late || 'z' w FROM t WHERE d > 0.3 AND u <> ''",
                        "SELECT id FROM t WHERE late IS NOT NULL",
                        "SELECT id, s FROM t WHERE id > 0 LIMIT 3",
                        "SELECT id, s, v FROM t WHERE id > 0 LIMIT -3",
                        "SELECT * FROM t LIMIT 5",
                        "SELECT * FROM t LIMIT 2, 7",
                        "SELECT * FROM t LIMIT -5",
                        "SELECT * FROM t LIMIT -7, -2",
                }) {
                    final PlanAnalysis evidence = assertRowsNoLaunches(sql, compiler, context, runtime);
                    Assert.assertTrue(sql + ", drivers=" + evidence.getMetric(Metric.ACTIVE_DRIVERS), evidence.getMetric(Metric.ACTIVE_DRIVERS) <= 1);
                    Assert.assertTrue(sql + ", morsels=" + evidence.getMetric(Metric.MORSELS), evidence.getMetric(Metric.MORSELS) <= 1);
                    if (!isExplicitRead()) {
                        // Single-frame mapped reads run directly on driver 0 via MorselSource.tryBindSingleFrame
                        // with zero fiber launches, zero BufferPool allocations, and zero FrameStorages.
                        Assert.assertEquals(sql + ", freshColumns", 0, evidence.getMetric(Metric.FRESH_COLUMNS));
                        Assert.assertEquals(sql + ", freshMappings", 0, evidence.getMetric(Metric.FRESH_MAPPINGS));
                        Assert.assertEquals(sql + ", builtStorages", 0, evidence.getMetric(Metric.BUILT_STORAGES));
                    }
                }
                engine.execute("DROP TABLE t", context);
            }
        });
    }

    @Test
    public void testOneFrameServesItsPagesAndSymbols() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('s' || x % 3)::SYMBOL s FROM long_sequence(9))", context);
            // touch() reads the page frames of the scan in place of its rows
            assertRows("SELECT touch(SELECT * FROM t)", compiler, context);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT id, s FROM t WHERE id > 1", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    final SymbolTable symbols = cursor.newSymbolTable(1);
                    try {
                        for (int id = 2; id < 10; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, record.getLong(0));
                            TestUtils.assertEquals("s" + id % 3, cursor.getSymbolTable(1).valueOf(record.getInt(1)));
                            TestUtils.assertEquals("s" + id % 3, symbols.valueOf(record.getInt(1)));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        Misc.freeIfCloseable(symbols);
                    }
                }
            }
        });
    }

    /**
     * The first driver reads the buckets of all its morsels as those of one, until the others join it: between two of its
     * morsels, or in one whose groups take several batches. A bucket may go on where they join.
     */
    @Test
    public void testOthersJoinADriverOfBucketsAtAnyTime() throws Exception {
        if (isExplicitRead()) {
            // Explicit IO scans read frames asynchronously across workers instead of CPU-leading on one driver.
            return;
        }
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // the partitions are 28 morsels
            engine.execute("CREATE TABLE t AS (SELECT (x % 3)::INT k, x v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // no time passes until a driver looked at the clock so many times, and a second for each look from there on
            final AtomicLong looksLeft = new AtomicLong();
            testMicrosClock = () -> Math.max(0, -looksLeft.getAndDecrement()) * 1_000_000;
            for (String sql : new String[]{
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 7h",
                    "SELECT ts, sum(v) s, first(v) f, last(v) l FROM t SAMPLE BY 11s",
                    "SELECT ts, k, sum(v) s, string_distinct_agg(k::STRING, ',') a FROM t SAMPLE BY 1h",
                    "SELECT ts, count(*) c FROM t WHERE v % 7 = 0 SAMPLE BY 1m LIMIT 1_000",
            }) {
                context.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                TestUtils.printSql(compiler, context, sql, expected);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    int joined = 0;
                    boolean hasLed = false;
                    for (int looks = 0; !hasLed; looks++) {
                        looksLeft.set(looks);
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                        }
                        hasLed = launches == runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        joined += hasLed ? 0 : 1;
                    }
                    Assert.assertTrue(sql + ", joined=" + joined, joined > 10);
                }
            }
        });
    }

    @Test
    public void testSmallJoinedToManyRows() throws Exception {
        // the probe has few rows, and each finds many
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE big AS (SELECT (x % 10)::INT k, x w FROM long_sequence(5_000))", context);
            assertLaunches(false, "SELECT /*+ leading(a big) */ a.v, count(*) c, sum(big.w) s FROM a JOIN big ON a.k = big.k WHERE a.v <= 20 GROUP BY a.v ORDER BY a.v",
                    engine, compiler, context, runtime);
            // the rows of the probe are one morsel, whatever each of them costs, as they are one row group in DuckDB
            assertLaunches(true, "SELECT count(*), sum(a.v + big.w) FROM a CROSS JOIN big WHERE a.v <= 20", engine, compiler, context, runtime);
        });
    }

    @Test
    public void testSpliceJoinOfSeveralRangesRunsOnTheThreadOfTheQuery() throws Exception {
        // ranges of time with at most 50 rows of either side, so the join takes several rounds
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x id, (x % 7)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(500))"
                        + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            for (String sql : new String[]{
                    "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k)",
                    "SELECT m.id, s.id FROM m SPLICE JOIN s",
                    "SELECT count(*), sum(m.id) a, sum(s.id) b FROM m SPLICE JOIN s ON (k)",
                    // its phases come before and behind those of other inputs
                    "SELECT id FROM m UNION ALL SELECT s.id FROM m SPLICE JOIN s ON (k) UNION ALL SELECT id FROM s",
                    // the first driver leads the others, and does not find the rows in the first round
                    "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 400 LIMIT 5"
            }) {
                assertLaunches(true, sql, engine, compiler, context, runtime);
            }
            // more rows than one thread takes alone: the first driver leads for a time that does not pass
            for (String table : new String[]{"m", "s"}) {
                engine.execute("INSERT INTO " + table + " SELECT 500 + x, x % 7, ((500 + x) * 1_000_000)::TIMESTAMP FROM long_sequence(9_500)", context);
            }
            setCurrentMicros(0);
            for (String sql : new String[]{
                    "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 9_000 LIMIT 5",
                    "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 20_000 LIMIT 5"
            }) {
                assertLaunches(true, sql, engine, compiler, context, runtime);
            }
        });
    }

    /**
     * The first driver leads the others for 50 us of its own time, and counts it once where it stops for the next phase: the
     * time jumps once while the query runs, at each of its looks at the clock in turn.
     */
    @Test
    public void testTheTimeOfALeadingDriverCountsOnce() throws Exception {
        if (isExplicitRead()) {
            return;
        }
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE t AS (SELECT x v FROM long_sequence(50_000))", context);
            engine.execute("CREATE TABLE g AS (SELECT 5 k FROM long_sequence(500))", context);
            // the consumer prepares the groups once the driver read the rows of t
            final String sql = "SELECT v FROM t WHERE v < 0 UNION ALL SELECT k FROM g GROUP BY k LIMIT 1";
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicLong looksLeft = new AtomicLong();
            final AtomicLong jump = new AtomicLong();
            testMicrosClock = () -> looksLeft.getAndDecrement() > 0 ? 0 : jump.get();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int micros : new int[]{30, 60}) {
                    jump.set(micros);
                    int joined = 0;
                    boolean hasJumped = true;
                    for (int looks = 0; hasJumped; looks++) {
                        looksLeft.set(looks);
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor("v\n5\n", cursor, factory.getMetadata(), true, new StringSink());
                        }
                        hasJumped = looksLeft.get() < 0;
                        joined += launches == runtime.getLaunchCount(LaunchResult.LAUNCHED) ? 0 : 1;
                    }
                    Assert.assertEquals(micros + " us, joined=" + joined, micros > 50, joined > 0);
                }
            }
        });
    }

    @Test
    public void testTableGrowsPastOneBatch() throws Exception {
        // one compiled query over a table of a batch of rows, then of one row more, then of none
        setServerFrameRows();
        makeDriversSlow();
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(2_048))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT count(*), sum(v) FROM t WHERE v > 0", context).getRecordCursorFactory()) {
                assertLaunches(true, "count\tsum\n2048\t2098176\n", factory, context, runtime);
                // 2_049 rows fits in one 16_384-row mapped morsel (zero launches in mmap), while explicit I/O
                // dispatches non-small scans (> 1 batch) to a worker.
                engine.execute("INSERT INTO t VALUES (1, 2_049)", context);
                assertLaunches(!isExplicitRead(), "count\tsum\n2049\t2100225\n", factory, context, runtime);
                // Growing past one morsel (16_385 rows) spawns parallel workers
                engine.execute("INSERT INTO t SELECT ((x + 2_049) % 10)::INT, x + 2_049 FROM long_sequence(14_336)", context);
                assertLaunches(false, "count\tsum\n16385\t134242305\n", factory, context, runtime);
                engine.execute("TRUNCATE TABLE t", context);
                assertLaunches(true, "count\tsum\n0\tnull\n", factory, context, runtime);
            }
            // the thread of the query reads one batch itself on driver 0 (0 launches), and drivers read more rows, other frames and none
            engine.execute("CREATE TABLE d (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final int oneBatchDrivers = 1;
            try (RecordCursorFactory factory = compiler.compile("SELECT v FROM d WHERE v % 1_000 = 7", context).getRecordCursorFactory()) {
                assertDrivers(1, "v\n", factory, context);
                engine.execute("INSERT INTO d SELECT x, x::TIMESTAMP FROM long_sequence(2_048)", context);
                final long launchesBeforeOneBatch = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                assertDrivers(oneBatchDrivers, "v\n7\n1007\n2007\n", factory, context);
                Assert.assertEquals(launchesBeforeOneBatch, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                engine.execute("INSERT INTO d VALUES (2_049, 2_049::TIMESTAMP)", context);
                assertDrivers(1, "v\n7\n1007\n2007\n", factory, context);
                engine.execute("TRUNCATE TABLE d", context);
                engine.execute("INSERT INTO d VALUES (7, 0::TIMESTAMP), (3_007, '1970-01-02')", context);
                assertDrivers(1, "v\n7\n3007\n", factory, context);
                engine.execute("ALTER TABLE d DROP PARTITION LIST '1970-01-01'", context);
                final long launchesBeforeLastPartition = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                assertDrivers(oneBatchDrivers, "v\n3007\n", factory, context);
                Assert.assertEquals(launchesBeforeLastPartition, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            }
        });
    }

    @Test
    public void testWaitingReadsOfSmallTableRunOnWorkers() throws Exception {
        // the reads of a scan of explicit reads wait for a device, so the drivers share a few rows of many partitions
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE p AS (SELECT x v, (x * 86_400_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY", context);
            assertLaunches(false, "SELECT count(*), sum(v) FROM p WHERE v > 2", engine, compiler, context, runtime);
        });
    }

    /**
     * Expects {@code expected} from {@code factory}, twice from one cursor, and {@code drivers} drivers in all.
     */
    private static void assertDrivers(int drivers, String expected, RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final PlanAnalysis evidence;
        try (BatchMetrics scope = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            cursor.toTop();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            evidence = scope.metrics();
        }
        Assert.assertEquals(expected, drivers, evidence.getMetric(Metric.ACTIVE_DRIVERS));
    }

    /**
     * Expects the rows of legacy from drivers that complete {@code morsels} morsels in all, and {@code drivers} of them in
     * the step that runs the most.
     */
    private static void assertDrivers(String sql, long morsels, int drivers, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final PlanAnalysis evidence = assertRows(sql, compiler, context);
        Assert.assertEquals(sql, morsels, evidence.getMetric(Metric.MORSELS));
        Assert.assertEquals(sql, drivers, evidence.getMetric(Metric.ACTIVE_DRIVERS));
    }

    /**
     * Creates a table of 3,000,000 rows in 3 partitions with an index of 100 symbols, each of which has a row in 100.
     */
    private static void createIndexed(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE t AS (SELECT x v, ('s' || x % 100)::SYMBOL s, ((x - 1) * 86_400)::TIMESTAMP ts FROM long_sequence(3_000_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
    }

    /**
     * Runs {@code sql} on both engines, and with {@code isOnOwner} expects the batch engine to launch no task, and to
     * launch some once the data counts as large; it launches some at once otherwise.
     */
    private static void assertLaunches(boolean isOnOwner, String sql, CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context,
                                       FiberRuntime runtime) throws Exception {
        context.setQueryEngine(QueryEngine.LEGACY);
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            assertLaunches(isOnOwner, expected.toString(), factory, context, runtime);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                assertLaunches(false, expected.toString(), factory, context, runtime);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }
    }

    private static void assertLaunches(boolean isOnOwner, String expected, RecordCursorFactory factory, SqlExecutionContext context,
                                       FiberRuntime runtime) throws SqlException {
        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
        try (RecordCursor cursor = factory.getCursor(context)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        }
        Assert.assertEquals(expected, isOnOwner, launches == runtime.getLaunchCount(LaunchResult.LAUNCHED));
    }

    private static void assertOnWorkers(WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-small-data", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT (x % 10)::INT k, x v FROM long_sequence(1_000))", context);
                engine.execute("CREATE TABLE b AS (SELECT (x % 7)::INT k, x w FROM long_sequence(14))", context);
                test.run(engine, compiler, context, pool.getFiberRuntime());
            }, configuration, LOG);
        });
    }

    /**
     * Has each look at the clock take a millisecond, so that a driver that leads others is too slow to read the rest of a
     * few rows alone, and the others join it after its first morsel.
     */
    private static void makeDriversSlow() {
        final AtomicLong micros = new AtomicLong();
        testMicrosClock = () -> micros.addAndGet(1_000);
    }

    /**
     * Expects the rows of legacy from the batch engine, and returns what its execution cost.
     */
    private static PlanAnalysis assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        return assertRowsNoLaunches(sql, compiler, context, null);
    }

    private static PlanAnalysis assertRowsNoLaunches(String sql, SqlCompiler compiler, SqlExecutionContext context,
                                                     FiberRuntime runtime) throws SqlException {
        context.setQueryEngine(QueryEngine.LEGACY);
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final long launches = runtime != null ? runtime.getLaunchCount(LaunchResult.LAUNCHED) : 0;
        final PlanAnalysis evidence;
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (BatchMetrics scope = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                evidence = scope.metrics();
            }
        }
        if (runtime != null) {
            Assert.assertEquals(sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
        }
        return evidence;
    }

    private static boolean isExplicitRead() {
        return configuration.getBatchReadMode().isExplicit();
    }

    /**
     * Sets the frames of the server's defaults: one for each driver, of 100_000 rows or more.
     */
    private static void setServerFrameRows() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
