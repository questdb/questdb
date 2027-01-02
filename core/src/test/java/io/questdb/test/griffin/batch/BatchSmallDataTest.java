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
import io.questdb.cairo.CursorPrinter;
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
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A step of a parallel plan that finds at most one batch of rows, 2_048, runs on the thread of the query alone and
 * launches no task; one that finds more shares them in morsels that follow their number, between no more drivers than
 * find one. Each query is verified against independently computed expected rows, and the launches come from the
 * runtime of the workers.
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
            final String[][] cases = {
                    {"SELECT * FROM t LIMIT 5", expectedIndexedRows(1, 5, 1)},
                    {"SELECT v FROM t LIMIT 100_000, 100_005", expectedLongCol("v", 100_001, 5, 1)},
                    {"SELECT v + 1 w FROM t LIMIT 2_048", expectedLongCol("w", 2, 2_048, 1)},
                    {"SELECT * FROM t WHERE v % 3 = 0 LIMIT 5", expectedIndexedRows(3, 5, 3)},
                    {"SELECT * FROM t WHERE v % 3 = 0 LIMIT 10, 15", expectedIndexedRows(33, 5, 3)},
                    {"SELECT * FROM t WHERE s = 's7' LIMIT 5", expectedIndexedRows(7, 5, 100)},
                    {"SELECT * FROM t WHERE s = 's7' AND v % 3 = 0 LIMIT 5", expectedIndexedRows(207, 5, 300)},
                    {"SELECT * FROM t WHERE s IN ('s7', 's9') LIMIT 5", expectedIndexedList(7, 9, 107, 109, 207)},
                    {"SELECT * FROM t WHERE s = 's7' ORDER BY ts DESC LIMIT 5", expectedIndexedList(2_999_907, 2_999_807, 2_999_707, 2_999_607, 2_999_507)},
                    {"SELECT v, row_number() OVER () n FROM t LIMIT 5", "v\tn\n1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n"},
                    {"SELECT v FROM t UNION ALL SELECT -v FROM t LIMIT 5", "v\n1\n2\n3\n4\n5\n"},
            };
            for (String[] entry : cases) {
                final String sql = entry[0];
                final String expected = entry[1];
                assertLaunches(true, sql, expected, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 1, assertRows(sql, expected, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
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
                final String[][] cases = {
                        {"SELECT * FROM t LIMIT 5", expectedIndexedRows(1, 5, 1)},
                        {"SELECT * FROM t WHERE v % 3 = 0 LIMIT 5", expectedIndexedRows(3, 5, 3)},
                        {"SELECT * FROM t WHERE s = 's7' LIMIT 5", expectedIndexedRows(7, 5, 100)},
                };
                context.setQueryEngine(QueryEngine.BATCH);
                for (String[] entry : cases) {
                    final String sql = entry[0];
                    final String expected = entry[1];
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int count = 0; count < 4; count++) {
                            waits.set(count);
                            // the columns of the filter, those of the rows it keeps, and then the others join the driver
                            assertLaunches(count < 3, expected, factory, context, runtime);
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
            final String[][] cases = {
                    // no filter reads 24 MB in the time that the first driver runs alone
                    {"SELECT * FROM t WHERE v > 2_999_990 LIMIT 5", expectedIndexedRows(2_999_991, 5, 1)},
                    {"SELECT * FROM t WHERE v < 0 LIMIT 5", "v\ts\tts\n"},
                    {"SELECT * FROM t WHERE v > 2_999_990 LIMIT 3, 7", expectedIndexedRows(2_999_994, 4, 1)},
                    {"SELECT v FROM t WHERE v % 1_000_000 = 999_999 LIMIT 5", "v\n999999\n1999999\n2999999\n"},
                    // these read more than a batch
                    {"SELECT * FROM t WHERE v % 3 = 0 LIMIT 5_000, 5_005", expectedIndexedRows(15_003, 5, 3)},
                    {"SELECT v FROM t LIMIT 100_000", expectedLongCol("v", 1, 100_000, 1)},
                    {"SELECT v FROM t WHERE v % 3 = 0 LIMIT -5", expectedLongCol("v", 2_999_988, 5, 3)},
            };
            for (String[] entry : cases) {
                final String sql = entry[0];
                final String expected = entry[1];
                assertLaunches(false, sql, expected, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 5, assertRows(sql, expected, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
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
            final String[][] cases = {
                    {"SELECT * FROM p LIMIT 5", expectedIndexedRows(1, 5, 1)},
                    {"SELECT * FROM p WHERE v % 3 = 0 LIMIT 5", expectedIndexedRows(3, 5, 3)},
                    {"SELECT * FROM p WHERE s = 's7' LIMIT 5", expectedIndexedRows(7, 5, 100)},
            };
            for (String[] entry : cases) {
                final String sql = entry[0];
                final String expected = entry[1];
                assertLaunches(true, sql, expected, engine, compiler, context, runtime);
                Assert.assertEquals(sql, 1, assertRows(sql, expected, compiler, context).getMetric(Metric.ACTIVE_DRIVERS));
            }
        });
    }

    @Test
    public void testBriefReadWithBoundsOfTheExecution() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            createIndexed(engine, context);
            setCurrentMicros(0);
            final BindVariableService binds = context.getBindVariableService();
            final String[] tables = {"t", "(SELECT * FROM t WHERE v % 3 = 0)"};
            final long[] steps = {1L, 3L};
            final long[] totals = {3_000_000L, 1_000_000L};
            for (int t = 0; t < tables.length; t++) {
                final String table = tables[t];
                final long step = steps[t];
                final long total = totals[t];
                binds.clear();
                binds.setLong("n", 1);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT v FROM " + table + " LIMIT :n", context).getRecordCursorFactory()) {
                    // one factory: few rows, many, none, the last ones, and few again
                    for (long rows : new long[]{5, 100_000, 0, -5, 2_048, 2_049}) {
                        binds.setLong("n", rows);
                        final String expected = expectedLimitV(total, step, rows);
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
                final long n = table[0];
                engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(" + n + "))", context);
                assertDrivers("SELECT count(*) c FROM t WHERE v % 3 <> 0", "c\n" + (n - n / 3) + "\n", table[1], (int) table[2], compiler, context);
                engine.execute("DROP TABLE t", context);
            }
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE big AS (SELECT (x % 10)::INT k, x w FROM long_sequence(5_000))", context);
            // each row meets many others, which makes the morsels no shorter; the rows of big are one morsel of its own drivers
            final int twentyKMorsels = isExplicitRead() ? 1 : 2;
            assertDrivers("SELECT count(*) c FROM t CROSS JOIN big WHERE t.v <= 20 AND big.w <= 9", "c\n180\n", twentyKMorsels + 1, twentyKMorsels, compiler, context);
            final String sumSql = "SELECT sum(v / 3.0) s FROM t";
            context.setQueryEngine(QueryEngine.BATCH);
            final PlanAnalysis sumEvidence;
            try (RecordCursorFactory factory = compiler.compile(sumSql, context).getRecordCursorFactory();
                 BatchMetrics scope = BatchMetrics.open();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(66_670_000.0, cursor.getRecord().getDouble(0), 1e-4);
                Assert.assertFalse(cursor.hasNext());
                sumEvidence = scope.metrics();
            }
            Assert.assertEquals(sumSql, 2, sumEvidence.getMetric(Metric.MORSELS));
            Assert.assertEquals(sumSql, 2, sumEvidence.getMetric(Metric.ACTIVE_DRIVERS));
        });
    }

    @Test
    public void testEachStepOfSmallTablesRunsOnTheThreadOfTheQuery() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            final String[][] ownerCases = {
                    {"SELECT k, v FROM a WHERE v % 3 = 0 ORDER BY v", expectedAMod3()},
                    {"SELECT count(*), sum(v) FROM a WHERE v > 7", "count\tsum\n993\t500472\n"},
                    {"SELECT k, count(*) c, sum(v) s FROM a GROUP BY k ORDER BY k", expectedAGroupBy()},
                    {"SELECT s, count(*) c FROM (SELECT k, sum(v) % 5 s FROM a GROUP BY k) GROUP BY s ORDER BY s", "s\tc\n0\t10\n"},
                    {"SELECT k, s FROM (SELECT k, sum(v) s FROM a GROUP BY k) WHERE s > 50_000 ORDER BY k", "k\ts\n0\t50500\n6\t50100\n7\t50200\n8\t50300\n9\t50400\n"},
                    {"SELECT DISTINCT k FROM a ORDER BY k", "k\n0\n1\n2\n3\n4\n5\n6\n7\n8\n9\n"},
                    {"SELECT a.v, b.w FROM a JOIN b ON a.k = b.k ORDER BY a.v, b.w", expectedAJoinB(0)},
                    {"SELECT a.v, b.w FROM a LEFT JOIN b ON a.k = b.k AND b.w > 3 ORDER BY a.v, b.w", expectedAJoinB(1)},
                    {"SELECT a.v, b.w FROM a FULL JOIN b ON a.k = b.k AND b.w > 3 ORDER BY a.v, b.w", expectedAJoinB(2)},
                    {"SELECT count(*), sum(a.v + b.w) FROM a CROSS JOIN b", "count\tsum\n14000\t7112000\n"},
                    {"SELECT count(*), sum(a.v) FROM a JOIN b ON a.v > b.w * 10", expectedARangeJoinB()},
                    {"SELECT k, sum(v) s FROM (SELECT k, v FROM a UNION ALL SELECT k, w FROM b) GROUP BY k ORDER BY k", expectedAUnionAllB()},
                    {"SELECT a.k, count(*) c FROM a JOIN (SELECT k, max(w) m FROM b GROUP BY k) d ON a.k = d.k GROUP BY a.k ORDER BY a.k", "k\tc\n0\t100\n1\t100\n2\t100\n3\t100\n4\t100\n5\t100\n6\t100\n"},
            };
            for (String[] entry : ownerCases) {
                assertLaunches(true, entry[0], entry[1], engine, compiler, context, runtime);
            }
            // Queries whose work bound exceeds one batch or that open a shared result under explicit I/O stay on the
            // owner in mapped mode while explicit I/O dispatches them to a worker.
            final String[][] sharedCases = {
                    {"SELECT b.k, sum(a.v) s FROM a JOIN b ON a.k = b.k JOIN b c ON b.k = c.k GROUP BY b.k ORDER BY b.k", expectedAJoinBB()},
                    // shared rows that their readers take as they come, and some that are stored
                    {"SELECT a.k, sum(a.v) s FROM a JOIN b ON a.k = b.k GROUP BY a.k HAVING sum(a.v) > (SELECT sum(a.v) / 9 FROM a JOIN b ON a.k = b.k) ORDER BY a.k", expectedAJoinBHaving()},
                    {"WITH g AS (SELECT k, sum(v) s FROM a GROUP BY k) SELECT k FROM g WHERE s = (SELECT max(s) FROM g) ORDER BY k", "k\n0\n"},
            };
            for (String[] entry : sharedCases) {
                assertLaunches(!isExplicitRead(), entry[0], entry[1], engine, compiler, context, runtime);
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
                final String expectedX = expectedLongCol("v", 250, 96, 250);
                final String expectedY = expectedLongCol("v", 23_991, 9, 1);
                final String expectedXY = expectedIndexXY();
                assertLaunches(true, few, expectedX, engine, compiler, context, runtime);
                assertLaunches(true, "SELECT v FROM t WHERE s IN ('x', 'y')", expectedXY, engine, compiler, context, runtime);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", context);
                // a Parquet partition decodes its pages for the few rows, unless it has none of them
                assertLaunches(false, few, expectedX, engine, compiler, context, runtime);
                assertLaunches(true, "SELECT v FROM t WHERE s = 'y'", expectedY, engine, compiler, context, runtime);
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
                final boolean isSum = call.equals("sum(v)");
                final String sql = "SELECT ts, " + call + " c FROM t SAMPLE BY 1d";
                Assert.assertEquals(sql, fullMorsels, assertRows(sql, expectedDailyBuckets(201, isSum), compiler, context).getMetric(Metric.MORSELS));
                // the third bucket ends in the fourth partition, and 5 drivers run up to 20 morsels ahead of the one the query
                // reads
                final long morsels = assertRows(sql + " LIMIT 3", expectedDailyBuckets(3, isSum), compiler, context).getMetric(Metric.MORSELS);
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
            final String[][] cases = {
                    // the count looks at the rows where a bucket may end
                    {"SELECT ts, count(*) c FROM t SAMPLE BY 1h", expectedHourlyBuckets(0)},
                    {"SELECT timestamp_floor('1h', ts) b, count(*) c, count(*) + 1 d FROM t GROUP BY b ORDER BY b", expectedHourlyBuckets(1)},
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h", expectedHourlyBuckets(2)},
                    {"SELECT ts, count(*) c, sum(v) s FROM t SAMPLE BY 1h", expectedHourlyBuckets(3)},
                    {"SELECT ts, count(*) FILTER (WHERE v % 3 = 0) c FROM t SAMPLE BY 1h", expectedHourlyBuckets(4)},
                    {"SELECT ts, count(*) c FROM t WHERE v % 3 = 0 SAMPLE BY 1h", expectedHourlyBuckets(4)},
            };
            for (String[] entry : cases) {
                assertDrivers(entry[0], entry[1], morsels + 1, 5, compiler, context);
            }
            // the drivers order the groups, and one more morsel reads the few of them
            assertDrivers("SELECT ts, k, count(*) c FROM t SAMPLE BY 1h ORDER BY ts, k", expectedHourlyKeyedBuckets(), morsels + 1 + 1, 5, compiler, context);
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
                final String[] queries = {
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
                };
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    // Obtain baseline output on BATCH via the general shared-driver path (bypassing single-frame fast path)
                    // for queries projecting rnd_bin, and independently derived exact output for all deterministic queries.
                    final String expected;
                    final String deterministic = expectedOneFrameQuery(q, rows);
                    if (deterministic != null) {
                        expected = deterministic;
                    } else {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        try {
                            context.setQueryEngine(QueryEngine.BATCH);
                            final StringSink baseline = new StringSink();
                            TestUtils.printSql(compiler, context, sql, baseline);
                            expected = baseline.toString();
                        } finally {
                            engine.getBatchTestHooks().setSmallDataShared(false);
                        }
                        Assert.assertEquals(sql + " row count", expectedOneFrameStarRowCount(q, rows) + 1, expected.lines().count());
                    }
                    final PlanAnalysis evidence = assertRowsNoLaunches(sql, expected, compiler, context, runtime);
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
            assertRows("SELECT touch(SELECT * FROM t)", "touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n", compiler, context);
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
            final String[] queries = {
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 7h",
                    "SELECT ts, sum(v) s, first(v) f, last(v) l FROM t SAMPLE BY 11s",
                    "SELECT ts, k, sum(v) s, string_distinct_agg(k::STRING, ',') a FROM t SAMPLE BY 1h",
                    "SELECT ts, count(*) c FROM t WHERE v % 7 = 0 SAMPLE BY 1m LIMIT 1_000",
            };
            final String[] expectedOutputs = {
                    expectedJoinDriver7h(),
                    expectedJoinDriver11s(),
                    expectedJoinDriver1hCanonical(),
                    expectedJoinDriver1m(),
            };
            context.setQueryEngine(QueryEngine.BATCH);
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedOutputs[q];
                final boolean isKeyedUnordered = q == 2;
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    int joined = 0;
                    boolean hasLed = false;
                    for (int looks = 0; !hasLed; looks++) {
                        looksLeft.set(looks);
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            if (isKeyedUnordered) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                TestUtils.assertEquals(sql, expected, canonicalizeHourlyKeyedBuckets(actual.toString()));
                            } else {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                            }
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
                    expectedSmallJoinBig(), engine, compiler, context, runtime);
            // the rows of the probe are one morsel, whatever each of them costs, as they are one row group in DuckDB
            assertLaunches(true, "SELECT count(*), sum(a.v + big.w) FROM a CROSS JOIN big WHERE a.v <= 20",
                    "count\tsum\n100000\t251100000\n", engine, compiler, context, runtime);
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
            final String expectedPairs500 = expectedSplicePairs(1, 500);
            final String[][] firstCases = {
                    {"SELECT m.id, s.id FROM m SPLICE JOIN s ON (k)", expectedPairs500},
                    {"SELECT m.id, s.id FROM m SPLICE JOIN s", expectedPairs500},
                    {"SELECT count(*), sum(m.id) a, sum(s.id) b FROM m SPLICE JOIN s ON (k)", "count\ta\tb\n500\t125250\t125250\n"},
                    // its phases come before and behind those of other inputs
                    {"SELECT id FROM m UNION ALL SELECT s.id FROM m SPLICE JOIN s ON (k) UNION ALL SELECT id FROM s", expectedSpliceUnion(500)},
                    // the first driver leads the others, and does not find the rows in the first round
                    {"SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 400 LIMIT 5", expectedSplicePairs(401, 405)},
            };
            for (String[] entry : firstCases) {
                assertLaunches(true, entry[0], entry[1], engine, compiler, context, runtime);
            }
            // more rows than one thread takes alone: the first driver leads for a time that does not pass
            for (String table : new String[]{"m", "s"}) {
                engine.execute("INSERT INTO " + table + " SELECT 500 + x, x % 7, ((500 + x) * 1_000_000)::TIMESTAMP FROM long_sequence(9_500)", context);
            }
            setCurrentMicros(0);
            final String[][] secondCases = {
                    {"SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 9_000 LIMIT 5", expectedSplicePairs(9_001, 9_005)},
                    {"SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id > 20_000 LIMIT 5", "id\tid1\n"},
            };
            for (String[] entry : secondCases) {
                assertLaunches(true, entry[0], entry[1], engine, compiler, context, runtime);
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
            assertLaunches(false, "SELECT count(*), sum(v) FROM p WHERE v > 2", "count\tsum\n18\t207\n", engine, compiler, context, runtime);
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
     * Expects {@code expected} from drivers that complete {@code morsels} morsels in all, and {@code drivers} of them in
     * the step that runs the most.
     */
    private static void assertDrivers(String sql, String expected, long morsels, int drivers, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final PlanAnalysis evidence = assertRows(sql, expected, compiler, context);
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
     * Runs {@code sql} on the batch engine against {@code expected}, and with {@code isOnOwner} expects it to launch no
     * task, and to launch some once the data counts as large; it launches some at once otherwise.
     */
    private static void assertLaunches(boolean isOnOwner, String sql, String expected, CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context,
                                       FiberRuntime runtime) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            assertLaunches(isOnOwner, expected, factory, context, runtime);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                assertLaunches(false, expected, factory, context, runtime);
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
     * Expects {@code expected} from the batch engine, and returns what its execution cost.
     */
    private static PlanAnalysis assertRows(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        return assertRowsNoLaunches(sql, expected, compiler, context, null);
    }

    private static PlanAnalysis assertRowsNoLaunches(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context,
                                                     FiberRuntime runtime) throws SqlException {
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

    private static long sumA(int k) {
        return k == 0 ? 50_500L : 49_500L + 100L * k;
    }

    private static String canonicalizeHourlyKeyedBuckets(String raw) {
        final String[] lines = raw.split("\n");
        Assert.assertTrue("expected header + 84 rows, got " + lines.length, lines.length == 1 + 28 * 3);
        final StringBuilder out = new StringBuilder();
        out.append(lines[0]).append('\n');
        for (int b = 0; b < 28; b++) {
            final int base = 1 + b * 3;
            final String[] group = {lines[base], lines[base + 1], lines[base + 2]};
            Arrays.sort(group);
            for (String line : group) {
                out.append(line).append('\n');
            }
        }
        return out.toString();
    }

    private static String expectedAGroupBy() {
        final StringSink sink = new StringSink();
        sink.putAscii("k\tc\ts\n");
        for (int k = 0; k < 10; k++) {
            sink.put(k).putAscii("\t100\t").put(sumA(k)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedAJoinB(int mode) {
        final StringSink sink = new StringSink();
        sink.putAscii("v\tw\n");
        if (mode == 2) {
            sink.putAscii("null\t1\nnull\t2\nnull\t3\n");
        }
        for (int v = 1; v <= 1_000; v++) {
            final int k = v % 10;
            boolean matched = false;
            if (k < 7) {
                for (int w = 1; w <= 14; w++) {
                    if (w % 7 == k && (mode == 0 || w > 3)) {
                        sink.put(v).put('\t').put(w).put('\n');
                        matched = true;
                    }
                }
            }
            if (!matched && mode > 0) {
                sink.put(v).putAscii("\tnull\n");
            }
        }
        return sink.toString();
    }

    private static String expectedAJoinBB() {
        final StringSink sink = new StringSink();
        sink.putAscii("k\ts\n");
        for (int k = 0; k < 7; k++) {
            sink.put(k).put('\t').put(4L * sumA(k)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedAJoinBHaving() {
        final StringSink sink = new StringSink();
        sink.putAscii("k\ts\n");
        for (int k = 0; k < 7; k++) {
            sink.put(k).put('\t').put(2L * sumA(k)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedAMod3() {
        final StringSink sink = new StringSink();
        sink.putAscii("k\tv\n");
        for (int x = 3; x <= 1_000; x += 3) {
            sink.put(x % 10).put('\t').put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedARangeJoinB() {
        long count = 0;
        long sum = 0;
        for (int w = 1; w <= 14; w++) {
            final long lo = 10L * w + 1;
            final long hi = 1_000L;
            final long n = hi - lo + 1;
            count += n;
            sum += n * (lo + hi) / 2;
        }
        return "count\tsum\n" + count + "\t" + sum + "\n";
    }

    private static String expectedAUnionAllB() {
        final long[] sumB = {21, 9, 11, 13, 15, 17, 19};
        final StringSink sink = new StringSink();
        sink.putAscii("k\ts\n");
        for (int k = 0; k < 10; k++) {
            sink.put(k).put('\t').put(sumA(k) + (k < 7 ? sumB[k] : 0L)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedDailyBuckets(int buckets, boolean isSum) {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\tc\n");
        for (int d = 0; d < buckets; d++) {
            final long lo = d == 0 ? 1L : d * 100L;
            final long hi = Math.min(20_000L, (d + 1L) * 100L - 1L);
            final long count = hi - lo + 1;
            final long val = isSum ? count * (lo + hi) / 2 : count;
            MicrosFormatUtils.appendDateTimeUSec(sink, d * Micros.DAY_MICROS);
            sink.put('\t').put(val).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHourlyBuckets(int mode) {
        final StringSink sink = new StringSink();
        switch (mode) {
            case 0, 4 -> sink.putAscii("ts\tc\n");
            case 1 -> sink.putAscii("b\tc\td\n");
            case 2 -> sink.putAscii("ts\ts\n");
            case 3 -> sink.putAscii("ts\tc\ts\n");
            default -> throw new AssertionError(mode);
        }
        for (int h = 0; h <= 8; h++) {
            final long lo = h == 0 ? 1L : h * 360_000L;
            final long hi = Math.min(3_000_000L, (h + 1L) * 360_000L - 1L);
            final long count = hi - lo + 1;
            final long sum = count * (lo + hi) / 2;
            MicrosFormatUtils.appendDateTimeUSec(sink, h * Micros.HOUR_MICROS);
            switch (mode) {
                case 0 -> sink.put('\t').put(count).put('\n');
                case 1 -> sink.put('\t').put(count).put('\t').put(count + 1).put('\n');
                case 2 -> sink.put('\t').put(sum).put('\n');
                case 3 -> sink.put('\t').put(count).put('\t').put(sum).put('\n');
                case 4 -> sink.put('\t').put(hi / 3 - (lo - 1) / 3).put('\n');
                default -> throw new AssertionError(mode);
            }
        }
        return sink.toString();
    }

    private static String expectedHourlyKeyedBuckets() {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\tk\tc\n");
        for (int h = 0; h <= 8; h++) {
            final long lo = h == 0 ? 1L : h * 360_000L;
            final long hi = Math.min(3_000_000L, (h + 1L) * 360_000L - 1L);
            for (int k = 0; k < 10; k++) {
                final long first = lo + ((k - (lo % 10) + 10) % 10);
                final long count = first > hi ? 0 : (hi - first) / 10 + 1;
                MicrosFormatUtils.appendDateTimeUSec(sink, h * Micros.HOUR_MICROS);
                sink.put('\t').put(k).put('\t').put(count).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedIndexXY() {
        final StringSink sink = new StringSink();
        sink.putAscii("v\n");
        for (int x = 1; x <= 24_000; x++) {
            if (x % 250 == 0 || x > 23_990) {
                sink.put(x).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedIndexedList(long... xs) {
        final StringSink sink = new StringSink();
        sink.putAscii("v\ts\tts\n");
        for (long x : xs) {
            sink.put(x).putAscii("\ts").put(x % 100).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 86_400L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedIndexedRows(long start, int count, long step) {
        final StringSink sink = new StringSink();
        sink.putAscii("v\ts\tts\n");
        for (int i = 0; i < count; i++) {
            final long x = start + i * step;
            sink.put(x).putAscii("\ts").put(x % 100).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, (x - 1L) * 86_400L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedJoinDriver11s() {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\ts\tf\tl\n");
        for (int b = 0; b * 11 < 100_000; b++) {
            final long lo = b * 11L + 1L;
            final long hi = Math.min(100_000L, (b + 1L) * 11L);
            final long sum = (hi - lo + 1) * (lo + hi) / 2;
            MicrosFormatUtils.appendDateTimeUSec(sink, b * 11_000_000L);
            sink.put('\t').put(sum).put('\t').put(lo).put('\t').put(hi).put('\n');
        }
        return sink.toString();
    }

    private static String expectedJoinDriver1hCanonical() {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\tk\ts\ta\n");
        for (int b = 0; b < 28; b++) {
            final long lo = b * 3_600L + 1L;
            final long hi = Math.min(100_000L, (b + 1L) * 3_600L);
            final long[] sums = new long[3];
            for (long x = lo; x <= hi; x++) {
                sums[(int) (x % 3)] += x;
            }
            for (int k = 0; k < 3; k++) {
                MicrosFormatUtils.appendDateTimeUSec(sink, b * Micros.HOUR_MICROS);
                sink.put('\t').put(k).put('\t').put(sums[k]).put('\t').put(k).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedJoinDriver1m() {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\tc\n");
        for (int b = 0; b < 1_000; b++) {
            final long lo = b * 60L + 1L;
            final long hi = (b + 1L) * 60L;
            final long count = hi / 7 - (lo - 1) / 7;
            MicrosFormatUtils.appendDateTimeUSec(sink, b * Micros.MINUTE_MICROS);
            sink.put('\t').put(count).put('\n');
        }
        return sink.toString();
    }

    private static String expectedJoinDriver7h() {
        final StringSink sink = new StringSink();
        sink.putAscii("ts\ts\n");
        final long bucketSecs = 7L * 3_600L;
        for (int b = 0; b * bucketSecs < 100_000L; b++) {
            final long lo = b * bucketSecs + 1L;
            final long hi = Math.min(100_000L, (b + 1L) * bucketSecs);
            final long sum = (hi - lo + 1) * (lo + hi) / 2;
            MicrosFormatUtils.appendDateTimeUSec(sink, b * bucketSecs * Micros.SECOND_MICROS);
            sink.put('\t').put(sum).put('\n');
        }
        return sink.toString();
    }

    private static String expectedLimitV(long total, long step, long limit) {
        final StringSink sink = new StringSink();
        sink.putAscii("v\n");
        if (limit > 0) {
            final long count = Math.min(total, limit);
            for (long i = 1; i <= count; i++) {
                sink.put(i * step).put('\n');
            }
        } else if (limit < 0) {
            final long start = Math.max(1L, total + limit + 1L);
            for (long i = start; i <= total; i++) {
                sink.put(i * step).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedLongCol(String col, long start, int count, long step) {
        final StringSink sink = new StringSink();
        sink.put(col).put('\n');
        for (int i = 0; i < count; i++) {
            sink.put(start + i * step).put('\n');
        }
        return sink.toString();
    }

    private static String expectedOneFrameQuery(int q, int rows) {
        final StringSink sink = new StringSink();
        switch (q) {
            case 1 -> {
                sink.putAscii("s\tu\tv\n");
                for (int x = 1; x <= rows; x++) {
                    if (x % 5 != 0) {
                        sink.putAscii("s").put(x % 3);
                    }
                    sink.put('\t');
                    if (x % 4 != 0) {
                        sink.putAscii("r").put(x);
                    }
                    sink.put('\t');
                    if (x % 6 != 0) {
                        sink.putAscii("a text of row ").put(x);
                    }
                    sink.put('\n');
                }
                return sink.toString();
            }
            case 2 -> {
                sink.putAscii("x\tw\ts\n");
                for (int x = 1; x <= rows; x++) {
                    if (x % 7 == 0) {
                        sink.putAscii("null");
                    } else {
                        sink.put(x * 3L);
                    }
                    sink.put('\t');
                    if (x % 6 != 0) {
                        sink.put(("a text of row " + x).toUpperCase(Locale.ROOT));
                    }
                    sink.put('\t');
                    if (x % 5 != 0) {
                        sink.putAscii("s").put(x % 3);
                    }
                    sink.put('\n');
                }
                return sink.toString();
            }
            case 5 -> {
                sink.putAscii("id\n");
                for (int x = 1; x <= rows; x++) {
                    if (x % 5 != 0 && x % 3 == 1) {
                        sink.put(x).put('\n');
                    }
                }
                return sink.toString();
            }
            case 6 -> {
                sink.putAscii("s\tv\td\n");
                for (int x = 1; x <= rows; x++) {
                    if ((x % 5 == 0 || x % 3 == 2) && x != 2) {
                        if (x % 5 != 0) {
                            sink.putAscii("s").put(x % 3);
                        }
                        sink.put('\t');
                        if (x % 6 != 0) {
                            sink.putAscii("a text of row ").put(x);
                        }
                        sink.put('\t');
                        Numbers.append(sink, x / 4.0);
                        sink.put('\n');
                    }
                }
                return sink.toString();
            }
            case 7 -> {
                sink.putAscii("s\tlate\tw\n");
                for (int x = 1; x <= rows; x++) {
                    if (x % 6 == 0 || x < 9) {
                        if (x % 5 != 0) {
                            sink.putAscii("s").put(x % 3);
                        }
                        sink.putAscii("\t\t");
                        if (x % 4 != 0) {
                            sink.putAscii("r").put(x);
                        }
                        if (x % 6 != 0) {
                            sink.putAscii("a text of row ").put(x);
                        }
                        sink.put('\n');
                    }
                }
                return sink.toString();
            }
            case 8 -> {
                sink.putAscii("x\tw\n");
                for (int x = 1; x <= rows; x++) {
                    if (x / 4.0 > 0.3 && x % 4 != 0) {
                        if (x % 7 == 0) {
                            sink.putAscii("null");
                        } else {
                            sink.put(x * 2L);
                        }
                        sink.putAscii("\tz\n");
                    }
                }
                return sink.toString();
            }
            case 9 -> {
                return "id\n";
            }
            case 10 -> {
                sink.putAscii("id\ts\n");
                for (int x = 1, lim = Math.min(3, rows); x <= lim; x++) {
                    sink.put(x).put('\t');
                    if (x % 5 != 0) {
                        sink.putAscii("s").put(x % 3);
                    }
                    sink.put('\n');
                }
                return sink.toString();
            }
            case 11 -> {
                sink.putAscii("id\ts\tv\n");
                for (int x = Math.max(1, rows - 2); x <= rows; x++) {
                    sink.put(x).put('\t');
                    if (x % 5 != 0) {
                        sink.putAscii("s").put(x % 3);
                    }
                    sink.put('\t');
                    if (x % 6 != 0) {
                        sink.putAscii("a text of row ").put(x);
                    }
                    sink.put('\n');
                }
                return sink.toString();
            }
            default -> {
                return null;
            }
        }
    }

    private static int expectedOneFrameStarRowCount(int q, int rows) {
        return switch (q) {
            case 0 -> rows;
            case 3 -> rows - rows / 7;
            case 4 -> 0;
            case 12, 14 -> Math.min(5, rows);
            case 13 -> Math.max(0, Math.min(7, rows) - 2);
            case 15 -> Math.max(0, Math.max(0, rows - 2) - Math.max(0, rows - 7));
            default -> throw new AssertionError(q);
        };
    }

    private static String expectedSmallJoinBig() {
        final StringSink sink = new StringSink();
        sink.putAscii("v\tc\ts\n");
        for (int v = 1; v <= 20; v++) {
            final int k = v % 10;
            final long sum = k == 0 ? 1_252_500L : 1_247_500L + 500L * k;
            sink.put(v).putAscii("\t500\t").put(sum).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSplicePairs(int lo, int hi) {
        final StringSink sink = new StringSink();
        sink.putAscii("id\tid1\n");
        for (int x = lo; x <= hi; x++) {
            sink.put(x).put('\t').put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedSpliceUnion(int rows) {
        final StringSink sink = new StringSink();
        sink.putAscii("id\n");
        for (int pass = 0; pass < 3; pass++) {
            for (int x = 1; x <= rows; x++) {
                sink.put(x).put('\n');
            }
        }
        return sink.toString();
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
