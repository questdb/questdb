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

import com.sun.management.ThreadMXBean;
import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.join.JoinTestHooks;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Single-thread zero-framework-tax fast-path verification suite (Test Gap 13: H9, H10, H11, and H12).
 */
public class BatchSingleThreadFastPathTest extends AbstractCairoTest {
    private static final long DAY1_TS = 1_704_067_200_000_000L; // 2024-01-01T00:00:00.000000Z
    private static final long DAY2_TS = 1_704_153_600_000_000L; // 2024-01-02T00:00:00.000000Z
    private static final long HOUR_MICROS = 3_600_000_000L;
    // total Java heap allocation ceiling for compiling, running, and closing a small query
    private static final long MAX_SMALL_QUERY_BYTES = 96_000;
    // the operators of a driver, which the build makes for every one, and the places of a driver in lists
    private static final long MAX_WORKER_BYTES = 512;
    private static final long SEC_MICROS = 1_000_000L;

    /**
     * H9: Zero fiber launches on 1-driver segments ({@code 2_049} and {@code 16_384} rows), under
     * {@code PARALLEL(1)}, and with {@code sharedQueryWorkerCount == 0}.
     */
    @Test(timeout = 60_000)
    public void testZeroFiberLaunchesOnSingleDriverSegmentsAndParallelOne() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1-morsel tables (2_049 and 16_384 rows -> activeDriverCount == 1)
            for (int rowCount : new int[]{2_049, 16_384}) {
                engine.execute("DROP TABLE IF EXISTS m", context);
                engine.execute("CREATE TABLE m AS (SELECT (x % 10)::INT k, x v, ('s' || (x % 7))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                final String[] mQueries = {
                        "SELECT v + 1 FROM m WHERE v % 3 = 0",
                        "SELECT count(), sum(v) FROM m WHERE v > 10",
                        "SELECT k, sum(v) FROM m GROUP BY k ORDER BY k",
                        "SELECT k, v FROM m ORDER BY v DESC LIMIT 20",
                        "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM m",
                };
                final String[] mExpected = buildMExpected(rowCount);
                for (int i = 0; i < mQueries.length; i++) {
                    assertZeroLaunches(mQueries[i], mExpected[i], compiler, context, runtime);
                }
            }

            // Large 50_000-row tables under PARALLEL(1) across every major operator
            engine.execute("CREATE TABLE big AS (SELECT (x % 20)::INT k, x v, ('s' || (x % 15))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(50_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dim AS (SELECT x::INT k, (x * 3)::LONG w, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String[] bigQueries = {
                    "SELECT /*+ parallel(1) */ v + 1 FROM big WHERE v % 5 = 0",
                    "SELECT /*+ parallel(1) */ k, count(), sum(v) FROM big GROUP BY k ORDER BY k",
                    "SELECT /*+ parallel(1) */ big.k, sum(big.v), max(dim.w) FROM big JOIN dim ON big.k = dim.k GROUP BY big.k ORDER BY big.k",
                    "SELECT /*+ parallel(1) */ k, v FROM big ORDER BY v DESC, k LIMIT 25",
                    "SELECT /*+ parallel(1) */ k, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM big WHERE v <= 5_000",
                    "SELECT /*+ parallel(1) */ * FROM big LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM big SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM big SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ v FROM big WHERE v <= 1_000 UNION ALL SELECT w FROM dim",
                    "SELECT /*+ parallel(1) */ ts, v FROM (SELECT ts, v FROM big UNION ALL SELECT ts, w v FROM dim ORDER BY ts)",
                    "SELECT /*+ parallel(1) */ ts, v FROM (SELECT ts, v FROM big UNION ALL SELECT ts, w v FROM dim ORDER BY ts DESC)",
                    "SELECT /*+ parallel(1) */ count(), sum(big.v), sum(dim.w) FROM big SPLICE JOIN dim ON (k)",
            };
            final String[] bigExpected = buildBigDimExpected();
            Assert.assertEquals(bigQueries.length, bigExpected.length);
            for (int i = 0; i < bigQueries.length; i++) {
                assertZeroLaunches(bigQueries[i], bigExpected[i], compiler, context, runtime);
            }
        });
    }

    /**
     * H10: Cached multi-driver plans ({@code drivers == 4}) automatically bypass multi-driver merge tasks, outer
     * {@code BatchDistinct}, shared {@code WindowStream}, and multi-range {@code SpliceInput} when
     * {@code activeDriverCount == 1}, and seamlessly scale up and back down ({@code 1 -> 4 -> 1}) on the same factory.
     */
    @Test(timeout = 60_000)
    public void testRuntimeActiveDriverOneFastPathsOnCachedMultiDriverPlan() throws Exception {
        // SpliceInput single-driver width matches TimeJoinWave3Test while planRanges(1) collapses to a single range
        Assert.assertEquals(2, JoinTestHooks.planSpliceWidth(1, true));
        Assert.assertEquals(2, JoinTestHooks.planSpliceWidth(1, false));

        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 30)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x w, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(30)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final String[] queries = {
                    // SortedRows (single-driver sort and reversed fast path)
                    "SELECT k, v FROM t ORDER BY v DESC, k",
                    "SELECT k, v FROM t ORDER BY ts DESC",
                    // JoinBuild (single-driver build, 0 merge tasks)
                    "SELECT count(), sum(t.v), sum(d.w) FROM t JOIN d ON t.k = d.k",
                    // Outer BatchDistinct bypass on activeDriverCount == 1
                    "SELECT k FROM t GROUP BY k LIMIT 15",
                    // Unshared WindowStream on activeDriverCount == 1
                    "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t",
                    // Runtime SpliceInput setDriverCount(1)
                    "SELECT count(), sum(t.v), sum(d.w) FROM t SPLICE JOIN d ON (k)",
                    // Runtime FirstObservation setDriverCount(1) on ALIGN TO FIRST OBSERVATION
                    "SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    // Runtime ParallelMergeInput small-data owner shortcut (<= 65_536 rows -> 1 range, 0 launches)
                    "SELECT ts, v FROM t UNION ALL SELECT ts, w v FROM d ORDER BY ts",
                    "SELECT ts, v FROM t UNION ALL SELECT ts, w v FROM d ORDER BY ts DESC",
            };

            final RecordCursorFactory[] factories = new RecordCursorFactory[queries.length];
            final AtomicInteger mergeTasks = new AtomicInteger();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                for (int i = 0; i < queries.length; i++) {
                    factories[i] = compiler.compile(queries[i], context).getRecordCursorFactory();
                }

                // Pass 1: 1_000 rows -> activeDriverCount == 1, 0 fiber launches, 0 join/sort merge tasks, 0 FirstObservation ops
                final String[] pass1Expected = buildRuntimeFastPathExpected(1_000, 0);
                engine.getBatchTestHooks().setMergeObserver((build, task, tasks) -> mergeTasks.incrementAndGet());
                try {
                    final PlanAnalysis spliceEvidence = PlanAnalysis.forMetrics();
                    final PlanAnalysis sampleByEvidence = PlanAnalysis.forMetrics();
                    for (int i = 0; i < queries.length; i++) {
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final String actual = i == 5 ? rowsWithEvidence(factories[i], context, spliceEvidence)
                                : i == 6 ? rowsWithEvidence(factories[i], context, sampleByEvidence)
                                  : rows(factories[i], context);
                        if (i == 3) {
                            assertDistinctKeysLimit(queries[i] + " (1_000 rows)", actual, 15, 30);
                        } else {
                            TestUtils.assertEquals(queries[i] + " (1_000 rows)", pass1Expected[i], actual);
                        }
                        Assert.assertEquals(queries[i] + " launched fibers on 1_000 rows",
                                launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    }
                    // Verify runtime SpliceInput collapsed to 1 range on activeDriverCount == 1
                    Assert.assertEquals("expected 1 splice range on single driver", 1, spliceEvidence.getMetric(PlanAnalysis.Metric.MORSELS));
                    Assert.assertEquals("merge tasks should not run on 1-driver executions", 0, mergeTasks.get());
                    Assert.assertEquals("FirstObservation must not open on activeDriverCount == 1", 0, sampleByEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("FirstObservation must not peek on activeDriverCount == 1", 0, sampleByEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("FirstObservation must not wait on activeDriverCount == 1", 0, sampleByEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                } finally {
                    engine.getBatchTestHooks().setMergeObserver(null);
                }

                // Pass 2: grow to 40_000 rows -> multi-driver execution on the SAME factories
                engine.execute("INSERT INTO t SELECT (x % 30)::INT, x + 1_000, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(39_000)", context);
                final String[] pass2Expected = buildRuntimeFastPathExpected(1_000, 39_000);
                final PlanAnalysis sampleByParallelEvidence = PlanAnalysis.forMetrics();
                for (int i = 0; i < queries.length; i++) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = i == 6 ? rowsWithEvidence(factories[i], context, sampleByParallelEvidence)
                            : rows(factories[i], context);
                    if (i == 3) {
                        assertDistinctKeysLimit(queries[i] + " (40_000 rows)", actual, 15, 30);
                    } else {
                        TestUtils.assertEquals(queries[i] + " (40_000 rows)", pass2Expected[i], actual);
                    }
                }
                Assert.assertEquals("FirstObservation should open once on multi-driver execution", 1, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("FirstObservation should seed via O(1) scan peek on multi-driver execution", 1, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("FirstObservation should incur zero waits when seeded", 0, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Pass 3: truncate back to 500 rows -> back to activeDriverCount == 1 with 0 fiber launches
                engine.execute("TRUNCATE TABLE t", context);
                engine.execute("INSERT INTO t SELECT (x % 30)::INT, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(500)", context);
                final String[] pass3Expected = buildRuntimeFastPathExpected(500, 0);
                final PlanAnalysis sampleByShrinkEvidence = PlanAnalysis.forMetrics();
                for (int i = 0; i < queries.length; i++) {
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = i == 6 ? rowsWithEvidence(factories[i], context, sampleByShrinkEvidence)
                            : rows(factories[i], context);
                    if (i == 3) {
                        assertDistinctKeysLimit(queries[i] + " (500 rows)", actual, 15, 30);
                    } else {
                        TestUtils.assertEquals(queries[i] + " (500 rows)", pass3Expected[i], actual);
                    }
                    Assert.assertEquals(queries[i] + " launched fibers after shrinking back to 500 rows",
                            launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
                Assert.assertEquals("FirstObservation must stay bypassed after shrinking back to 1 driver", 0, sampleByShrinkEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("FirstObservation must not peek after shrinking back to 1 driver", 0, sampleByShrinkEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("FirstObservation must not wait after shrinking back to 1 driver", 0, sampleByShrinkEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            } finally {
                for (RecordCursorFactory factory : factories) {
                    Misc.free(factory);
                }
            }
        });
    }

    /**
     * H11: Compile-time {@code drivers == 1} ({@code PARALLEL(1)} and {@code sharedQueryWorkerCount == 0}) collapses
     * plans to single-phase operators with zero {@code Partial Group By}, zero {@code Partial Sort}, zero
     * {@code Gather}, and single-box pipelines for {@code GROUP BY}, {@code GROUP BY k LIMIT N} over shared results,
     * {@code first}/{@code last}/{@code string_agg}, {@code LATEST ON}, keyed {@code FILL}, {@code GuardedReadPlan},
     * {@code JoinSides}, and bit-identical single-group rounded FP sums across 1, 2, and 4 drivers.
     */
    @Test(timeout = 60_000)
    public void testCompileTimeSingleThreadPlanCollapsing() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 15)::INT k, x v, ('s' || (x % 12))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(30_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 15)::INT k, x v, ('s' || (x % 12))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, (x * 5)::LONG w FROM long_sequence(15))", context);

            final String[] singleBoxQueries = {
                    "SELECT /*+ parallel(1) */ k, sum(v) s FROM t GROUP BY k ORDER BY k",
                    "SELECT /*+ parallel(1) */ k FROM t GROUP BY k LIMIT 5",
                    "SELECT /*+ parallel(1) */ first(v), last(v), string_agg(s::VARCHAR, ',') FROM (SELECT v, s FROM t WHERE v <= 200)",
                    "SELECT /*+ parallel(1) */ * FROM t LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT /*+ parallel(1) */ * FROM u LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM t SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ ts, v FROM (SELECT ts, v FROM t UNION ALL SELECT ts, v FROM u ORDER BY ts)",
                    "SELECT /*+ parallel(1) */ ts, v FROM (SELECT ts, v FROM t UNION ALL SELECT ts, v FROM u ORDER BY ts DESC)",
                    "SELECT /*+ parallel(1) */ count() FROM t a JOIN d b ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(t.v), sum(d.w) FROM t JOIN d ON t.k = d.k",
                    "SELECT /*+ parallel(1) */ count(), sum(t.v), sum(d.w) FROM t LEFT JOIN d ON t.k = d.k",
                    "SELECT /*+ parallel(1) */ count() FROM t a JOIN d b ON a.k = b.k JOIN u c ON a.k = c.k WHERE c.v <= 200",
            };
            final String[] singleBoxExpected = buildSingleBoxExpected();
            Assert.assertEquals(singleBoxQueries.length, singleBoxExpected.length);
            for (int i = 0; i < singleBoxQueries.length; i++) {
                final String sql = singleBoxQueries[i];
                final String plan = batchRows(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse("unexpected Partial op in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Partial "));
                Assert.assertFalse("unexpected Gather in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single execution box for " + sql + ":\n" + plan, 3, countSeparatorLines(plan));
                if (!sql.contains("LIMIT 5")) {
                    assertZeroLaunches(sql, singleBoxExpected[i], compiler, context, runtime);
                } else {
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final String actual = batchRows(compiler, context, sql);
                    assertDistinctKeysLimit(sql, actual, 5, 15);
                    Assert.assertEquals(launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // GROUP BY k LIMIT N (distinct without aggregates) over a genuinely shared CTE (referenced twice) on 1 thread
            final String sharedLimitSql = """
                    WITH g AS (SELECT k, sum(v) s FROM t GROUP BY k)
                    SELECT /*+ parallel(1) */ * FROM (SELECT k FROM g GROUP BY k LIMIT 5)
                    UNION ALL
                    SELECT /*+ parallel(1) */ * FROM (SELECT k FROM g LIMIT 5)""";
            final String sharedPlan = batchRows(compiler, context, "EXPLAIN " + sharedLimitSql);
            TestUtils.assertContains("expected Shared Result in shared 1-thread plan:\n" + sharedPlan, sharedPlan, "Shared Result");
            Assert.assertFalse("unexpected Partial in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("Partial "));
            Assert.assertFalse("unexpected merges partial groups in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("merges partial groups"));
            Assert.assertFalse("unexpected Gather in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("Gather"));
            final long launchesBeforeShared = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final String sharedRows = batchRows(compiler, context, sharedLimitSql);
            Assert.assertEquals(11, sharedRows.lines().count());
            Assert.assertEquals("expected 0 launches on shared 1-thread plan", launchesBeforeShared, runtime.getLaunchCount(LaunchResult.LAUNCHED));

            // GuardedReadPlan (LEFT JOIN with runtime filter on right timestamp) on 1 thread -> GuardedSource, single box
            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setStr(0, "2024-01-01T00:05:00.000000Z");
            final String guardedSql = "SELECT /*+ parallel(1) */ d.k, count(t.v), sum(t.v) FROM d LEFT JOIN t ON d.k = t.k WHERE t.ts >= $1 GROUP BY d.k ORDER BY d.k";
            final String guardedPlan = batchRows(compiler, context, "EXPLAIN " + guardedSql);
            TestUtils.assertContains(guardedPlan, "Conditional Filter");
            Assert.assertFalse("unexpected Partial in guarded 1-thread plan:\n" + guardedPlan, guardedPlan.contains("Partial "));
            Assert.assertFalse("unexpected Gather in guarded 1-thread plan:\n" + guardedPlan, guardedPlan.contains("Gather"));
            Assert.assertEquals("expected single box for guarded 1-thread plan:\n" + guardedPlan, 3, countSeparatorLines(guardedPlan));
            assertZeroLaunches(guardedSql, buildGuardedLeftJoinExpected(30_000, 15, 301), compiler, context, runtime);

            // Single-group rounded FP sum/avg: 1T collapses to a single-box single-phase HashGroupBy (no Partial/Gather)
            // while remaining bit-identical IEEE-754 across 1, 2, and 4 drivers!
            final String roundedTemplate = "SELECT /*+ parallel(%d) */ sum(v / 7.0) s, avg(v / 7.0) a FROM t";
            final String fp1Plan = batchRows(compiler, context, "EXPLAIN " + roundedTemplate.formatted(1));
            Assert.assertFalse("unexpected Partial op in 1T rounded FP plan:\n" + fp1Plan, fp1Plan.contains("Partial "));
            Assert.assertFalse("unexpected Gather in 1T rounded FP plan:\n" + fp1Plan, fp1Plan.contains("Gather"));
            Assert.assertEquals("expected single execution box for 1T rounded FP plan:\n" + fp1Plan, 3, countSeparatorLines(fp1Plan));
            final String fp1 = batchRows(compiler, context, roundedTemplate.formatted(1));
            final String fp2 = batchRows(compiler, context, roundedTemplate.formatted(2));
            final String fp4 = batchRows(compiler, context, roundedTemplate.formatted(4));
            TestUtils.assertEquals("rounded FP mismatch 1 vs 2 drivers", fp1, fp2);
            TestUtils.assertEquals("rounded FP mismatch 1 vs 4 drivers", fp1, fp4);
            // Cross-check rounded FP sum/avg against independent reference value
            final String[] fpParts = fp1.split("\n")[1].split("\t");
            final double expectedFpSum = (30_000.0 * 30_001.0 / 2.0) / 7.0;
            Assert.assertEquals(expectedFpSum, Double.parseDouble(fpParts[0]), 1e-4);
            Assert.assertEquals(expectedFpSum / 30_000.0, Double.parseDouble(fpParts[1]), 1e-6);
            // And zero fiber launches on parallel(1)
            assertZeroLaunches(roundedTemplate.formatted(1), fp1, compiler, context, runtime);
        });

        // Also verify compile-time single-box plan collapsing when sharedQueryWorkerCount == 0 (no parallel(1) hint)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 AS (SELECT (x % 15)::INT k, x v, ('s' || (x % 12))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d0 AS (SELECT x::INT k, (x * 5)::LONG w FROM long_sequence(15))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String[] zeroWorkerQueries = {
                        "SELECT k, sum(v) s FROM t0 GROUP BY k ORDER BY k",
                        "SELECT k FROM t0 GROUP BY k LIMIT 5",
                        "SELECT first(v), last(v) FROM t0",
                        "SELECT * FROM t0 LATEST ON ts PARTITION BY s ORDER BY s",
                        "SELECT ts, k, sum(v) FROM t0 SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                        "SELECT ts, k, sum(v) FROM t0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT count() FROM t0 a JOIN d0 b ON a.v > b.w",
                        "SELECT count(), sum(t0.v), sum(d0.w) FROM t0 JOIN d0 ON t0.k = d0.k",
                        "SELECT sum(v / 7.0) s, avg(v / 7.0) a FROM t0",
                };
                for (String sql : zeroWorkerQueries) {
                    final String plan = batchRows("EXPLAIN " + sql);
                    Assert.assertFalse("unexpected Partial with 0 workers for " + sql + ":\n" + plan, plan.contains("Partial "));
                    Assert.assertFalse("unexpected Gather with 0 workers for " + sql + ":\n" + plan, plan.contains("Gather"));
                    Assert.assertEquals("expected single box with 0 workers for " + sql + ":\n" + plan, 3, countSeparatorLines(plan));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * H12: Direct-alone owned-outputs fast path allocates zero shared {@code BufferPool} columns/mappings on
     * non-retaining 1-thread queries while preserving pinning safety for retaining {@code ResultBatch} consumers, and
     * {@code TableScan} {@code RowIds.FRAME} respects {@code PARALLEL(1)}.
     */
    @Test(timeout = 60_000)
    public void testDirectAloneOwnedOutputsZeroBufferPoolChurnAndTableScanFrameWorkers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Non-retaining internal 1-thread queries: isDirectAlone -> 0 fresh BufferPool columns & mappings
                final String[] directQueries = {
                        "SELECT count(), sum(v) FROM t WHERE v > 0",
                        "SELECT k, sum(v) FROM t GROUP BY k ORDER BY k",
                };
                final String[] directExpected = {
                        "count\tsum\n50000\t1250025000\n",
                        buildGroupSumExpected(50_000, 10, "sum"),
                };
                for (int i = 0; i < directQueries.length; i++) {
                    final String sql = directQueries[i];
                    try (RecordCursorFactory factory = select(sql)) {
                        final StringSink actual = new StringSink();
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            evidence = metrics.metrics();
                        }
                        TestUtils.assertEquals(sql, directExpected[i], actual);
                        Assert.assertEquals(sql + " fresh columns", 0, evidence.getMetric(PlanAnalysis.Metric.FRESH_COLUMNS));
                        Assert.assertEquals(sql + " fresh mappings", 0, evidence.getMetric(PlanAnalysis.Metric.FRESH_MAPPINGS));
                    }
                }
                // Top-level SelectOutput keeps output retention safe for retainData() while reusing a single pooled buffer
                try (RecordCursorFactory factory = select("SELECT v + 1 a FROM t WHERE v % 2 = 0")) {
                    final PlanAnalysis evidence;
                    long rowsRead = 0;
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowsRead++;
                        }
                        evidence = metrics.metrics();
                    }
                    Assert.assertEquals(25_000, rowsRead);
                    final long freshColumns = evidence.getMetric(PlanAnalysis.Metric.FRESH_COLUMNS);
                    Assert.assertTrue("expected pooled buffer reuse <= 1 fresh column, got " + freshColumns,
                            freshColumns <= 1);
                    Assert.assertEquals("fresh mappings", 0, evidence.getMetric(PlanAnalysis.Metric.FRESH_MAPPINGS));
                }

                // Retaining ResultBatch consumer (retainData across next() calls) still pins valid data without corruption
                final ObjList<QuietCloseable> pins = new ObjList<>();
                try (
                        RecordCursorFactory factory = select("SELECT v + 1 a FROM t WHERE v <= 10_000");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    long totalRows = 0;
                    while (batch.poll() == ResultBatch.Status.READY) {
                        final ColumnView col = Objects.requireNonNull(batch.denseColumn(0));
                        pins.add(Objects.requireNonNull(col.retainData()));
                        totalRows += batch.remaining();
                        batch.skip(batch.remaining());
                    }
                    Assert.assertEquals(10_000, totalRows);
                    Assert.assertTrue("expected multiple pinned batches", pins.size() >= 2);
                } finally {
                    Misc.freeObjList(pins);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });

        // TableScan RowIds.FRAME respects PARALLEL(1) on a 4-worker pool
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE f AS (SELECT (x % 5)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = "SELECT /*+ parallel(1) */ k, v FROM f ORDER BY ts DESC, k";
            final StringSink expected = new StringSink();
            expected.put("k\tv\n");
            for (int x = 25_000; x >= 1; x--) {
                expected.put(x % 5).put('\t').put(x).put('\n');
            }
            assertZeroLaunches(sql, expected.toString(), compiler, context, runtime);
        });
    }

    /**
     * Round-2 #3: Single-driver {@code isAloneOpen} and {@code isDirectAlone} under tight
     * {@code CAIRO_QUERY_MEMORY_LIMIT_BYTES} (Parquet scan, wide-string projection, pooled cursor reuse from
     * {@code EXPLAIN ANALYZE} -> normal execution, and multi-driver -> single-driver transitions) must properly bind
     * and clear {@code single.tracker} and bound {@code batchWriters}.
     */
    @Test(timeout = 60_000)
    public void testSingleDriverUnderMemoryLimitAndReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE pq AS (
                        SELECT x, (x % 20)::INT k, rpad('s' || x, 512, 'x')::VARCHAR wide,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final String pqCountSql = "SELECT /*+ parallel(1) */ count(), sum(length(wide)) FROM pq WHERE x > 100";
            final String wideAggSql = "SELECT /*+ parallel(1) */ k, count(), sum(length(rpad(wide, 1024, 'y'))) FROM pq GROUP BY k ORDER BY k";
            final String expectedPq = "count\tsum\n19900\t" + (19_900L * 512L) + "\n";
            final StringSink expectedWideSink = new StringSink();
            expectedWideSink.put("k\tcount\tsum\n");
            final StringSink expectedDynSink = new StringSink();
            expectedDynSink.put("k\tsum\n");
            for (int k = 0; k < 20; k++) {
                expectedWideSink.put(k).put("\t1000\t1024000\n");
                expectedDynSink.put(k).put("\t512000\n");
            }
            final String expectedWide = expectedWideSink.toString();
            final String expectedDyn = expectedDynSink.toString();

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                // 1) Parquet scan & wide-string projection on isDirectAlone under 8 MiB limit + pooled factory reuse
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(pqCountSql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 3; run++) {
                        TestUtils.assertEquals("pq run=" + run, expectedPq, rows(factory, context));
                    }
                }
                try (RecordCursorFactory factory = compiler.compile(wideAggSql, context).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        TestUtils.assertEquals("wide run=" + run, expectedWide, rows(factory, context));
                    }
                }

                // 2) EXPLAIN ANALYZE (isAloneOpen == false -> single.open) followed by normal run (isAloneOpen == true)
                final String analyzeSql = "SELECT /*+ parallel(1) */ x, wide FROM pq WHERE x <= 5_000";
                final StringSink expectedSelectSink = new StringSink();
                expectedSelectSink.put("x\twide\n");
                for (int x = 1; x <= 5_000; x++) {
                    final String prefix = "s" + x;
                    expectedSelectSink.put(x).put('\t').put(prefix);
                    for (int p = prefix.length(); p < 512; p++) {
                        expectedSelectSink.put('x');
                    }
                    expectedSelectSink.put('\n');
                }
                final String expectedSelect = expectedSelectSink.toString();
                batchRows(compiler, context, "EXPLAIN ANALYZE " + analyzeSql);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(analyzeSql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(expectedSelect, rows(factory, context));
                    TestUtils.assertEquals(expectedSelect, rows(factory, context));
                }

                // 3) Same compiled multi-driver factory transitioning from 4 drivers -> 1 driver (sharedQueryWorkerCount == 0)
                final String dynSql = "SELECT k, sum(length(wide)) FROM pq GROUP BY k ORDER BY k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(dynSql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals("4-driver run", expectedDyn, rows(factory, context));
                    try (SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                        singleCtx.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals("1-driver run 1", expectedDyn, rows(factory, singleCtx));
                        TestUtils.assertEquals("1-driver run 2", expectedDyn, rows(factory, singleCtx));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Round-2 #7: {@link io.questdb.griffin.batch.sort.BatchMerge} ({@code UNION ALL ORDER BY}) and
     * {@link io.questdb.griffin.batch.join.BatchAsofSweep} on 1 thread must propagate {@code setOutputRetained(true)} so
     * {@code ResultBatch} consumers calling {@code retainData()} across multiple batches read intact data without
     * upstream {@code isDirectAlone} overwriting buffers in place.
     */
    @Test(timeout = 60_000)
    public void testBatchMergeAndAsofSweepRetainDataOnSingleThread() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ma AS (SELECT x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mb AS (SELECT x * 10 v, timestamp_sequence('2024-01-02', 1_000_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mc AS (SELECT x * 10 v, timestamp_sequence('2024-01-01T00:00:00.500000', 1_000_000) ts FROM long_sequence(8_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String[] queries = {
                        // BatchMerge tail pass-through (mb starts after ma ends -> BatchMerge.rest() returns mb's batches zero-copy)
                        "SELECT v + 1 a, ts FROM ma UNION ALL SELECT v + 1 a, ts FROM mb ORDER BY ts",
                        // BatchAsofSweep (zero-copy master columns + swept slave columns)
                        "SELECT ma.v + 1 a, mc.v b, ma.ts FROM ma ASOF JOIN mc",
                };
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql)) {
                        assertKeptBatchesStay(sql, factory, 3, null);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * The only driver of an execution writes for a consumer that keeps batches as for any other: without the copy and the
     * lease with which the drivers of a parallel execution hand theirs over.
     */
    @Test(timeout = 60_000)
    public void testTheOnlyDriverCopiesNothingForAConsumerThatKeepsBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT v + 1 a FROM t",
                    "SELECT v + 1 a FROM t WHERE k < 7",
                    "SELECT a * 2 b FROM (SELECT v + 1 a, k FROM t WHERE k < 7) WHERE a > 3",
                    "SELECT v + 1 a FROM t LIMIT 20_000",
            };
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // a table of one batch, where the driver has no batch to keep apart from the first
                for (String sql : queries) {
                    final RecordCursorFactory factory = select(sql);
                    factories.add(factory);
                    assertKeptBatchesStay(sql, factory, 0, null);
                }
                execute("INSERT INTO t SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(50_000)");
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    assertKeptBatchesStay(sql, factories.getQuick(i), 5, factory -> {
                        final DriverSegment segment = factory.getOpenedExecutionForTesting().getSegmentForTesting(0);
                        Assert.assertNotNull(sql, segment);
                        Assert.assertTrue(sql, segment.isDirectAloneForTesting());
                        Assert.assertFalse(sql, segment.getDriverForTesting(0).isWindowCopierOpenForTesting());
                    });
                }
            } finally {
                Misc.freeObjList(factories);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * A plan for many drivers builds the first one alone, and the others for the first execution that opens them, which then
     * serve the later executions, too.
     */
    @Test(timeout = 60_000)
    public void testDriversAreBuiltAsTheyOpen() throws Exception {
        final String[] queries = {
                "SELECT v + 1 a FROM t WHERE k < 7",
                "SELECT sum(v) s, max(k) m FROM t",
                "SELECT k, sum(v) s FROM t GROUP BY k ORDER BY k",
                "SELECT ts, sum(v) s FROM t SAMPLE BY 1h",
                "SELECT v FROM t ORDER BY v DESC",
                "SELECT v FROM t LATEST ON ts PARTITION BY k",
                "SELECT v, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t",
                "SELECT v FROM t UNION ALL SELECT v + 1 FROM t",
                "SELECT a.v, b.v w FROM t a JOIN t b ON a.v = b.v",
        };
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final String expectedSmall = sortedRows(buildDriversBuiltExpected(qi, 100, 0));
                final String expectedLarge = sortedRows(buildDriversBuiltExpected(qi, 100, 100_000));
                createRows(engine, context, 100);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        assertBuiltDrivers(sql, false, factory, expectedSmall, context);
                    }
                    engine.execute("INSERT INTO t SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(100_000)", context);
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        for (int i = 0; i < 2; i++) {
                            assertBuiltDrivers(sql, true, factory, expectedLarge, context);
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            }
        });
    }

    /**
     * What the compile, the run and the close of a query over a few rows allocate in Java stays small,
     * and hardly grows with the workers of the server, none of which such a query needs.
     */
    @Test(timeout = 60_000)
    public void testASmallQueryAllocatesLittle() throws Exception {
        final String[] queries = {
                "SELECT v FROM t ORDER BY v DESC",
                "SELECT v FROM t LATEST ON ts PARTITION BY k",
                "SELECT k, sum(v) s FROM t GROUP BY k",
        };
        final int[] workers = {2, 12};
        final long[][] bytes = new long[workers.length][queries.length];
        for (int i = 0; i < workers.length; i++) {
            final long[] batchBytes = bytes[i];
            assertOnWorkers(workers[i], (engine, compiler, context, runtime) -> {
                createRows(engine, context, 10);
                context.setQueryEngine(QueryEngine.BATCH);
                for (int k = 0; k < queries.length; k++) {
                    batchBytes[k] = allocatedBytes(queries[k], compiler, context);
                }
            });
        }
        for (int k = 0; k < queries.length; k++) {
            final long most = bytes[1][k];
            final long perWorker = (most - bytes[0][k]) / (workers[1] - workers[0]);
            Assert.assertTrue(queries[k] + ": " + perWorker + " bytes for each worker", perWorker <= MAX_WORKER_BYTES);
            Assert.assertTrue(queries[k] + ": " + most + " bytes > " + MAX_SMALL_QUERY_BYTES, most <= MAX_SMALL_QUERY_BYTES);
        }
    }

    /**
     * The first driver of a parallel plan reads an input of few rows by itself, and the others neither open nor get a task,
     * as long as the rest of the rows takes it less time than they need to start.
     */
    @Test(timeout = 60_000)
    public void testTheFirstDriverReadsFewRowsAlone() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final String[] queries = {
                "SELECT v + 1 a FROM t",
                "SELECT v + 1 a FROM t WHERE k < 7",
                "SELECT v FROM t LIMIT -10",
                "SELECT v FROM t WHERE k = 3 LIMIT 10",
                "SELECT count() c, sum(v) s, max(k) m FROM t",
                "SELECT k, sum(v) s FROM t GROUP BY k ORDER BY k",
                "SELECT DISTINCT k FROM t ORDER BY k",
                "SELECT ts, sum(v) s FROM t SAMPLE BY 1h",
                "SELECT k, v FROM t ORDER BY v DESC LIMIT 5",
        };
        final String[] expected = buildFirstDriverExpected(100_000);
        // no time passes, so the first driver is never too slow
        setCurrentMicros(0);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            createRows(engine, context, 100_000);
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql, expected[qi], rowsWithEvidence(factory, context, evidence));
                    Assert.assertEquals(sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.DRIVERS) > 1);
                    Assert.assertEquals(sql, 1, evidence.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS));
                }
            }
        });
        // each look at the clock takes a millisecond, so the others join after the first morsel
        final AtomicLong micros = new AtomicLong();
        testMicrosClock = () -> micros.addAndGet(1_000);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            createRows(engine, context, 100_000);
            for (int qi : new int[]{0, 4, 5, 7}) {
                final String sql = queries[qi];
                final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals(sql, expected[qi], batchRows(compiler, context, sql));
                Assert.assertTrue(sql, runtime.getLaunchCount(LaunchResult.LAUNCHED) > launches);
            }
        });
    }

    /**
     * Round-2 #8: {@code GuardedSource} on 1 thread reports conservative {@code getScanDirection()} /
     * {@code getFrameScan() == null} at compile time and flips the guard across {@code true -> false -> null -> true}
     * on repeated executions of the same compiled factory.
     */
    @Test(timeout = 60_000)
    public void testGuardedSourceDirectionFrameScanAndGuardFlipsOnSingleThread() throws Exception {
        BatchWhiteBoxVerifiers.verifyGuardedSourceMetadata();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gd AS (SELECT x::INT k, x * 2 w FROM long_sequence(10))");
            execute("CREATE TABLE gt AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT gd.k, count(gt.v), sum(gt.v) FROM gd LEFT JOIN gt ON gd.k = gt.k WHERE gt.ts >= $1 GROUP BY gd.k ORDER BY gd.k";
            final String[] bindValues = {
                    "2024-01-01T00:05:00.000000Z",
                    "2024-01-01T00:00:00.000000Z",
                    null,
                    "2024-01-01T00:30:00.000000Z",
            };
            final String[] expected = {
                    buildGuardedLeftJoinExpected(5_000, 10, 301),
                    buildGuardedLeftJoinExpected(5_000, 10, 1),
                    // QuestDB evaluates LONG_NULL >= LONG_NULL as true, so unmatched LEFT JOIN row gd.k = 10 survives.
                    "k\tcount\tsum\n10\t0\tnull\n",
                    buildGuardedLeftJoinExpected(5_000, 10, 1_801),
            };
            final BindVariableService binds = sqlExecutionContext.getBindVariableService();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            binds.clear();
            binds.setStr(0, bindValues[0]);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertFalse("GuardedSource must not expose a compile-time frameScan",
                        factory.supportsPageFrameCursor());
                for (int i = 0; i < bindValues.length; i++) {
                    binds.clear();
                    binds.setStr(0, bindValues[i]);
                    TestUtils.assertEquals("bind=" + bindValues[i], expected[i], rows(factory, sqlExecutionContext));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Round-2 #10: {@code BatchRounds} ({@code LATEST ON} and keyed {@code SAMPLE BY ... FILL}) on 1 thread across
     * factory reuse (2 runs), Parquet {@code RowFetch}, {@code LIMIT} early exit, and white-box verification of
     * {@code end != Integer.MAX_VALUE} early termination and lazy {@code reader.begin(part)}.
     */
    @Test(timeout = 60_000)
    public void testBatchRoundsReuseParquetLimitAndLazyPartOnSingleThread() throws Exception {
        assertMemoryLeak(() -> {
            BatchOperatorWhiteBoxVerifiers.verifyBatchRoundsEarlyEndAndLazyPart(sqlExecutionContext);

            execute("CREATE TABLE br AS (SELECT (x % 8)::INT k, ('s' || (x % 8))::SYMBOL s, x v, rpad('v' || x, 32, 'z')::VARCHAR txt, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE br CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final String[] queries = {
                    "SELECT * FROM br LATEST ON ts PARTITION BY s ORDER BY s",
                    "SELECT * FROM br LATEST ON ts PARTITION BY s LIMIT 3",
                    "SELECT ts, k, sum(v) FROM br SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM br SAMPLE BY 1h FILL(PREV) LIMIT 5",
            };
            final String[] expected = buildBatchRoundsExpected();
            final long[] expectedLimitLines = {-1, 4, -1, 6};
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int run = 0; run < 2; run++) {
                        final String actual = rows(factory, sqlExecutionContext);
                        if (expectedLimitLines[qi] > 0) {
                            Assert.assertEquals(sql + " line count", expectedLimitLines[qi], actual.lines().count());
                        } else {
                            TestUtils.assertEquals(sql + " run=" + run, expected[qi], actual);
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    /**
     * Round-2 #11: {@code BuildSide.SMALLER} joins on 1 thread (both {@code PARALLEL(1)} and
     * {@code sharedQueryWorkerCount == 0}) use {@code SerialJoinSides} directly without {@code FanOutInput} or
     * redundant driver segments across {@code INNER}, {@code LEFT}, {@code RIGHT}, {@code FULL}, {@code CROSS},
     * multi-step joins, and runtime side-flip reuse.
     */
    @Test(timeout = 60_000)
    public void testBuildSideSmallerSingleThreadUsesSerialJoinSides() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE small_a AS (SELECT (x % 20)::INT k, x * 10 v FROM long_sequence(25))", context);
            engine.execute("CREATE TABLE big_b AS (SELECT (x % 20)::INT k, x * 2 w FROM long_sequence(150))", context);
            engine.execute("CREATE TABLE mid_c AS (SELECT (x % 20)::INT k, x * 3 z FROM long_sequence(40))", context);

            // Non-keyed joins (BuildSide.SMALLER) across INNER, LEFT, RIGHT, FULL, CROSS, and multi-step join
            final String[] queries = {
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM small_a a JOIN big_b b ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM big_b b JOIN small_a a ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM small_a a LEFT JOIN big_b b ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM small_a a RIGHT JOIN big_b b ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM small_a a FULL JOIN big_b b ON a.v > b.w",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM small_a a CROSS JOIN big_b b",
                    "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w), sum(c.z) FROM small_a a FULL JOIN big_b b ON a.v > b.w RIGHT JOIN mid_c c ON a.k = c.k",
            };
            final String[] expected = buildSmallJoinExpected();
            Assert.assertEquals(queries.length, expected.length);
            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final String plan = batchRows(compiler, context, "EXPLAIN " + sql);
                TestUtils.assertContains("expected BuildSide.SMALLER note:\n" + plan, plan, "builds the input that reports fewer rows");
                Assert.assertFalse("unexpected Gather in 1T BuildSide.SMALLER plan:\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box in 1T BuildSide.SMALLER plan:\n" + plan, 3, countSeparatorLines(plan));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    BatchWhiteBoxVerifiers.assertSerialJoinSidesWithoutFanOut(factory);
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql, expected[qi], rows(factory, context));
                    Assert.assertEquals("expected 0 launches for " + sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // Flip which side is smaller between Execution 1 and Execution 2 on the same compiled factory
            engine.execute("CREATE TABLE flip_a AS (SELECT (x % 15)::INT k, x * 10 v FROM long_sequence(15))", context);
            engine.execute("CREATE TABLE flip_b AS (SELECT (x % 15)::INT k, x * 2 w FROM long_sequence(80))", context);
            final String flipSql = "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM flip_a a FULL JOIN flip_b b ON a.v > b.w";
            final String exp1 = buildFullJoinGtExpected(new int[]{15}, 80);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(flipSql, context).getRecordCursorFactory()) {
                BatchWhiteBoxVerifiers.assertSerialJoinSidesWithoutFanOut(factory);
                TestUtils.assertEquals("flip run 1 (a smaller)", exp1, rows(factory, context));
                engine.execute("INSERT INTO flip_a SELECT (x % 15)::INT, x * 10 FROM long_sequence(150)", context);
                final String exp2 = buildFullJoinGtExpected(new int[]{15, 150}, 80);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("flip run 2 (b smaller)", exp2, rows(factory, context));
            }
        });

        // Also verify under sharedQueryWorkerCount == 0 (without parallel(1) hint)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s0 AS (SELECT (x % 15)::INT k, x * 10 v FROM long_sequence(20))");
            execute("CREATE TABLE b0 AS (SELECT (x % 15)::INT k, x * 2 w FROM long_sequence(120))");
            final String sql = "SELECT count(), sum(s0.v), sum(b0.w) FROM s0 FULL JOIN b0 ON s0.v > b0.w";
            final String expected = buildFullJoinGtExpected(new int[]{20}, 120);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                BatchWhiteBoxVerifiers.assertSerialJoinSidesWithoutFanOut(factory);
                TestUtils.assertEquals(expected, rows(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-single-thread", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, pool.getFiberRuntime()), configuration, LOG);
        });
    }

    /**
     * The fewest bytes that this thread allocated to compile, run and close {@code sql}, of several times.
     */
    private static long allocatedBytes(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long least = Long.MAX_VALUE;
        for (int i = 0; i < 20; i++) {
            final long before = threads.getCurrentThreadAllocatedBytes();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    cursor.getRecord();
                }
            }
            least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
        }
        return least;
    }

    /**
     * Runs {@code factory}, checks its sorted rows against {@code expectedSorted}, and asserts that all drivers of a
     * segment exist, or that no segment has another driver than the first.
     */
    private static void assertBuiltDrivers(String sql, boolean isParallel, RecordCursorFactory factory, String expectedSorted, SqlExecutionContext context) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        int most = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            final BatchExecution execution = ((BatchRecordCursorFactory) factory.getBaseFactory()).getOpenedExecutionForTesting();
            DriverSegment segment;
            for (int i = 0; (segment = execution.getSegmentForTesting(i)) != null; i++) {
                Assert.assertTrue(sql, segment.getDriverCount() == 1 || segment.getDriverCount() == 5);
                most = Math.max(most, segment.getBuiltDriverCountForTesting());
            }
        }
        TestUtils.assertEquals(sql, expectedSorted, sortedRows(sink.toString()));
        Assert.assertEquals(sql, isParallel ? 5 : 1, most);
    }

    private static void assertDistinctKeysLimit(String label, String actual, int limit, int keyMod) {
        final String[] lines = actual.split("\n");
        Assert.assertEquals(label + " line count", limit + 1, lines.length);
        TestUtils.assertEquals(label + " header", "k", lines[0]);
        final boolean[] seen = new boolean[keyMod];
        for (int i = 1; i < lines.length; i++) {
            final int key = Integer.parseInt(lines[i]);
            Assert.assertTrue(label + " key out of range: " + key, key >= 0 && key < keyMod);
            Assert.assertFalse(label + " duplicate key: " + key, seen[key]);
            seen[key] = true;
        }
    }

    /**
     * Keeps the first column of every batch of {@code factory}, at least {@code least} of them with an owner, up to the last
     * one, and asserts that none changed. {@code inspect}: gets the factory after the first batch.
     */
    private static void assertKeptBatchesStay(
            String sql,
            RecordCursorFactory factory,
            int least,
            @Nullable Consumer<BatchRecordCursorFactory> inspect
    ) throws SqlException {
        final ObjList<QuietCloseable> pins = new ObjList<>();
        final ObjList<ColumnView> views = new ObjList<>();
        final ObjList<LongList> snapshots = new ObjList<>();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
            while (batch.poll() == ResultBatch.Status.READY) {
                if (inspect != null && pins.size() == 0) {
                    inspect.accept((BatchRecordCursorFactory) factory.getBaseFactory());
                }
                final ColumnView col = Objects.requireNonNull(batch.denseColumn(0));
                final QuietCloseable pin = col.retainData();
                final int count = batch.remaining();
                if (pin != null) {
                    pins.add(pin);
                    final LongList snapshot = new LongList(count);
                    for (int i = 0; i < count; i++) {
                        snapshot.add(readLong(col, i));
                    }
                    final ColumnView copy = new ColumnView();
                    copy.copyFrom(col);
                    views.add(copy);
                    snapshots.add(snapshot);
                }
                batch.skip(count);
            }
            Assert.assertTrue(sql + " expected multiple zero-copy retained batches, got " + pins.size(), pins.size() >= least);
            for (int b = 0, nb = views.size(); b < nb; b++) {
                final ColumnView retained = views.getQuick(b);
                final LongList expected = snapshots.getQuick(b);
                for (int i = 0, nr = expected.size(); i < nr; i++) {
                    Assert.assertEquals(sql + " batch=" + b + " row=" + i, expected.getQuick(i), readLong(retained, i));
                }
            }
        } finally {
            Misc.freeObjList(pins);
        }
    }

    private static void assertZeroLaunches(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final String actual = rows(factory, context);
            TestUtils.assertEquals(sql, expected, actual);
            Assert.assertEquals("expected 0 fiber launches for " + sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
        }
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static String[] buildBatchRoundsExpected() {
        // br: x=1..10_000, k=x%8, s='s'+(x%8), v=x, txt=rpad('v'+x, 32, 'z'), ts=DAY1_TS+(x-1)*1s
        final StringSink latest = new StringSink();
        latest.put("k\ts\tv\ttxt\tts\n");
        for (int m = 0; m < 8; m++) {
            final int x = m == 0 ? 10_000 : 9_992 + m;
            final String prefix = "v" + x;
            latest.put(m).put("\ts").put(m).put('\t').put(x).put('\t').put(prefix);
            for (int p = prefix.length(); p < 32; p++) {
                latest.put('z');
            }
            latest.put('\t');
            MicrosTimestampDriver.INSTANCE.append(latest, DAY1_TS + (x - 1L) * SEC_MICROS);
            latest.put('\n');
        }
        final String sampleBy = buildSampleByHourlyExpected(10_000, 8);
        return new String[]{latest.toString(), "", sampleBy, ""};
    }

    private static String[] buildBigDimExpected() {
        final int n = 50_000;
        final int mod = 20;
        final int symMod = 15;

        // Q0: SELECT v + 1 FROM big WHERE v % 5 = 0
        final StringSink q0 = new StringSink();
        q0.put("column\n");
        for (int x = 5; x <= n; x += 5) {
            q0.put(x + 1L).put('\n');
        }

        // Q1: SELECT k, count(), sum(v) FROM big GROUP BY k ORDER BY k
        // Q2: SELECT big.k, sum(big.v), max(dim.w) FROM big JOIN dim ON big.k = dim.k GROUP BY big.k ORDER BY big.k
        final long[] cntByK = new long[mod];
        final long[] sumByK = new long[mod];
        for (int x = 1; x <= n; x++) {
            final int k = x % mod;
            cntByK[k]++;
            sumByK[k] += x;
        }
        final StringSink q1 = new StringSink();
        q1.put("k\tcount\tsum\n");
        final StringSink q2 = new StringSink();
        q2.put("k\tsum\tmax\n");
        for (int k = 0; k < mod; k++) {
            q1.put(k).put('\t').put(cntByK[k]).put('\t').put(sumByK[k]).put('\n');
            if (k >= 1) {
                q2.put(k).put('\t').put(sumByK[k]).put('\t').put(k * 3L).put('\n');
            }
        }

        // Q3: SELECT k, v FROM big ORDER BY v DESC, k LIMIT 25
        final StringSink q3 = new StringSink();
        q3.put("k\tv\n");
        for (int x = n; x > n - 25; x--) {
            q3.put(x % mod).put('\t').put(x).put('\n');
        }

        // Q4: SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM big WHERE v <= 5_000
        final StringSink q4 = new StringSink();
        q4.put("k\tsum\n");
        final long[] winSum = new long[mod];
        for (int x = 1; x <= 5_000; x++) {
            final int k = x % mod;
            winSum[k] += x;
            q4.put(k).put('\t').put((double) winSum[k]).put('\n');
        }

        // Q5: SELECT * FROM big LATEST ON ts PARTITION BY s ORDER BY s
        final String q5 = buildLatestOnSymbolExpected(n, mod, symMod);

        // Q6 & Q7: SAMPLE BY 1h FILL(PREV) and ALIGN TO FIRST OBSERVATION (all 14*20 buckets non-empty)
        final String q6 = buildSampleByHourlyExpected(n, mod);

        // Q8: SELECT v FROM big WHERE v <= 1_000 UNION ALL SELECT w FROM dim
        final StringSink q8 = new StringSink();
        q8.put("v\n");
        for (int x = 1; x <= 1_000; x++) {
            q8.put(x).put('\n');
        }
        for (int x = 1; x <= 20; x++) {
            q8.put(x * 3L).put('\n');
        }

        // Q9 & Q10: UNION ALL ORDER BY ts [DESC] (equal timestamps emit earlier stream big before dim)
        final StringSink q9 = new StringSink();
        q9.put("ts\tv\n");
        for (int x = 1; x <= n; x++) {
            final long ts = DAY1_TS + (x - 1L) * SEC_MICROS;
            MicrosTimestampDriver.INSTANCE.append(q9, ts);
            q9.put('\t').put(x).put('\n');
            if (x <= 20) {
                MicrosTimestampDriver.INSTANCE.append(q9, ts);
                q9.put('\t').put(x * 3L).put('\n');
            }
        }
        final StringSink q10 = new StringSink();
        q10.put("ts\tv\n");
        for (int x = n; x >= 1; x--) {
            final long ts = DAY1_TS + (x - 1L) * SEC_MICROS;
            MicrosTimestampDriver.INSTANCE.append(q10, ts);
            q10.put('\t').put(x).put('\n');
            if (x <= 20) {
                MicrosTimestampDriver.INSTANCE.append(q10, ts);
                q10.put('\t').put(x * 3L).put('\n');
            }
        }

        // Q11: SELECT count(), sum(big.v), sum(dim.w) FROM big SPLICE JOIN dim ON (k)
        // big.k in 1..19 each appear n/20 = 2_500 times and match dim[k] (w=3*k); dim[20] (w=60) is unmatched right row
        final long spliceCount = n + 1L;
        final long spliceSumV = (long) n * (n + 1L) / 2L;
        long spliceSumW = 60L;
        for (int k = 1; k < mod; k++) {
            spliceSumW += cntByK[k] * (k * 3L);
        }
        final String q11 = "count\tsum\tsum1\n" + spliceCount + "\t" + spliceSumV + "\t" + spliceSumW + "\n";

        return new String[]{
                q0.toString(), q1.toString(), q2.toString(), q3.toString(),
                q4.toString(), q5, q6, q6,
                q8.toString(), q9.toString(), q10.toString(), q11,
        };
    }

    private static String buildDriversBuiltExpected(int qi, int day1Rows, int day2Rows) {
        final StringSink sink = new StringSink();
        switch (qi) {
            case 0 -> {
                sink.put("a\n");
                for (int x = 1; x <= day1Rows; x++) {
                    if (x % 10 < 7) {
                        sink.put(x + 1L).put('\n');
                    }
                }
                for (int x = 1; x <= day2Rows; x++) {
                    if (x % 10 < 7) {
                        sink.put(x + 1L).put('\n');
                    }
                }
            }
            case 1 -> {
                final long sum = (long) day1Rows * (day1Rows + 1L) / 2L + (long) day2Rows * (day2Rows + 1L) / 2L;
                sink.put("s\tm\n").put(sum).put("\t9\n");
            }
            case 2 -> {
                final long[] sums = new long[10];
                for (int x = 1; x <= day1Rows; x++) {
                    sums[x % 10] += x;
                }
                for (int x = 1; x <= day2Rows; x++) {
                    sums[x % 10] += x;
                }
                sink.put("k\ts\n");
                for (int k = 0; k < 10; k++) {
                    sink.put(k).put('\t').put(sums[k]).put('\n');
                }
            }
            case 3 -> {
                final TreeMap<Long, Long> buckets = new TreeMap<>();
                for (int x = 1; x <= day1Rows; x++) {
                    final long bucket = DAY1_TS + ((x - 1L) / 3_600L) * HOUR_MICROS;
                    buckets.merge(bucket, (long) x, Long::sum);
                }
                for (int x = 1; x <= day2Rows; x++) {
                    final long bucket = DAY2_TS + ((x - 1L) / 3_600L) * HOUR_MICROS;
                    buckets.merge(bucket, (long) x, Long::sum);
                }
                sink.put("ts\ts\n");
                for (var entry : buckets.entrySet()) {
                    MicrosTimestampDriver.INSTANCE.append(sink, entry.getKey());
                    sink.put('\t').put(entry.getValue()).put('\n');
                }
            }
            case 4 -> {
                sink.put("v\n");
                for (int x = 1; x <= day1Rows; x++) {
                    sink.put(x).put('\n');
                }
                for (int x = 1; x <= day2Rows; x++) {
                    sink.put(x).put('\n');
                }
            }
            case 5 -> {
                final int latestEnd = day2Rows > 0 ? day2Rows : day1Rows;
                sink.put("v\n");
                for (int x = latestEnd - 9; x <= latestEnd; x++) {
                    sink.put(x).put('\n');
                }
            }
            case 6 -> {
                final long[] running = new long[10];
                sink.put("v\ts\n");
                for (int x = 1; x <= day1Rows; x++) {
                    final int k = x % 10;
                    running[k] += x;
                    sink.put(x).put('\t').put((double) running[k]).put('\n');
                }
                for (int x = 1; x <= day2Rows; x++) {
                    final int k = x % 10;
                    running[k] += x;
                    sink.put(x).put('\t').put((double) running[k]).put('\n');
                }
            }
            case 7 -> {
                sink.put("v\n");
                for (int x = 1; x <= day1Rows; x++) {
                    sink.put(x).put('\n').put(x + 1L).put('\n');
                }
                for (int x = 1; x <= day2Rows; x++) {
                    sink.put(x).put('\n').put(x + 1L).put('\n');
                }
            }
            case 8 -> {
                sink.put("v\tw\n");
                final int overlap = Math.min(day1Rows, day2Rows);
                for (int x = 1; x <= overlap; x++) {
                    // x appears twice in t -> 2 * 2 = 4 matches in self-join
                    for (int c = 0; c < 4; c++) {
                        sink.put(x).put('\t').put(x).put('\n');
                    }
                }
                final int maxV = Math.max(day1Rows, day2Rows);
                for (int x = overlap + 1; x <= maxV; x++) {
                    sink.put(x).put('\t').put(x).put('\n');
                }
            }
            default -> throw new IllegalArgumentException("unexpected query index: " + qi);
        }
        return sink.toString();
    }

    private static String[] buildFirstDriverExpected(int n) {
        final StringSink q0 = new StringSink();
        q0.put("a\n");
        final StringSink q1 = new StringSink();
        q1.put("a\n");
        final long[] groupSum = new long[10];
        final int hours = (n + 3_599) / 3_600;
        final long[] hourSum = new long[hours];
        long totalSum = 0;
        for (int x = 1; x <= n; x++) {
            final int k = x % 10;
            q0.put(x + 1L).put('\n');
            if (k < 7) {
                q1.put(x + 1L).put('\n');
            }
            groupSum[k] += x;
            hourSum[(x - 1) / 3_600] += x;
            totalSum += x;
        }
        final StringSink q2 = new StringSink();
        q2.put("v\n");
        for (int x = n - 9; x <= n; x++) {
            q2.put(x).put('\n');
        }
        final StringSink q3 = new StringSink();
        q3.put("v\n");
        for (int i = 0; i < 10; i++) {
            q3.put(3 + i * 10).put('\n');
        }
        final String q4 = "c\ts\tm\n" + n + "\t" + totalSum + "\t9\n";
        final StringSink q5 = new StringSink();
        q5.put("k\ts\n");
        final StringSink q6 = new StringSink();
        q6.put("k\n");
        for (int k = 0; k < 10; k++) {
            q5.put(k).put('\t').put(groupSum[k]).put('\n');
            q6.put(k).put('\n');
        }
        final StringSink q7 = new StringSink();
        q7.put("ts\ts\n");
        for (int h = 0; h < hours; h++) {
            MicrosTimestampDriver.INSTANCE.append(q7, DAY1_TS + h * HOUR_MICROS);
            q7.put('\t').put(hourSum[h]).put('\n');
        }
        final StringSink q8 = new StringSink();
        q8.put("k\tv\n");
        for (int x = n; x > n - 5; x--) {
            q8.put(x % 10).put('\t').put(x).put('\n');
        }
        return new String[]{
                q0.toString(), q1.toString(), q2.toString(), q3.toString(),
                q4, q5.toString(), q6.toString(), q7.toString(), q8.toString(),
        };
    }

    private static String buildFullJoinGtExpected(int[] leftBatchSizes, int rightRows) {
        final List<Long> leftV = new ArrayList<>();
        for (int size : leftBatchSizes) {
            for (int x = 1; x <= size; x++) {
                leftV.add(x * 10L);
            }
        }
        final long[] rightW = new long[rightRows];
        for (int y = 1; y <= rightRows; y++) {
            rightW[y - 1] = y * 2L;
        }
        final boolean[] rightMatched = new boolean[rightRows];
        long count = 0;
        long sumV = 0;
        long sumW = 0;
        for (long v : leftV) {
            boolean matched = false;
            for (int j = 0; j < rightRows; j++) {
                if (v > rightW[j]) {
                    count++;
                    sumV += v;
                    sumW += rightW[j];
                    matched = true;
                    rightMatched[j] = true;
                }
            }
            if (!matched) {
                count++;
                sumV += v;
            }
        }
        for (int j = 0; j < rightRows; j++) {
            if (!rightMatched[j]) {
                count++;
                sumW += rightW[j];
            }
        }
        return "count\tsum\tsum1\n" + count + "\t" + sumV + "\t" + sumW + "\n";
    }

    private static String buildGroupSumExpected(int n, int mod, String sumColName) {
        final long[] sums = new long[mod];
        for (int x = 1; x <= n; x++) {
            sums[x % mod] += x;
        }
        final StringSink sink = new StringSink();
        sink.put("k\t").put(sumColName).put('\n');
        for (int k = 0; k < mod; k++) {
            sink.put(k).put('\t').put(sums[k]).put('\n');
        }
        return sink.toString();
    }

    private static String buildGuardedLeftJoinExpected(int rightRows, int mod, int minRightX) {
        final long[] counts = new long[mod];
        final long[] sums = new long[mod];
        for (int x = minRightX; x <= rightRows; x++) {
            final int k = x % mod;
            counts[k]++;
            sums[k] += x;
        }
        final StringSink sink = new StringSink();
        sink.put("k\tcount\tsum\n");
        for (int k = 1; k < mod; k++) {
            if (counts[k] > 0) {
                sink.put(k).put('\t').put(counts[k]).put('\t').put(sums[k]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String buildLatestOnSymbolExpected(int n, int kMod, int symMod) {
        final int[] latestX = new int[symMod];
        for (int x = 1; x <= n; x++) {
            latestX[x % symMod] = x;
        }
        final List<Integer> order = new ArrayList<>(symMod);
        for (int m = 0; m < symMod; m++) {
            order.add(m);
        }
        order.sort(Comparator.comparing(m -> "s" + m));
        final StringSink sink = new StringSink();
        sink.put("k\tv\ts\tts\n");
        for (int m : order) {
            final int x = latestX[m];
            sink.put(x % kMod).put('\t').put(x).put("\ts").put(m).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, DAY1_TS + (x - 1L) * SEC_MICROS);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String[] buildMExpected(int rowCount) {
        final StringSink q0 = new StringSink();
        q0.put("column\n");
        final long[] groupSum = new long[10];
        long cntGt10 = 0;
        long sumGt10 = 0;
        final StringSink q4 = new StringSink();
        q4.put("k\tsum\n");
        final long[] winSum = new long[10];
        for (int x = 1; x <= rowCount; x++) {
            final int k = x % 10;
            if (x % 3 == 0) {
                q0.put(x + 1L).put('\n');
            }
            if (x > 10) {
                cntGt10++;
                sumGt10 += x;
            }
            groupSum[k] += x;
            winSum[k] += x;
            q4.put(k).put('\t').put((double) winSum[k]).put('\n');
        }
        final String q1 = "count\tsum\n" + cntGt10 + "\t" + sumGt10 + "\n";
        final StringSink q2 = new StringSink();
        q2.put("k\tsum\n");
        for (int k = 0; k < 10; k++) {
            q2.put(k).put('\t').put(groupSum[k]).put('\n');
        }
        final StringSink q3 = new StringSink();
        q3.put("k\tv\n");
        for (int x = rowCount; x > rowCount - 20; x--) {
            q3.put(x % 10).put('\t').put(x).put('\n');
        }
        return new String[]{q0.toString(), q1, q2.toString(), q3.toString(), q4.toString()};
    }

    private static String[] buildRuntimeFastPathExpected(int day1Rows, int day2Rows) {
        final int total = day1Rows + day2Rows;
        final int[] tk = new int[total];
        final long[] tv = new long[total];
        final long[] tts = new long[total];
        int pos = 0;
        for (int x = 1; x <= day1Rows; x++) {
            tk[pos] = x % 30;
            tv[pos] = x;
            tts[pos] = DAY1_TS + (x - 1L) * SEC_MICROS;
            pos++;
        }
        for (int x = 1; x <= day2Rows; x++) {
            tk[pos] = x % 30;
            tv[pos] = x + 1_000L;
            tts[pos] = DAY2_TS + (x - 1L) * SEC_MICROS;
            pos++;
        }

        // Q0 & Q1: ORDER BY v DESC, k and ORDER BY ts DESC (both strictly increasing with pos)
        final StringSink q0 = new StringSink();
        q0.put("k\tv\n");
        for (int i = total - 1; i >= 0; i--) {
            q0.put(tk[i]).put('\t').put(tv[i]).put('\n');
        }
        final String q0Str = q0.toString();

        // Q2: SELECT count(), sum(t.v), sum(d.w) FROM t JOIN d ON t.k = d.k
        // Q4: SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t
        // Q5: SELECT count(), sum(t.v), sum(d.w) FROM t SPLICE JOIN d ON (k)
        // Q6: SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k
        long joinCount = 0;
        long joinSumV = 0;
        long joinSumW = 0;
        long spliceSumV = 0;
        long spliceSumW = 30L; // d row k=30 (w=30) has no match in t
        final long[] winSum = new long[30];
        final StringSink q4 = new StringSink();
        q4.put("k\tv\ts\n");
        final TreeMap<Long, long[]> hourlyBuckets = new TreeMap<>();
        for (int i = 0; i < total; i++) {
            final int k = tk[i];
            final long v = tv[i];
            spliceSumV += v;
            if (k >= 1) {
                joinCount++;
                joinSumV += v;
                joinSumW += k;
                spliceSumW += k;
            }
            winSum[k] += v;
            q4.put(k).put('\t').put(v).put('\t').put((double) winSum[k]).put('\n');
            final long bucketTs = DAY1_TS + ((tts[i] - DAY1_TS) / HOUR_MICROS) * HOUR_MICROS;
            final long[] perK = hourlyBuckets.computeIfAbsent(bucketTs, _ -> new long[30]);
            perK[k] += v;
        }
        final String q2 = "count\tsum\tsum1\n" + joinCount + "\t" + joinSumV + "\t" + joinSumW + "\n";
        final String q5 = "count\tsum\tsum1\n" + (total + 1L) + "\t" + spliceSumV + "\t" + spliceSumW + "\n";

        final StringSink q6 = new StringSink();

        q6.put("ts\tk\tsum\n");
        for (var entry : hourlyBuckets.entrySet()) {
            final long bucketTs = entry.getKey();
            final long[] perK = entry.getValue();
            for (int k = 0; k < 30; k++) {
                if (perK[k] > 0) {
                    MicrosTimestampDriver.INSTANCE.append(q6, bucketTs);
                    q6.put('\t').put(k).put('\t').put(perK[k]).put('\n');
                }
            }
        }

        // Q7 & Q8: UNION ALL ORDER BY ts [DESC] (equal timestamps emit earlier stream t before d)
        final StringSink q7 = new StringSink();
        q7.put("ts\tv\n");
        for (int i = 0; i < total; i++) {
            MicrosTimestampDriver.INSTANCE.append(q7, tts[i]);
            q7.put('\t').put(tv[i]).put('\n');
            if (i < 30) {
                MicrosTimestampDriver.INSTANCE.append(q7, tts[i]);
                q7.put('\t').put(i + 1L).put('\n');
            }
        }
        final StringSink q8 = new StringSink();
        q8.put("ts\tv\n");
        for (int i = total - 1; i >= 0; i--) {
            MicrosTimestampDriver.INSTANCE.append(q8, tts[i]);
            q8.put('\t').put(tv[i]).put('\n');
            if (i < 30) {
                MicrosTimestampDriver.INSTANCE.append(q8, tts[i]);
                q8.put('\t').put(i + 1L).put('\n');
            }
        }

        return new String[]{
                q0Str, q0Str, q2, "", q4.toString(), q5, q6.toString(), q7.toString(), q8.toString(),
        };
    }

    private static String buildSampleByHourlyExpected(int n, int mod) {
        final int hours = (n + 3_599) / 3_600;
        final long[][] sums = new long[hours][mod];
        for (int x = 1; x <= n; x++) {
            sums[(x - 1) / 3_600][x % mod] += x;
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tsum\n");
        for (int h = 0; h < hours; h++) {
            final long bucketTs = DAY1_TS + h * HOUR_MICROS;
            for (int k = 0; k < mod; k++) {
                MicrosTimestampDriver.INSTANCE.append(sink, bucketTs);
                sink.put('\t').put(k).put('\t').put(sums[h][k]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String[] buildSingleBoxExpected() {
        final int n = 30_000;
        final int mod = 15;
        final int symMod = 12;

        // Q0: SELECT k, sum(v) s FROM t GROUP BY k ORDER BY k
        final String q0 = buildGroupSumExpected(n, mod, "s");

        // Q2: SELECT first(v), last(v), string_agg(s::VARCHAR, ',') FROM (SELECT v, s FROM t WHERE v <= 200)
        final StringSink q2 = new StringSink();
        q2.put("first\tlast\tstring_agg\n1\t200\t");
        for (int x = 1; x <= 200; x++) {
            if (x > 1) {
                q2.put(',');
            }
            q2.put('s').put(x % symMod);
        }
        q2.put('\n');

        // Q3 & Q4: LATEST ON ts PARTITION BY s ORDER BY s
        final String q3 = buildLatestOnSymbolExpected(n, mod, symMod);

        // Q5 & Q6: SAMPLE BY 1h FILL(PREV) and ALIGN TO FIRST OBSERVATION
        final String q5 = buildSampleByHourlyExpected(n, mod);

        // Q7 & Q8: t UNION ALL u ORDER BY ts [DESC] (t and u are identical)
        final StringSink q7 = new StringSink();
        q7.put("ts\tv\n");
        for (int x = 1; x <= n; x++) {
            final long ts = DAY1_TS + (x - 1L) * SEC_MICROS;
            for (int c = 0; c < 2; c++) {
                MicrosTimestampDriver.INSTANCE.append(q7, ts);
                q7.put('\t').put(x).put('\n');
            }
        }
        final StringSink q8 = new StringSink();
        q8.put("ts\tv\n");
        for (int x = n; x >= 1; x--) {
            final long ts = DAY1_TS + (x - 1L) * SEC_MICROS;
            for (int c = 0; c < 2; c++) {
                MicrosTimestampDriver.INSTANCE.append(q8, ts);
                q8.put('\t').put(x).put('\n');
            }
        }

        // Q9: SELECT count() FROM t a JOIN d b ON a.v > b.w
        long gtCount = 0;
        for (int y = 1; y <= mod; y++) {
            gtCount += n - y * 5L;
        }
        final String q9 = "count\n" + gtCount + "\n";

        // Q10: INNER JOIN on k, Q11: LEFT JOIN on k
        long innerCnt = 0;
        long innerSumV = 0;
        long innerSumW = 0;
        long totalSumV = 0;
        for (int x = 1; x <= n; x++) {
            final int k = x % mod;
            totalSumV += x;
            if (k >= 1) {
                innerCnt++;
                innerSumV += x;
                innerSumW += k * 5L;
            }
        }
        final String q10 = "count\tsum\tsum1\n" + innerCnt + "\t" + innerSumV + "\t" + innerSumW + "\n";
        final String q11 = "count\tsum\tsum1\n" + n + "\t" + totalSumV + "\t" + innerSumW + "\n";

        // Q12: SELECT count() FROM t a JOIN d b ON a.k = b.k JOIN u c ON a.k = c.k WHERE c.v <= 200
        long q12Count = 0;
        final long rowsPerK = n / mod;
        for (int x = 1; x <= 200; x++) {
            if (x % mod >= 1) {
                q12Count += rowsPerK;
            }
        }
        final String q12 = "count\n" + q12Count + "\n";

        return new String[]{
                q0, "", q2.toString(), q3, q3, q5, q5, q7.toString(), q8.toString(), q9, q10, q11, q12,
        };
    }

    private static String[] buildSmallJoinExpected() {
        final int na = 25;
        final int nb = 150;
        final int nc = 40;
        final int[] ak = new int[na];
        final long[] av = new long[na];
        for (int x = 1; x <= na; x++) {
            ak[x - 1] = x % 20;
            av[x - 1] = x * 10L;
        }
        final long[] bw = new long[nb];
        for (int y = 1; y <= nb; y++) {
            bw[y - 1] = y * 2L;
        }
        final int[] ck = new int[nc];
        final long[] cz = new long[nc];
        for (int z = 1; z <= nc; z++) {
            ck[z - 1] = z % 20;
            cz[z - 1] = z * 3L;
        }

        long innerCnt = 0;
        long innerSumV = 0;
        long innerSumW = 0;
        long leftOnlyCnt = 0;
        long leftOnlySumV = 0;
        final boolean[] bMatched = new boolean[nb];
        final List<long[]> fullRows = new ArrayList<>(); // {a_k or -1, a_v or -1, b_w or -1}
        for (int i = 0; i < na; i++) {
            boolean matched = false;
            for (int j = 0; j < nb; j++) {
                if (av[i] > bw[j]) {
                    innerCnt++;
                    innerSumV += av[i];
                    innerSumW += bw[j];
                    matched = true;
                    bMatched[j] = true;
                    fullRows.add(new long[]{ak[i], av[i], bw[j]});
                }
            }
            if (!matched) {
                leftOnlyCnt++;
                leftOnlySumV += av[i];
                fullRows.add(new long[]{ak[i], av[i], -1});
            }
        }
        long rightOnlyCnt = 0;
        long rightOnlySumW = 0;
        for (int j = 0; j < nb; j++) {
            if (!bMatched[j]) {
                rightOnlyCnt++;
                rightOnlySumW += bw[j];
                fullRows.add(new long[]{-1, -1, bw[j]});
            }
        }

        final String inner = "count\tsum\tsum1\n" + innerCnt + "\t" + innerSumV + "\t" + innerSumW + "\n";
        final String left = "count\tsum\tsum1\n" + (innerCnt + leftOnlyCnt) + "\t" + (innerSumV + leftOnlySumV) + "\t" + innerSumW + "\n";
        final String right = "count\tsum\tsum1\n" + (innerCnt + rightOnlyCnt) + "\t" + innerSumV + "\t" + (innerSumW + rightOnlySumW) + "\n";
        final String full = "count\tsum\tsum1\n" + (innerCnt + leftOnlyCnt + rightOnlyCnt) + "\t" + (innerSumV + leftOnlySumV) + "\t" + (innerSumW + rightOnlySumW) + "\n";

        long crossCnt = (long) na * nb;
        long sumAllA = 0;
        for (long v : av) {
            sumAllA += v;
        }
        long sumAllB = 0;
        for (long w : bw) {
            sumAllB += w;
        }
        final String cross = "count\tsum\tsum1\n" + crossCnt + "\t" + (sumAllA * nb) + "\t" + (sumAllB * na) + "\n";

        long multiCnt = 0;
        long multiSumV = 0;
        long multiSumW = 0;
        long multiSumZ = 0;
        for (int c = 0; c < nc; c++) {
            boolean matched = false;
            for (long[] ab : fullRows) {
                if (ab[0] == ck[c]) {
                    multiCnt++;
                    if (ab[1] >= 0) {
                        multiSumV += ab[1];
                    }
                    if (ab[2] >= 0) {
                        multiSumW += ab[2];
                    }
                    multiSumZ += cz[c];
                    matched = true;
                }
            }
            if (!matched) {
                multiCnt++;
                multiSumZ += cz[c];
            }
        }
        final String multi = "count\tsum\tsum1\tsum2\n" + multiCnt + "\t" + multiSumV + "\t" + multiSumW + "\t" + multiSumZ + "\n";

        return new String[]{inner, inner, left, right, full, cross, multi};
    }

    private static long countSeparatorLines(String plan) {
        final int tableEnd = plan.indexOf("\n\n");
        final String table = tableEnd > 0 ? plan.substring(0, tableEnd) : plan;
        return table.lines().filter(line -> line.startsWith("----")).count();
    }

    private static void createRows(CairoEngine engine, SqlExecutionContext context, int rows) throws SqlException {
        engine.execute("DROP TABLE IF EXISTS t", context);
        engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
    }

    private static long readLong(ColumnView col, int row) {
        final int physical = col.getIndexAddress() == 0
                ? col.getIdentityStart() + col.getIdentityStep() * row
                : Unsafe.getInt(col.getIndexAddress() + ((long) row << 2));
        return Unsafe.getLong(col.getDataAddress() + ((long) physical << 3));
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        return rowsWithEvidence(factory, context, null);
    }

    private static String rowsWithEvidence(RecordCursorFactory factory, SqlExecutionContext context, PlanAnalysis evidence) throws SqlException {
        final StringSink sink = new StringSink();
        try (
                BatchMetrics ignored = evidence != null ? BatchMetrics.open(evidence) : null;
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String sortedRows(String rows) {
        final String[] lines = rows.split("\n");
        Arrays.sort(lines, 1, lines.length);
        return String.join("\n", lines);
    }

    private String batchRows(String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return batchRows(compiler, sqlExecutionContext, sql);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
