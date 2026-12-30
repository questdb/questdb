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
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Single-thread zero-framework-tax fast-path verification suite (Test Gap 13: H9, H10, H11, and H12).
 */
public class BatchSingleThreadFastPathTest extends AbstractCairoTest {
    // what the batch engine allocates in Java for a small query beyond legacy, about 33 kB, with some room
    private static final long MAX_BYTES_OVER_LEGACY = 40_000;
    // the operators of a driver, which the build makes for every one, and the places of a driver in lists
    private static final long MAX_WORKER_BYTES = 512;

    /**
     * H9: Zero fiber launches on 1-driver segments ({@code 2_049} and {@code 16_384} rows), under
     * {@code PARALLEL(1)}, and with {@code sharedQueryWorkerCount == 0}.
     */
    @Test(timeout = 60_000)
    public void testZeroFiberLaunchesOnSingleDriverSegmentsAndParallelOne() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1-morsel tables (2_049 and 16_384 rows -> activeDriverCount == 1)
            for (int rowCount : new int[]{2_049, 16_384}) {
                engine.execute("DROP TABLE IF EXISTS m", context);
                engine.execute("CREATE TABLE m AS (SELECT (x % 10)::INT k, x v, ('s' || (x % 7))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                for (String sql : new String[]{
                        "SELECT v + 1 FROM m WHERE v % 3 = 0",
                        "SELECT count(), sum(v) FROM m WHERE v > 10",
                        "SELECT k, sum(v) FROM m GROUP BY k ORDER BY k",
                        "SELECT k, v FROM m ORDER BY v DESC LIMIT 20",
                        "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM m",
                }) {
                    assertZeroLaunches(sql, compiler, context, runtime);
                }
            }

            // Large 50_000-row tables under PARALLEL(1) across every major operator
            engine.execute("CREATE TABLE big AS (SELECT (x % 20)::INT k, x v, ('s' || (x % 15))::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(50_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dim AS (SELECT x::INT k, (x * 3)::LONG w, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY", context);
            for (String sql : new String[]{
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
            }) {
                assertZeroLaunches(sql, compiler, context, runtime);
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
                engine.getBatchTestHooks().setMergeObserver((build, task, tasks) -> mergeTasks.incrementAndGet());
                try {
                    final PlanAnalysis spliceEvidence = PlanAnalysis.forMetrics();
                    final PlanAnalysis sampleByEvidence = PlanAnalysis.forMetrics();
                    for (int i = 0; i < queries.length; i++) {
                        final String expected = rows(compiler, context, QueryEngine.LEGACY, queries[i]);
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final String actual = i == 5 ? rowsWithEvidence(factories[i], context, spliceEvidence)
                                : i == 6 ? rowsWithEvidence(factories[i], context, sampleByEvidence)
                                  : rows(factories[i], context);
                        if (i == 3) {
                            Assert.assertEquals(16, actual.lines().count());
                        } else {
                            TestUtils.assertEquals(queries[i] + " (1_000 rows)", expected, actual);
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
                final PlanAnalysis sampleByParallelEvidence = PlanAnalysis.forMetrics();
                for (int i = 0; i < queries.length; i++) {
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, queries[i]);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = i == 6 ? rowsWithEvidence(factories[i], context, sampleByParallelEvidence)
                            : rows(factories[i], context);
                    if (i == 3) {
                        Assert.assertEquals(16, actual.lines().count());
                    } else {
                        TestUtils.assertEquals(queries[i] + " (40_000 rows)", expected, actual);
                    }
                }
                Assert.assertEquals("FirstObservation should open once on multi-driver execution", 1, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("FirstObservation should seed via O(1) scan peek on multi-driver execution", 1, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("FirstObservation should incur zero waits when seeded", 0, sampleByParallelEvidence.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Pass 3: truncate back to 500 rows -> back to activeDriverCount == 1 with 0 fiber launches
                engine.execute("TRUNCATE TABLE t", context);
                engine.execute("INSERT INTO t SELECT (x % 30)::INT, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(500)", context);
                final PlanAnalysis sampleByShrinkEvidence = PlanAnalysis.forMetrics();
                for (int i = 0; i < queries.length; i++) {
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, queries[i]);
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = i == 6 ? rowsWithEvidence(factories[i], context, sampleByShrinkEvidence)
                            : rows(factories[i], context);
                    if (i == 3) {
                        Assert.assertEquals(16, actual.lines().count());
                    } else {
                        TestUtils.assertEquals(queries[i] + " (500 rows)", expected, actual);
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
            for (String sql : singleBoxQueries) {
                final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                Assert.assertFalse("unexpected Partial op in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Partial "));
                Assert.assertFalse("unexpected Gather in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single execution box for " + sql + ":\n" + plan, 3, countSeparatorLines(plan));
                if (!sql.contains("LIMIT 5")) {
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, sql.replace("/*+ parallel(1) */ ", ""));
                    assertZeroLaunches(sql, expected, compiler, context, runtime);
                } else {
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final String actual = rows(compiler, context, QueryEngine.BATCH, sql);
                    Assert.assertEquals(6, actual.lines().count());
                    Assert.assertEquals(launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // GROUP BY k LIMIT N (distinct without aggregates) over a genuinely shared CTE (referenced twice) on 1 thread
            final String sharedLimitSql = """
                    WITH g AS (SELECT k, sum(v) s FROM t GROUP BY k)
                    SELECT /*+ parallel(1) */ * FROM (SELECT k FROM g GROUP BY k LIMIT 5)
                    UNION ALL
                    SELECT /*+ parallel(1) */ * FROM (SELECT k FROM g LIMIT 5)""";
            final String sharedPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sharedLimitSql);
            TestUtils.assertContains("expected Shared Result in shared 1-thread plan:\n" + sharedPlan, sharedPlan, "Shared Result");
            Assert.assertFalse("unexpected Partial in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("Partial "));
            Assert.assertFalse("unexpected merges partial groups in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("merges partial groups"));
            Assert.assertFalse("unexpected Gather in shared 1-thread plan:\n" + sharedPlan, sharedPlan.contains("Gather"));
            final long launchesBeforeShared = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final String sharedRows = rows(compiler, context, QueryEngine.BATCH, sharedLimitSql);
            Assert.assertEquals(11, sharedRows.lines().count());
            Assert.assertEquals("expected 0 launches on shared 1-thread plan", launchesBeforeShared, runtime.getLaunchCount(LaunchResult.LAUNCHED));

            // GuardedReadPlan (LEFT JOIN with runtime filter on right timestamp) on 1 thread -> GuardedSource, single box
            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setStr(0, "2024-01-01T00:05:00.000000Z");
            final String guardedSql = "SELECT /*+ parallel(1) */ d.k, count(t.v), sum(t.v) FROM d LEFT JOIN t ON d.k = t.k WHERE t.ts >= $1 GROUP BY d.k ORDER BY d.k";
            final String guardedPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + guardedSql);
            TestUtils.assertContains(guardedPlan, "Conditional Filter");
            Assert.assertFalse("unexpected Partial in guarded 1-thread plan:\n" + guardedPlan, guardedPlan.contains("Partial "));
            Assert.assertFalse("unexpected Gather in guarded 1-thread plan:\n" + guardedPlan, guardedPlan.contains("Gather"));
            Assert.assertEquals("expected single box for guarded 1-thread plan:\n" + guardedPlan, 3, countSeparatorLines(guardedPlan));
            assertZeroLaunches(guardedSql, rows(compiler, context, QueryEngine.LEGACY,
                            "SELECT d.k, count(t.v), sum(t.v) FROM d LEFT JOIN t ON d.k = t.k WHERE t.ts >= $1 GROUP BY d.k ORDER BY d.k"),
                    compiler, context, runtime);

            // Single-group rounded FP sum/avg: 1T collapses to a single-box single-phase HashGroupBy (no Partial/Gather)
            // while remaining bit-identical IEEE-754 across 1, 2, and 4 drivers!
            final String roundedTemplate = "SELECT /*+ parallel(%d) */ sum(v / 7.0) s, avg(v / 7.0) a FROM t";
            final String fp1Plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + roundedTemplate.formatted(1));
            Assert.assertFalse("unexpected Partial op in 1T rounded FP plan:\n" + fp1Plan, fp1Plan.contains("Partial "));
            Assert.assertFalse("unexpected Gather in 1T rounded FP plan:\n" + fp1Plan, fp1Plan.contains("Gather"));
            Assert.assertEquals("expected single execution box for 1T rounded FP plan:\n" + fp1Plan, 3, countSeparatorLines(fp1Plan));
            final String fp1 = rows(compiler, context, QueryEngine.BATCH, roundedTemplate.formatted(1));
            final String fp2 = rows(compiler, context, QueryEngine.BATCH, roundedTemplate.formatted(2));
            final String fp4 = rows(compiler, context, QueryEngine.BATCH, roundedTemplate.formatted(4));
            TestUtils.assertEquals("rounded FP mismatch 1 vs 2 drivers", fp1, fp2);
            TestUtils.assertEquals("rounded FP mismatch 1 vs 4 drivers", fp1, fp4);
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
                    final String plan = rows(QueryEngine.BATCH, "EXPLAIN " + sql);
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
                for (String sql : new String[]{
                        "SELECT count(), sum(v) FROM t WHERE v > 0",
                        "SELECT k, sum(v) FROM t GROUP BY k ORDER BY k",
                }) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final String expected;
                    try (RecordCursorFactory leg = select(sql); RecordCursor c = leg.getCursor(sqlExecutionContext)) {
                        final StringSink sink = new StringSink();
                        CursorPrinter.println(c, leg.getMetadata(), sink);
                        expected = sink.toString();
                    }
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        final StringSink actual = new StringSink();
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            evidence = metrics.metrics();
                        }
                        TestUtils.assertEquals(sql, expected, actual);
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
            final String expected = rows(compiler, context, QueryEngine.LEGACY, "SELECT k, v FROM f ORDER BY ts DESC, k");
            assertZeroLaunches(sql, expected, compiler, context, runtime);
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
            final String expectedPq = rows(compiler, context, QueryEngine.LEGACY, pqCountSql.replace("/*+ parallel(1) */ ", ""));
            final String expectedWide = rows(compiler, context, QueryEngine.LEGACY, wideAggSql.replace("/*+ parallel(1) */ ", ""));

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
                final String expectedSelect = rows(compiler, context, QueryEngine.LEGACY, analyzeSql.replace("/*+ parallel(1) */ ", ""));
                context.setQueryEngine(QueryEngine.BATCH);
                rows(compiler, context, QueryEngine.BATCH, "EXPLAIN ANALYZE " + analyzeSql);
                try (RecordCursorFactory factory = compiler.compile(analyzeSql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(expectedSelect, rows(factory, context));
                    TestUtils.assertEquals(expectedSelect, rows(factory, context));
                }

                // 3) Same compiled multi-driver factory transitioning from 4 drivers -> 1 driver (sharedQueryWorkerCount == 0)
                final String dynSql = "SELECT k, sum(length(wide)) FROM pq GROUP BY k ORDER BY k";
                final String expectedDyn = rows(compiler, context, QueryEngine.LEGACY, dynSql);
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
            for (String sql : queries) {
                createRows(engine, context, 100);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        assertBuiltDrivers(sql, false, factory, compiler, context);
                    }
                    engine.execute("INSERT INTO t SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(100_000)", context);
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        for (int i = 0; i < 2; i++) {
                            assertBuiltDrivers(sql, true, factory, compiler, context);
                        }
                    } finally {
                        engine.getBatchTestHooks().setSmallDataShared(false);
                    }
                }
            }
        });
    }

    /**
     * What the compile, the run and the close of a query over a few rows allocate in Java stays near to what legacy takes,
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
        final long[] legacyBytes = new long[queries.length];
        for (int i = 0; i < workers.length; i++) {
            final long[] batchBytes = bytes[i];
            assertOnWorkers(workers[i], (engine, compiler, context, runtime) -> {
                createRows(engine, context, 10);
                for (int k = 0; k < queries.length; k++) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    legacyBytes[k] = allocatedBytes(queries[k], compiler, context);
                    context.setQueryEngine(QueryEngine.BATCH);
                    batchBytes[k] = allocatedBytes(queries[k], compiler, context);
                }
            });
        }
        for (int k = 0; k < queries.length; k++) {
            final long most = bytes[1][k];
            final long perWorker = (most - bytes[0][k]) / (workers[1] - workers[0]);
            Assert.assertTrue(queries[k] + ": " + perWorker + " bytes for each worker", perWorker <= MAX_WORKER_BYTES);
            Assert.assertTrue(queries[k] + ": " + most + " bytes, legacy " + legacyBytes[k], most - legacyBytes[k] <= MAX_BYTES_OVER_LEGACY);
        }
    }

    /**
     * The first driver of a parallel plan reads an input of few rows by itself, and the others neither open nor get a task,
     * as long as the rest of the rows takes it less time than they need to start.
     */
    @Test(timeout = 60_000)
    public void testTheFirstDriverReadsFewRowsAlone() throws Exception {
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
        // no time passes, so the first driver is never too slow
        setCurrentMicros(0);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            createRows(engine, context, 100_000);
            for (String sql : queries) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql, expected, rowsWithEvidence(factory, context, evidence));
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
            for (String sql : new String[]{queries[0], queries[4], queries[5], queries[7]}) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals(sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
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
            final BindVariableService binds = sqlExecutionContext.getBindVariableService();
            final String[] expected = new String[bindValues.length];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            for (int i = 0; i < bindValues.length; i++) {
                binds.clear();
                binds.setStr(0, bindValues[i]);
                expected[i] = rows(QueryEngine.LEGACY, sql);
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
            for (String sql : queries) {
                final String expected = rows(QueryEngine.LEGACY, sql);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int run = 0; run < 2; run++) {
                        final String actual = rows(factory, sqlExecutionContext);
                        if (sql.contains("LIMIT")) {
                            Assert.assertEquals(sql + " line count", expected.lines().count(), actual.lines().count());
                        } else {
                            TestUtils.assertEquals(sql + " run=" + run, expected, actual);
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
            for (String sql : queries) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql.replace("/*+ parallel(1) */ ", ""));
                final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                TestUtils.assertContains("expected BuildSide.SMALLER note:\n" + plan, plan, "builds the input that reports fewer rows");
                Assert.assertFalse("unexpected Gather in 1T BuildSide.SMALLER plan:\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box in 1T BuildSide.SMALLER plan:\n" + plan, 3, countSeparatorLines(plan));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    BatchWhiteBoxVerifiers.assertSerialJoinSidesWithoutFanOut(factory);
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql, expected, rows(factory, context));
                    Assert.assertEquals("expected 0 launches for " + sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // Flip which side is smaller between Execution 1 and Execution 2 on the same compiled factory
            engine.execute("CREATE TABLE flip_a AS (SELECT (x % 15)::INT k, x * 10 v FROM long_sequence(15))", context);
            engine.execute("CREATE TABLE flip_b AS (SELECT (x % 15)::INT k, x * 2 w FROM long_sequence(80))", context);
            final String flipSql = "SELECT /*+ parallel(1) */ count(), sum(a.v), sum(b.w) FROM flip_a a FULL JOIN flip_b b ON a.v > b.w";
            final String exp1 = rows(compiler, context, QueryEngine.LEGACY, flipSql.replace("/*+ parallel(1) */ ", ""));
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(flipSql, context).getRecordCursorFactory()) {
                BatchWhiteBoxVerifiers.assertSerialJoinSidesWithoutFanOut(factory);
                TestUtils.assertEquals("flip run 1 (a smaller)", exp1, rows(factory, context));
                engine.execute("INSERT INTO flip_a SELECT (x % 15)::INT, x * 10 FROM long_sequence(150)", context);
                final String exp2 = rows(compiler, context, QueryEngine.LEGACY, flipSql.replace("/*+ parallel(1) */ ", ""));
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("flip run 2 (b smaller)", exp2, rows(factory, context));
            }
        });

        // Also verify under sharedQueryWorkerCount == 0 (without parallel(1) hint)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s0 AS (SELECT (x % 15)::INT k, x * 10 v FROM long_sequence(20))");
            execute("CREATE TABLE b0 AS (SELECT (x % 15)::INT k, x * 2 w FROM long_sequence(120))");
            final String sql = "SELECT count(), sum(s0.v), sum(b0.w) FROM s0 FULL JOIN b0 ON s0.v > b0.w";
            final String expected = rows(QueryEngine.LEGACY, sql);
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
     * Runs {@code factory}, whose rows are those of legacy, and asserts that all drivers of a segment exist, or that no segment
     * has another driver than the first.
     */
    private static void assertBuiltDrivers(String sql, boolean isParallel, RecordCursorFactory factory, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String expected = sortedRows(rows(compiler, context, QueryEngine.LEGACY, sql));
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
        TestUtils.assertEquals(sql, expected, sortedRows(sink.toString()));
        Assert.assertEquals(sql, isParallel ? 5 : 1, most);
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

    private static void assertZeroLaunches(String sql, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws SqlException {
        final String expected = rows(compiler, context, QueryEngine.LEGACY, sql.replace("/*+ parallel(1) */ ", ""));
        assertZeroLaunches(sql, expected, compiler, context, runtime);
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

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) throws SqlException {
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private String rows(QueryEngine queryEngine, String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return rows(compiler, sqlExecutionContext, queryEngine, sql);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
