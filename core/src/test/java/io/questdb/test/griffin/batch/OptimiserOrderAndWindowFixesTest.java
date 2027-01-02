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
import io.questdb.ParanoiaState;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Dual-engine (BATCH and LEGACY) regression tests for order-proof correctness fixes (FP-1..FP-4),
 * WindowTopN explicit NULLS FIRST/LAST native Top-K support, SubplanSharing/ColumnPruning safety fixes,
 * and spurious-Sort eliminations (FN-1b, FN-3..FN-8).
 */
public class OptimiserOrderAndWindowFixesTest extends AbstractCairoTest {
    private static final Pattern SORT_OP = Pattern.compile("(?i)\\b(sort|top k)\\b");

    @After
    public void resetOverrides() {
        engine.setStorageOrderOverride(null);
    }

    @Test
    public void testBackwardScanPushdownThroughDistinctAndAggregate() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX, x INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:05:00.000000Z', 'A', 1, 10),
                        ('2024-01-01T00:15:00.000000Z', 'A', 2, 20),
                        ('2024-01-01T00:25:00.000000Z', 'B', 3, 30),
                        ('2024-01-01T01:05:00.000000Z', 'A', 4, 40),
                        ('2024-01-01T01:05:00.000000Z', 'A', 4, 45),
                        ('2024-01-01T01:35:00.000000Z', 'A', 5, 50),
                        ('2024-01-01T02:10:00.000000Z', 'A', 6, 60),
                        ('2024-01-01T02:10:00.000000Z', 'A', 6, 65),
                        ('2024-01-01T02:40:00.000000Z', 'B', 7, 70),
                        ('2024-01-01T03:00:00.000000Z', 'A', 8, 80)
                    """);

            // FN-4a: TIME_SERIES DISTINCT pushes backward scan -> zero Sort and zero Top K.
            final String qDistinctLimit = "SELECT DISTINCT ts, x FROM t ORDER BY ts DESC LIMIT 5";
            final String expectedDistinctLimit = """
                    ts\tx
                    2024-01-01T03:00:00.000000Z\t8
                    2024-01-01T02:40:00.000000Z\t7
                    2024-01-01T02:10:00.000000Z\t6
                    2024-01-01T01:35:00.000000Z\t5
                    2024-01-01T01:05:00.000000Z\t4
                    """;
            assertBothEngines(qDistinctLimit, expectedDistinctLimit);
            final String distinctPlan = explain(QueryEngine.BATCH, qDistinctLimit);
            Assert.assertFalse("expected no Sort/Top K in:\n" + distinctPlan, SORT_OP.matcher(distinctPlan).find());

            // FN-4b: Indexed GROUP BY timestamp_floor('1h', ts) ORDER BY b DESC scans backward with Stream Group By and zero Sort.
            final String qIndexedAgg = "SELECT timestamp_floor('1h', ts) AS b, count() AS c FROM t WHERE sym = 'A' GROUP BY b ORDER BY b DESC";
            final String expectedIndexedAgg = """
                    b\tc
                    2024-01-01T03:00:00.000000Z\t1
                    2024-01-01T02:00:00.000000Z\t2
                    2024-01-01T01:00:00.000000Z\t3
                    2024-01-01T00:00:00.000000Z\t2
                    """;
            assertBothEngines(qIndexedAgg, expectedIndexedAgg);
            final String indexedAggPlan = explain(QueryEngine.BATCH, qIndexedAgg);
            TestUtils.assertContains(indexedAggPlan, "Stream Group By");
            Assert.assertFalse("expected no Sort in:\n" + indexedAggPlan, SORT_OP.matcher(indexedAggPlan).find());

            // FN-4c: SELECT DISTINCT timestamp_floor('1h', ts) AS b ORDER BY b DESC -> Stream Group By, zero Sort.
            final String qDistinctBucket = "SELECT DISTINCT timestamp_floor('1h', ts) AS b FROM t ORDER BY b DESC";
            final String expectedDistinctBucket = """
                    b
                    2024-01-01T03:00:00.000000Z
                    2024-01-01T02:00:00.000000Z
                    2024-01-01T01:00:00.000000Z
                    2024-01-01T00:00:00.000000Z
                    """;
            assertBothEngines(qDistinctBucket, expectedDistinctBucket);
            final String distinctBucketPlan = explain(QueryEngine.BATCH, qDistinctBucket);
            TestUtils.assertContains(distinctBucketPlan, "Stream Group By");
            Assert.assertFalse("expected no Sort in:\n" + distinctBucketPlan, SORT_OP.matcher(distinctBucketPlan).find());

            // Order-dependent aggregates (first/last) must NOT swap intra-group order on backward pushdown!
            final String qFirstLast = "SELECT timestamp_floor('1h', ts) AS b, first(v) AS f, last(v) AS l FROM t WHERE sym = 'A' GROUP BY b ORDER BY b DESC";
            final String expectedFirstLast = """
                    b\tf\tl
                    2024-01-01T03:00:00.000000Z\t80\t80
                    2024-01-01T02:00:00.000000Z\t60\t65
                    2024-01-01T01:00:00.000000Z\t40\t50
                    2024-01-01T00:00:00.000000Z\t10\t20
                    """;
            assertBothEngines(qFirstLast, expectedFirstLast);

            // Order-dependent aggregates (first/last/string_agg) over an explicitly descending subquery MUST NOT
            // mark the input as planner-reversed and invert first() into last()!
            execute("CREATE TABLE w_desc (ts TIMESTAMP, a INT, v INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w_desc VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 10, 'v10'),
                        ('2024-01-01T00:00:02.000000Z', 1, 20, 'v20'),
                        ('2024-01-01T01:00:01.000000Z', 1, 30, 'v30'),
                        ('2024-01-01T01:00:02.000000Z', 1, 40, 'v40'),
                        ('2024-01-01T01:00:03.000000Z', 2, 50, 'v50'),
                        ('2024-01-01T01:00:04.000000Z', 2, 60, 'v60')
                    """);
            assertBothEngines(
                    "SELECT timestamp_floor('1h', ts) AS b, a, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc ORDER BY ts DESC) WHERE v > 0 GROUP BY b, a ORDER BY b DESC, a",
                    """
                            b\ta\tf\tl
                            2024-01-01T01:00:00.000000Z\t1\t40\t30
                            2024-01-01T01:00:00.000000Z\t2\t60\t50
                            2024-01-01T00:00:00.000000Z\t1\t20\t10
                            """
            );
            assertBothEngines(
                    "SELECT timestamp_floor('1h', ts) AS b, a, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc ORDER BY ts DESC) WHERE a = 1 GROUP BY b, a ORDER BY b DESC",
                    """
                            b\ta\tf\tl
                            2024-01-01T01:00:00.000000Z\t1\t40\t30
                            2024-01-01T00:00:00.000000Z\t1\t20\t10
                            """
            );
            assertBatch(
                    "SELECT timestamp_floor('1h', ts) AS b, a, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc ORDER BY ts DESC) GROUP BY b, a ORDER BY b DESC, a",
                    """
                            b\ta\tf\tl
                            2024-01-01T01:00:00.000000Z\t1\t40\t30
                            2024-01-01T01:00:00.000000Z\t2\t60\t50
                            2024-01-01T00:00:00.000000Z\t1\t20\t10
                            """
            );
            assertBatch(
                    "SELECT timestamp_floor('1h', ts) AS b, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc ORDER BY ts DESC) GROUP BY b ORDER BY b DESC",
                    """
                            b\tf\tl
                            2024-01-01T01:00:00.000000Z\t60\t30
                            2024-01-01T00:00:00.000000Z\t20\t10
                            """
            );
            assertBothEngines(
                    "SELECT timestamp_floor('1h', ts) AS b, string_agg(s, ',') AS agg FROM (SELECT ts, s FROM w_desc ORDER BY ts DESC) GROUP BY b ORDER BY b DESC",
                    """
                            b\tagg
                            2024-01-01T01:00:00.000000Z\tv60,v50,v40,v30
                            2024-01-01T00:00:00.000000Z\tv20,v10
                            """
            );
            // Same shape grouping directly by designated timestamp ts with tied timestamps.
            execute("CREATE TABLE w_desc_ties (ts TIMESTAMP, a INT, v INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w_desc_ties VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 10, 'v10'),
                        ('2024-01-01T00:00:01.000000Z', 1, 20, 'v20'),
                        ('2024-01-01T00:00:02.000000Z', 1, 30, 'v30'),
                        ('2024-01-01T00:00:02.000000Z', 1, 40, 'v40')
                    """);
            assertBothEngines(
                    "SELECT ts, a, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc_ties ORDER BY ts DESC) WHERE a = 1 GROUP BY ts, a ORDER BY ts DESC",
                    """
                            ts\ta\tf\tl
                            2024-01-01T00:00:02.000000Z\t1\t40\t30
                            2024-01-01T00:00:01.000000Z\t1\t20\t10
                            """
            );
            assertBatch(
                    "SELECT ts, a, first(v) AS f, last(v) AS l FROM (SELECT ts, a, v FROM w_desc_ties ORDER BY ts DESC) GROUP BY ts, a ORDER BY ts DESC",
                    """
                            ts\ta\tf\tl
                            2024-01-01T00:00:02.000000Z\t1\t40\t30
                            2024-01-01T00:00:01.000000Z\t1\t20\t10
                            """
            );
            assertBothEngines(
                    "SELECT ts, a, string_agg(s, ',') AS agg FROM (SELECT ts, a, s FROM w_desc_ties ORDER BY ts DESC) GROUP BY ts, a ORDER BY ts DESC",
                    """
                            ts\ta\tagg
                            2024-01-01T00:00:02.000000Z\t1\tv40,v30
                            2024-01-01T00:00:01.000000Z\t1\tv20,v10
                            """
            );

            // LIMIT above DISTINCT must NOT push DESC past LIMIT into DistinctPlan:
            // first 5 distinct (ts, x) rows in ascending ts order are x=1..5, then reversed to 5..1.
            final String qDistinctInnerLimit = "SELECT ts, x FROM (SELECT DISTINCT ts, x FROM t LIMIT 5) ORDER BY ts DESC";
            assertBothEngines(qDistinctInnerLimit, """
                    ts\tx
                    2024-01-01T01:35:00.000000Z\t5
                    2024-01-01T01:05:00.000000Z\t4
                    2024-01-01T00:25:00.000000Z\t3
                    2024-01-01T00:15:00.000000Z\t2
                    2024-01-01T00:05:00.000000Z\t1
                    """);
        }));
    }

    @Test
    public void testColumnPruningUnionAllBranchWithTimestampDeclaration() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE u1 (ts TIMESTAMP, x INT)");
            execute("CREATE TABLE u2 (ts TIMESTAMP, x INT)");
            execute("INSERT INTO u1 VALUES ('2024-01-01T00:00:00.000000Z', 10), ('2024-01-01T00:00:02.000000Z', 30)");
            execute("INSERT INTO u2 VALUES ('2024-01-01T00:00:01.000000Z', 20), ('2024-01-01T00:00:03.000000Z', 40)");

            // Audit B #5: pruning ts above a UNION ALL whose branches are ProjectPlans with TIMESTAMP(ts)
            // must not leave hasTimestampDeclaration() == true with timestampIndex == -1.
            final String sql = """
                    SELECT x FROM (
                        (SELECT x, ts FROM u1) TIMESTAMP(ts)
                        UNION ALL
                        (SELECT x, ts FROM u2) TIMESTAMP(ts)
                    )
                    ORDER BY x
                    """;
            assertBothEngines(sql, """
                    x
                    10
                    20
                    30
                    40
                    """);
        }));
    }

    @Test
    public void testDistinctTimeSeriesOverBackwardInput() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:10.000000Z', 1),
                        ('2024-01-01T00:00:10.000000Z', 1),
                        ('2024-01-01T00:00:20.000000Z', 5),
                        ('2024-01-01T00:00:20.000000Z', 5),
                        ('2024-01-01T00:00:30.000000Z', 9),
                        ('2024-01-01T00:00:30.000000Z', 9)
                    """);

            // FP-4: TIME_SERIES DistinctPlan over BACKWARD input must keep DESC order and accurate streaming metadata.
            final String sql = "SELECT DISTINCT ts, x FROM (SELECT ts, x FROM t ORDER BY ts DESC LIMIT 4) ORDER BY ts DESC";
            final String expected = """
                    ts\tx
                    2024-01-01T00:00:30.000000Z\t9
                    2024-01-01T00:00:20.000000Z\t5
                    """;
            assertBothEngines(sql, expected);
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            TestUtils.assertContains(batchPlan, "Stream Group By");
            Assert.assertFalse("expected no Sort in:\n" + batchPlan, SORT_OP.matcher(batchPlan).find());
        }));
    }

    @Test
    public void testMarkoutJoinOrderedDeliveryBothSides() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("markout-fp1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try {
                execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("""
                        INSERT INTO trades
                        SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 36_000_000L),
                               ('s' || ((x - 1) % 5))::SYMBOL,
                               (x - 1)::INT
                        FROM long_sequence(400)
                        """);
                execute("CREATE TABLE offsets (off LONG, label INT, active BOOLEAN)");
                execute("INSERT INTO offsets VALUES (0L, 10, true), (0L, 20, true), (10_000_000L, 30, true)");
                execute("INSERT INTO offsets SELECT (x * 1_000_000L), (x + 100)::INT, false FROM long_sequence(2_000)");
                execute("CREATE TABLE big_table (sym SYMBOL, y INT)");
                execute("INSERT INTO big_table SELECT ('s' || ((x - 1) % 5))::SYMBOL, ((x - 1) % 11)::INT FROM long_sequence(10_000)");

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    // FP-1A: markout_horizon subquery as master of INNER JOIN big_table (forces BuildSide.MASTER -> HASH_BUILD UNORDERED
                    // on outer join; DeliveryPlanning must still send ORDERED delivery to markout master and slave!).
                    final String q1aHinted = """
                            SELECT m.hts, m.sym, m.x, b.y
                            FROM (
                                SELECT /*+ markout_horizon(t o) */ (t.ts + o.off)::TIMESTAMP AS hts, t.sym, t.x
                                FROM trades t
                                CROSS JOIN (SELECT (x - 1) * 10_000_000L AS off FROM long_sequence(2)) o
                                ORDER BY hts
                            ) m
                            INNER JOIN big_table b ON m.sym = b.sym
                            ORDER BY m.hts, m.x, b.y
                            LIMIT 40
                            """;
                    final String q1aRef = q1aHinted.replace("markout_horizon(t o)", "no_hint");
                    final String expected1a = runSql(ctx, QueryEngine.LEGACY, q1aRef);
                    TestUtils.assertEquals("FP-1A LEGACY", expected1a, runSql(ctx, QueryEngine.LEGACY, q1aHinted));
                    TestUtils.assertEquals("FP-1A BATCH", expected1a, runSql(ctx, QueryEngine.BATCH, q1aHinted));
                    TestUtils.assertContains(explain(ctx, QueryEngine.BATCH, q1aHinted), "Markout Horizon Join");

                    // FP-1B: markout_horizon with parallel filtered/sorted offset table with duplicate offsets & tie-breaking payload.
                    final String q1bHinted = """
                            SELECT /*+ markout_horizon(t o) */ (t.ts + o.off)::TIMESTAMP AS hts, t.x, o.off, o.label
                            FROM trades t
                            CROSS JOIN (SELECT off, label FROM offsets WHERE active ORDER BY off, label) o
                            ORDER BY hts
                            """;
                    final StringSink expected1b = new StringSink();
                    expected1b.put("hts\tx\toff\tlabel\n");
                    // Independent exact computation: ts_i = 2024-01-01 + i*36s, offsets are (0,10), (0,20), (10s,30);
                    // since 36s > 10s, each trade's 3 markout rows never interleave with the next trade.
                    final long baseUs = 1704067200000000L; // 2024-01-01T00:00:00.000000Z
                    for (int i = 0; i < 400; i++) {
                        final long ts = baseUs + i * 36_000_000L;
                        appendTimestampLine(expected1b, ts, i, 0L, 10);
                        appendTimestampLine(expected1b, ts, i, 0L, 20);
                        appendTimestampLine(expected1b, ts + 10_000_000L, i, 10_000_000L, 30);
                    }
                    TestUtils.assertEquals("FP-1B LEGACY", expected1b.toString(), runSql(ctx, QueryEngine.LEGACY, q1bHinted));
                    TestUtils.assertEquals("FP-1B BATCH", expected1b.toString(), runSql(ctx, QueryEngine.BATCH, q1bHinted));
                    // FP-1C: markout_horizon feeding an outer GROUP BY with order-sensitive first/last(hts)
                    // over filtered/sorted/projected offsets verifies ordered delivery across 4 workers.
                    final String q1cHinted = """
                            SELECT sym, first(hts) AS fts, last(hts) AS lts, sum(x) AS sx
                            FROM (
                                SELECT /*+ markout_horizon(t o) */ (t.ts + o.off)::TIMESTAMP AS hts, t.sym, t.x
                                FROM trades t
                                CROSS JOIN (SELECT off FROM offsets WHERE active ORDER BY off, label) o
                                ORDER BY hts
                            )
                            GROUP BY sym
                            ORDER BY sym
                            """;
                    final String q1cRef = q1cHinted.replace("markout_horizon(t o)", "no_hint");
                    final String expected1c = runSql(ctx, QueryEngine.LEGACY, q1cRef);
                    TestUtils.assertEquals("FP-1C LEGACY", expected1c, runSql(ctx, QueryEngine.LEGACY, q1cHinted));
                    TestUtils.assertEquals("FP-1C BATCH", expected1c, runSql(ctx, QueryEngine.BATCH, q1cHinted));
                    TestUtils.assertContains(explain(ctx, QueryEngine.BATCH, q1cHinted), "Markout Horizon Join");
                }
            } finally {
                pool.halt();
            }
        }));
    }

    @Test
    public void testMergeUnionAllOverMonotonicTimestampFloor() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                        ('2024-01-01T00:10:00.000000Z', 1),
                        ('2024-01-01T02:20:00.000000Z', 3),
                        ('2024-01-01T04:30:00.000000Z', 5)
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                        ('2024-01-01T01:15:00.000000Z', 2),
                        ('2024-01-01T03:25:00.000000Z', 4),
                        ('2024-01-01T05:35:00.000000Z', 6)
                    """);

            // FN-8: UNION ALL over monotonic timestamp_floor('1h', ts) merges without a full Sort on BOTH ASC and DESC!
            final String qAsc = """
                    SELECT * FROM (
                        SELECT timestamp_floor('1h', ts) AS b, x FROM t1
                        UNION ALL
                        SELECT timestamp_floor('1h', ts) AS b, x FROM t2
                    ) ORDER BY b
                    """;
            final String expectedAsc = """
                    b\tx
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T01:00:00.000000Z\t2
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T03:00:00.000000Z\t4
                    2024-01-01T04:00:00.000000Z\t5
                    2024-01-01T05:00:00.000000Z\t6
                    """;
            assertBothEngines(qAsc, expectedAsc);
            final String batchAscPlan = explain(QueryEngine.BATCH, qAsc);
            final String legacyAscPlan = explain(QueryEngine.LEGACY, qAsc);
            TestUtils.assertContains(batchAscPlan, "Merge Union All");
            Assert.assertFalse("expected no Sort in BATCH:\n" + batchAscPlan, SORT_OP.matcher(batchAscPlan).find());
            TestUtils.assertContains(legacyAscPlan, "Merge");
            Assert.assertFalse("expected no Sort in LEGACY:\n" + legacyAscPlan, SORT_OP.matcher(legacyAscPlan).find());

            final String qDesc = """
                    SELECT * FROM (
                        SELECT timestamp_floor('1h', ts) AS b, x FROM t1
                        UNION ALL
                        SELECT timestamp_floor('1h', ts) AS b, x FROM t2
                    ) ORDER BY b DESC
                    """;
            final String expectedDesc = """
                    b\tx
                    2024-01-01T05:00:00.000000Z\t6
                    2024-01-01T04:00:00.000000Z\t5
                    2024-01-01T03:00:00.000000Z\t4
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T01:00:00.000000Z\t2
                    2024-01-01T00:00:00.000000Z\t1
                    """;
            assertBothEngines(qDesc, expectedDesc);
            final String batchDescPlan = explain(QueryEngine.BATCH, qDesc);
            final String legacyDescPlan = explain(QueryEngine.LEGACY, qDesc);
            TestUtils.assertContains(batchDescPlan, "Merge Union All");
            Assert.assertFalse("expected no Sort in BATCH:\n" + batchDescPlan, SORT_OP.matcher(batchDescPlan).find());
            TestUtils.assertContains(legacyDescPlan, "Merge");
            Assert.assertFalse("expected no Sort in LEGACY:\n" + legacyDescPlan, SORT_OP.matcher(legacyDescPlan).find());
        }));
    }

    @Test
    public void testPresortedTopKNonTimestampLongKeyAndIntSafety() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            // FN-5a: long_sequence(100_000) has 8-byte LONG ordered key x -> presorted Top-K early termination!
            final String qLong = "SELECT x, x % 7 AS y FROM long_sequence(100_000) ORDER BY x ASC, y ASC LIMIT 10";
            final String expectedLong = """
                    x\ty
                    1\t1
                    2\t2
                    3\t3
                    4\t4
                    5\t5
                    6\t6
                    7\t0
                    8\t1
                    9\t2
                    10\t3
                    """;
            assertBothEngines(qLong, expectedLong);
            final PlanAnalysis metrics = PlanAnalysis.forMetrics();
            TestUtils.assertEquals(expectedLong, runSql(sqlExecutionContext, QueryEngine.BATCH, qLong, metrics));
            Assert.assertTrue(
                    "expected EARLY_STOPPED_SORTS > 0 for presorted 8-byte LONG Top-K",
                    metrics.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS) > 0
            );

            // FN-5b: 4-byte INT first key MUST NOT set FLAG_IS_PRESORTED because key 0 and key 1 share lane(0) in Rust!
            execute("CREATE TABLE ti (ts TIMESTAMP, k INT, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ti VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 50),
                        ('2024-01-01T00:00:00.000000Z', 1, 10),
                        ('2024-01-01T00:00:00.000000Z', 1, 90),
                        ('2024-01-01T00:00:00.000000Z', 1, 5),
                        ('2024-01-01T00:00:00.000000Z', 2, 1),
                        ('2024-01-01T00:00:00.000000Z', 2, 100)
                    """);
            engine.setStorageOrderOverride((token, table, order) -> {
                if ("ti".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("k"), false);
                    order.setGlobal(true);
                }
            });
            try {
                final String qInt = "SELECT k, y FROM ti WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY k ASC, y ASC LIMIT 3";
                assertBothEngines(qInt, """
                        k\ty
                        1\t5
                        1\t10
                        1\t50
                        """);
            } finally {
                engine.setStorageOrderOverride(null);
            }

            // FN-5c: 8-byte LONG DESC with LONG_NULL values (QuestDB DESC places NULL last).
            execute("CREATE TABLE tl (ts TIMESTAMP, k LONG, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tl VALUES
                        ('2024-01-01T00:00:00.000000Z', 30L, 50),
                        ('2024-01-01T00:00:00.000000Z', 30L, 10),
                        ('2024-01-01T00:00:00.000000Z', 20L, 5),
                        ('2024-01-01T00:00:00.000000Z', 10L, 1),
                        ('2024-01-01T00:00:00.000000Z', NULL, 20),
                        ('2024-01-01T00:00:00.000000Z', NULL, 2)
                    """);
            // FN-5d: 8-byte DATE key qualifies for FLAG_IS_PRESORTED early stop.
            execute("CREATE TABLE td (ts TIMESTAMP, d DATE, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO td
                    SELECT '2024-01-01T00:00:00.000000Z'::TIMESTAMP,
                           dateadd('d', (x - 1)::INT, '2024-01-01'::DATE),
                           ((x * 3) % 11)::INT
                    FROM long_sequence(20_000)
                    """);
            // FN-5e: DOUBLE key (even 8-byte) MUST NOT set FLAG_IS_PRESORTED because of NaN/-0.0 semantics.
            execute("CREATE TABLE tf (ts TIMESTAMP, d DOUBLE, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tf VALUES
                        ('2024-01-01T00:00:00.000000Z', NULL, 90),
                        ('2024-01-01T00:00:00.000000Z', NULL, 10),
                        ('2024-01-01T00:00:00.000000Z', -0.0, 5),
                        ('2024-01-01T00:00:00.000000Z', 0.0, 50),
                        ('2024-01-01T00:00:00.000000Z', 1.0, 20)
                    """);
            execute("""
                    INSERT INTO tf
                    SELECT '2024-01-01T00:00:00.000000Z'::TIMESTAMP,
                           (x + 1)::DOUBLE,
                           (x % 7)::INT
                    FROM long_sequence(20_000)
                    """);
            engine.setStorageOrderOverride((token, table, order) -> {
                if ("tl".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("k"), true); // k DESC
                    order.setGlobal(true);
                } else if ("td".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("d"), false); // DATE ASC
                    order.setGlobal(true);
                } else if ("tf".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("d"), false); // DOUBLE ASC
                    order.setGlobal(true);
                }
            });
            try {
                final String qLongDescTop3 = "SELECT k, y FROM tl WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY k DESC, y ASC LIMIT 3";
                assertBothEngines(qLongDescTop3, """
                        k\ty
                        30\t10
                        30\t50
                        20\t5
                        """);
                final String qLongDescNull = "SELECT k, y FROM tl WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY k DESC, y ASC LIMIT 5";
                assertBothEngines(qLongDescNull, """
                        k\ty
                        30\t10
                        30\t50
                        20\t5
                        10\t1
                        null\t2
                        """);

                final String qDate = "SELECT d, y FROM td WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY d ASC, y ASC LIMIT 3";
                final String expectedDate = """
                        d\ty
                        2024-01-01T00:00:00.000Z\t3
                        2024-01-02T00:00:00.000Z\t6
                        2024-01-03T00:00:00.000Z\t9
                        """;
                assertBothEngines(qDate, expectedDate);
                final PlanAnalysis dateMetrics = PlanAnalysis.forMetrics();
                TestUtils.assertEquals(expectedDate, runSql(sqlExecutionContext, QueryEngine.BATCH, qDate, dateMetrics));
                Assert.assertTrue(
                        "expected EARLY_STOPPED_SORTS > 0 for presorted 8-byte DATE Top-K",
                        dateMetrics.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS) > 0
                );

                final String qDouble = "SELECT d, y FROM tf WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY d ASC, y ASC LIMIT 4";
                final String expectedDouble = """
                        d\ty
                        null\t10
                        null\t90
                        -0.0\t5
                        0.0\t50
                        """;
                assertBothEngines(qDouble, expectedDouble);
                final PlanAnalysis doubleMetrics = PlanAnalysis.forMetrics();
                TestUtils.assertEquals(expectedDouble, runSql(sqlExecutionContext, QueryEngine.BATCH, qDouble, doubleMetrics));
                Assert.assertEquals(
                        "DOUBLE key must not enable FLAG_IS_PRESORTED early stop",
                        0L,
                        doubleMetrics.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS)
                );
            } finally {
                engine.setStorageOrderOverride(null);
            }
        }));
    }

    @Test
    public void testReorderedSortNotDroppedOverDeclaredOrDescendingInput() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES ('2024-01-01T00:00:10.000000Z', 1), ('2024-01-01T00:00:30.000000Z', 3)");
            execute("CREATE TABLE t2 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t2 VALUES ('2024-01-01T00:00:00.000000Z', 10), ('2024-01-01T00:00:20.000000Z', 20)");
            execute("CREATE TABLE t_no_ts (ts TIMESTAMP, v INT)");
            execute("""
                    INSERT INTO t_no_ts VALUES
                        ('2024-01-01T00:00:30.000000Z', 3),
                        ('2024-01-01T00:00:00.000000Z', 10),
                        ('2024-01-01T00:00:20.000000Z', 20),
                        ('2024-01-01T00:00:10.000000Z', 1)
                    """);
            execute("CREATE TABLE t_desc (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_desc VALUES
                        ('2024-01-01T00:00:00.000000Z', 100),
                        ('2024-01-01T00:00:10.000000Z', 1),
                        ('2024-01-01T00:00:20.000000Z', 20),
                        ('2024-01-01T00:00:30.000000Z', 3),
                        ('2024-01-01T00:00:40.000000Z', 40)
                    """);

            final String expectedMarkoutInterleaved = """
                    hts\tv\toff
                    2024-01-01T00:00:00.000000Z\t10\t0
                    2024-01-01T00:00:05.000000Z\t10\t5000000
                    2024-01-01T00:00:10.000000Z\t1\t0
                    2024-01-01T00:00:15.000000Z\t1\t5000000
                    2024-01-01T00:00:20.000000Z\t20\t0
                    2024-01-01T00:00:25.000000Z\t20\t5000000
                    2024-01-01T00:00:30.000000Z\t3\t0
                    2024-01-01T00:00:35.000000Z\t3\t5000000
                    """;

            // FP-2A (UNION ALL + TIMESTAMP(ts) + ORDER BY ts -> markout_horizon):
            final String q2aUnionSorted = """
                    SELECT /*+ markout_horizon(m o) */ (m.ts + o.off)::TIMESTAMP AS hts, m.v, o.off
                    FROM (
                        SELECT * FROM (SELECT ts, v FROM t1 UNION ALL SELECT ts, v FROM t2) TIMESTAMP(ts)
                        ORDER BY ts
                    ) m
                    CROSS JOIN (SELECT (x - 1) * 5_000_000L AS off FROM long_sequence(2)) o
                    ORDER BY hts
                    """;
            assertBothEngines(q2aUnionSorted, expectedMarkoutInterleaved);

            // FP-2A (UNION ALL + TIMESTAMP(ts) WITHOUT ORDER BY ts -> isMarkoutEligible must reject unordered UNION ALL):
            final String q2aUnionUnsorted = """
                    SELECT /*+ markout_horizon(m o) */ (m.ts + o.off)::TIMESTAMP AS hts, m.v, o.off
                    FROM (
                        SELECT * FROM (SELECT ts, v FROM t1 UNION ALL SELECT ts, v FROM t2) TIMESTAMP(ts)
                    ) m
                    CROSS JOIN (SELECT (x - 1) * 5_000_000L AS off FROM long_sequence(2)) o
                    ORDER BY hts
                    """;
            assertBothEngines(q2aUnionUnsorted, expectedMarkoutInterleaved);
            Assert.assertFalse(explain(QueryEngine.BATCH, q2aUnionUnsorted).contains("Markout Horizon Join"));
            Assert.assertFalse(explain(QueryEngine.LEGACY, q2aUnionUnsorted).contains("Markout"));

            // FP-2A (HashGroupBy + TIMESTAMP(ts) + ORDER BY ts -> markout_horizon, and without ORDER BY ts):
            final String q2aGroupSorted = """
                    SELECT /*+ markout_horizon(m o) */ (m.ts + o.off)::TIMESTAMP AS hts, m.v, o.off
                    FROM (
                        SELECT * FROM (SELECT ts, sum(v)::INT v FROM t_no_ts GROUP BY ts) TIMESTAMP(ts)
                        ORDER BY ts
                    ) m
                    CROSS JOIN (SELECT (x - 1) * 5_000_000L AS off FROM long_sequence(2)) o
                    ORDER BY hts
                    """;
            assertBothEngines(q2aGroupSorted, expectedMarkoutInterleaved);

            final String q2aGroupUnsorted = """
                    SELECT /*+ markout_horizon(m o) */ (m.ts + o.off)::TIMESTAMP AS hts, m.v, o.off
                    FROM (
                        SELECT * FROM (SELECT ts, sum(v)::INT v FROM t_no_ts GROUP BY ts) TIMESTAMP(ts)
                    ) m
                    CROSS JOIN (SELECT (x - 1) * 5_000_000L AS off FROM long_sequence(2)) o
                    ORDER BY hts
                    """;
            assertBothEngines(q2aGroupUnsorted, expectedMarkoutInterleaved);
            Assert.assertFalse(explain(QueryEngine.BATCH, q2aGroupUnsorted).contains("Markout Horizon Join"));
            Assert.assertFalse(explain(QueryEngine.LEGACY, q2aGroupUnsorted).contains("Markout"));

            // FP-2B: UNION ALL + TIMESTAMP(ts) + ORDER BY ts -> RANGE window + outer ORDER BY v (NO hints).
            final String q2b = """
                    SELECT ts, v, sum(v) OVER (ORDER BY ts RANGE BETWEEN 15 SECOND PRECEDING AND CURRENT ROW) AS s
                    FROM (
                        SELECT * FROM (SELECT ts, v FROM t1 UNION ALL SELECT ts, v FROM t2) TIMESTAMP(ts)
                        ORDER BY ts
                    )
                    ORDER BY v
                    """;
            assertBothEngines(q2b, """
                    ts\tv\ts
                    2024-01-01T00:00:10.000000Z\t1\t11.0
                    2024-01-01T00:00:30.000000Z\t3\t23.0
                    2024-01-01T00:00:00.000000Z\t10\t10.0
                    2024-01-01T00:00:20.000000Z\t20\t21.0
                    """);

            // FP-2C (i): (ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC -> RANGE window + outer ORDER BY v.
            final String q2cWindow = """
                    SELECT ts, v, sum(v) OVER (ORDER BY ts RANGE BETWEEN 15 SECOND PRECEDING AND CURRENT ROW) AS s
                    FROM (
                        SELECT ts, v FROM (SELECT ts, v FROM t_desc ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC
                    )
                    ORDER BY v
                    """;
            assertBothEngines(q2cWindow, """
                    ts\tv\ts
                    2024-01-01T00:00:10.000000Z\t1\t1.0
                    2024-01-01T00:00:30.000000Z\t3\t23.0
                    2024-01-01T00:00:20.000000Z\t20\t21.0
                    2024-01-01T00:00:40.000000Z\t40\t43.0
                    """);

            // FP-2C (ii): (ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC -> markout_horizon.
            final String q2cMarkout = """
                    SELECT /*+ markout_horizon(m o) */ (m.ts + o.off)::TIMESTAMP AS hts, m.v, o.off
                    FROM (
                        SELECT ts, v FROM (SELECT ts, v FROM t_desc ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC
                    ) m
                    CROSS JOIN (SELECT (x - 1) * 5_000_000L AS off FROM long_sequence(2)) o
                    ORDER BY hts
                    """;
            assertBothEngines(q2cMarkout, """
                    hts\tv\toff
                    2024-01-01T00:00:10.000000Z\t1\t0
                    2024-01-01T00:00:15.000000Z\t1\t5000000
                    2024-01-01T00:00:20.000000Z\t20\t0
                    2024-01-01T00:00:25.000000Z\t20\t5000000
                    2024-01-01T00:00:30.000000Z\t3\t0
                    2024-01-01T00:00:35.000000Z\t3\t5000000
                    2024-01-01T00:00:40.000000Z\t40\t0
                    2024-01-01T00:00:45.000000Z\t40\t5000000
                    """);

            // FP-2C (iii): (ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC -> SAMPLE BY 20s (AggregateInputOrder).
            final String q2cSampleBy = """
                    SELECT ts, sum(v) AS sv
                    FROM (
                        SELECT ts, v FROM (SELECT ts, v FROM t_desc ORDER BY ts DESC LIMIT 4) ORDER BY ts ASC
                    )
                    SAMPLE BY 20s
                    ORDER BY ts
                    """;
            assertBothEngines(q2cSampleBy, """
                    ts\tsv
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T00:00:20.000000Z\t23
                    2024-01-01T00:00:40.000000Z\t40
                    """);

            // Zero perf regression check: genuinely redundant ORDER BY ts ASC over native ascending table is STILL dropped!
            final String qRedundant = """
                    SELECT ts, v, sum(v) OVER (ORDER BY ts RANGE BETWEEN 15 SECOND PRECEDING AND CURRENT ROW) AS s
                    FROM (SELECT ts, v FROM t_desc ORDER BY ts ASC)
                    ORDER BY v
                    """;
            assertBothEngines(qRedundant, """
                    ts\tv\ts
                    2024-01-01T00:00:10.000000Z\t1\t101.0
                    2024-01-01T00:00:30.000000Z\t3\t23.0
                    2024-01-01T00:00:20.000000Z\t20\t21.0
                    2024-01-01T00:00:40.000000Z\t40\t43.0
                    2024-01-01T00:00:00.000000Z\t100\t100.0
                    """);
            final String redundantBatchPlan = explain(QueryEngine.BATCH, qRedundant);
            Assert.assertEquals("expected only 1 Sort (for outer ORDER BY v) in:\n" + redundantBatchPlan,
                    1, countSortOperations(redundantBatchPlan));
        }));
    }

    @Test
    public void testSharedReadPlanPreservesOrderProofEliminatingSort() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("shared-fn3", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try {
                execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T00:00:00.000000Z', 10),
                            ('2024-01-01T00:00:00.000000Z', 10),
                            ('2024-01-01T00:00:10.000000Z', 20),
                            ('2024-01-01T00:00:20.000000Z', 30),
                            ('2024-01-01T00:00:20.000000Z', 30),
                            ('2024-01-01T00:00:30.000000Z', 40)
                        """);

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    // FN-3a: Two ordered consumers of a MATERIALIZED CTE over Stream Group By (2nd consumer is SharedReadPlan)
                    // both elide ORDER BY ts -> Shared Result with zero Sort/Top K!
                    final String qBothOrdered = """
                            WITH agg AS MATERIALIZED (
                                SELECT ts, sum(v) AS sv FROM t GROUP BY ts
                            )
                            SELECT a.ts, a.sv, b.ts AS bts, b.sv AS bsv
                            FROM (SELECT ts, sv FROM agg ORDER BY ts LIMIT 2) a
                            CROSS JOIN (SELECT ts, sv FROM agg ORDER BY ts LIMIT 3) b
                            """;
                    final String expectedBothOrdered = """
                            ts\tsv\tbts\tbsv
                            2024-01-01T00:00:00.000000Z\t20\t2024-01-01T00:00:00.000000Z\t20
                            2024-01-01T00:00:00.000000Z\t20\t2024-01-01T00:00:10.000000Z\t20
                            2024-01-01T00:00:00.000000Z\t20\t2024-01-01T00:00:20.000000Z\t60
                            2024-01-01T00:00:10.000000Z\t20\t2024-01-01T00:00:00.000000Z\t20
                            2024-01-01T00:00:10.000000Z\t20\t2024-01-01T00:00:10.000000Z\t20
                            2024-01-01T00:00:10.000000Z\t20\t2024-01-01T00:00:20.000000Z\t60
                            """;
                    TestUtils.assertEquals("FN-3a LEGACY", expectedBothOrdered, runSql(ctx, QueryEngine.LEGACY, qBothOrdered));
                    TestUtils.assertEquals("FN-3a BATCH", expectedBothOrdered, runSql(ctx, QueryEngine.BATCH, qBothOrdered));
                    final String bothOrderedPlan = explain(ctx, QueryEngine.BATCH, qBothOrdered);
                    TestUtils.assertContains(bothOrderedPlan, "Shared Result");
                    Assert.assertFalse("expected no Sort/Top K in:\n" + bothOrderedPlan, SORT_OP.matcher(bothOrderedPlan).find());

                    // FN-3b: 1st consumer UNORDERED (sum) + 2nd consumer ORDERED (ORDER BY ts) on MATERIALIZED Stream Group By ->
                    // DeliveryPlanning upgrades shared producer to ORDERED and 2nd consumer elides Sort!
                    final String qUpgrade = """
                            WITH agg AS MATERIALIZED (
                                SELECT ts, sum(v) AS sv FROM t GROUP BY ts
                            )
                            SELECT b.ts, b.sv, a.total
                            FROM (SELECT sum(sv) AS total FROM agg) a
                            CROSS JOIN (SELECT ts, sv FROM agg ORDER BY ts) b
                            """;
                    final String expectedUpgrade = """
                            ts\tsv\ttotal
                            2024-01-01T00:00:00.000000Z\t20\t140
                            2024-01-01T00:00:10.000000Z\t20\t140
                            2024-01-01T00:00:20.000000Z\t60\t140
                            2024-01-01T00:00:30.000000Z\t40\t140
                            """;
                    TestUtils.assertEquals("FN-3b LEGACY", expectedUpgrade, runSql(ctx, QueryEngine.LEGACY, qUpgrade));
                    TestUtils.assertEquals("FN-3b BATCH", expectedUpgrade, runSql(ctx, QueryEngine.BATCH, qUpgrade));
                    final String upgradePlan = explain(ctx, QueryEngine.BATCH, qUpgrade);
                    TestUtils.assertContains(upgradePlan, "Shared Result");
                    Assert.assertFalse("expected no Sort in:\n" + upgradePlan, SORT_OP.matcher(upgradePlan).find());

                    // FN-3c: MATERIALIZED CTE (Filter over Scan) with 1st consumer UNORDERED + 2nd consumer ORDERED.
                    final String qMat = """
                            WITH m AS MATERIALIZED (
                                SELECT ts, v FROM t WHERE v >= 20
                            )
                            SELECT b.ts, b.v, a.total
                            FROM (SELECT sum(v) AS total FROM m) a
                            CROSS JOIN (SELECT ts, v FROM m ORDER BY ts) b
                            """;
                    final String expectedMat = """
                            ts\tv\ttotal
                            2024-01-01T00:00:10.000000Z\t20\t120
                            2024-01-01T00:00:20.000000Z\t30\t120
                            2024-01-01T00:00:20.000000Z\t30\t120
                            2024-01-01T00:00:30.000000Z\t40\t120
                            """;
                    TestUtils.assertEquals("FN-3c LEGACY", expectedMat, runSql(ctx, QueryEngine.LEGACY, qMat));
                    TestUtils.assertEquals("FN-3c BATCH", expectedMat, runSql(ctx, QueryEngine.BATCH, qMat));
                    final String matPlan = explain(ctx, QueryEngine.BATCH, qMat);
                    TestUtils.assertContains(matPlan, "Shared Result");
                    Assert.assertFalse("expected no Sort in:\n" + matPlan, SORT_OP.matcher(matPlan).find());

                    // FN-3d: MATERIALIZED CTE with non-timestamp Sort (ORDER BY v DESC) -> 2nd consumer elides re-sort!
                    final String qMatSort = """
                            WITH s AS MATERIALIZED (
                                SELECT v, count() AS c FROM t GROUP BY v ORDER BY v DESC
                            )
                            SELECT b.v, b.c, a.total
                            FROM (SELECT sum(c) AS total FROM s) a
                            CROSS JOIN (SELECT v, c FROM s ORDER BY v DESC) b
                            """;
                    final String expectedMatSort = """
                            v\tc\ttotal
                            40\t1\t6
                            30\t2\t6
                            20\t1\t6
                            10\t2\t6
                            """;
                    TestUtils.assertEquals("FN-3d LEGACY", expectedMatSort, runSql(ctx, QueryEngine.LEGACY, qMatSort));
                    TestUtils.assertEquals("FN-3d BATCH", expectedMatSort, runSql(ctx, QueryEngine.BATCH, qMatSort));
                    final String matSortPlan = explain(ctx, QueryEngine.BATCH, qMatSort);
                    TestUtils.assertContains(matSortPlan, "Shared Result");
                    Assert.assertEquals("expected only 1 Sort (for CTE producer, elided on 2nd consumer) in:\n" + matSortPlan,
                            1, countSortOperations(matSortPlan));
                }
            } finally {
                pool.halt();
            }
        }));
    }

    @Test
    public void testStorageOrderPinnedBySinglePointStaticInterval() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE so (ts TIMESTAMP, id LONG, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO so VALUES
                        ('2024-01-01T00:00:00.000000Z', 10L, 1),
                        ('2024-01-01T00:00:00.000000Z', 20L, 2),
                        ('2024-01-01T00:00:00.000000Z', 30L, 3),
                        ('2024-01-01T00:00:01.000000Z', 5L, 4),
                        ('2024-01-01T00:00:01.000000Z', 15L, 5)
                    """);
            engine.setStorageOrderOverride((token, table, order) -> {
                if ("so".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("id"), false);
                    order.setGlobal(true);
                }
            });
            try {
                final String expected = """
                        id\tv
                        10\t1
                        20\t2
                        30\t3
                        """;
                // FN-1b: ts is pruned from SELECT and consumed into single-point staticIntervals -> still pins ts!
                for (String sql : new String[]{
                        "SELECT id, v FROM so WHERE ts = '2024-01-01T00:00:00.000000Z' ORDER BY id",
                        "SELECT id, v FROM so WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T00:00:00.000000Z' ORDER BY id",
                        "SELECT id, v FROM so WHERE ts >= '2024-01-01T00:00:00.000000Z' AND ts <= '2024-01-01T00:00:00.000000Z' ORDER BY id"
                }) {
                    assertBothEngines(sql, expected);
                    final String batchPlan = explain(QueryEngine.BATCH, sql);
                    final String legacyPlan = explain(QueryEngine.LEGACY, sql);
                    Assert.assertFalse(sql + " expected no Sort in BATCH:\n" + batchPlan, SORT_OP.matcher(batchPlan).find());
                    Assert.assertFalse(sql + " expected no Sort in LEGACY:\n" + legacyPlan, SORT_OP.matcher(legacyPlan).find());
                }
            } finally {
                engine.setStorageOrderOverride(null);
            }
        }));
    }

    @Test
    public void testStreamGroupByOverPartitionedStreamEliminatesDoubleSort() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("fn6-pool", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try {
                execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T00:00:00.000000Z', 'A', 1),
                            ('2024-01-01T00:00:00.000000Z', 'A', 2),
                            ('2024-01-01T00:00:00.000000Z', 'B', 3),
                            ('2024-01-01T00:00:10.000000Z', 'A', 4),
                            ('2024-01-01T00:00:10.000000Z', 'B', 5),
                            ('2024-01-01T00:00:10.000000Z', 'B', 6),
                            ('2024-01-01T00:00:10.000000Z', 'B', 7)
                        """);

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                    // FN-6: streamable AggregatePlan over rows holding (ts, sym) groups under outer ORDER BY c DESC
                    // must NOT insert a spurious streamSort before the outer Sort!
                    final String sql = """
                            SELECT ts, sym, sum(w) AS total
                            FROM (
                                SELECT ts, sym, sum(v) AS w FROM t GROUP BY ts, sym
                            )
                            GROUP BY ts, sym
                            ORDER BY total DESC, ts ASC, sym ASC
                            """;
                    final String expected = """
                            ts\tsym\ttotal
                            2024-01-01T00:00:10.000000Z\tB\t18
                            2024-01-01T00:00:10.000000Z\tA\t4
                            2024-01-01T00:00:00.000000Z\tA\t3
                            2024-01-01T00:00:00.000000Z\tB\t3
                            """;
                    TestUtils.assertEquals("FN-6 LEGACY", expected, runSql(ctx, QueryEngine.LEGACY, sql));
                    TestUtils.assertEquals("FN-6 BATCH", expected, runSql(ctx, QueryEngine.BATCH, sql));
                    final String batchPlan = explain(ctx, QueryEngine.BATCH, sql);
                    Assert.assertEquals("expected only 1 Sort (no spurious streamSort) in:\n" + batchPlan,
                            1, countSortOperations(batchPlan));
                    Assert.assertEquals("expected 2 Stream Group By stages in:\n" + batchPlan,
                            2, countOccurrences(batchPlan, "Stream Group By"));
                }
            } finally {
                pool.halt();
            }
        }));
    }

    @Test
    public void testSubplanSharingFactorFilterSkipsAlreadySharedFilter() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, a INT, b INT, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        (1, 1, 10, 100),
                        (2, 1, 20, 200),
                        (3, 1, 30, 300),
                        (4, 2, 10, 400)
                    """);
            execute("CREATE TABLE d (k INT, w INT)");
            execute("INSERT INTO d VALUES (1, 10), (2, 20), (3, 30), (4, 40)");

            // Two filtered joins over the same table combined with a scalar aggregate filter over the same table.
            final String sql = """
                    SELECT d.k, x1.v, x2.v AS v2
                    FROM d
                    INNER JOIN (SELECT k, v FROM t WHERE a = 1 AND b >= 10) x1 ON d.k = x1.k
                    INNER JOIN (SELECT k, v FROM t WHERE a = 1 AND b >= 10) x2 ON d.k = x2.k
                    WHERE x2.v >= (SELECT avg(v) FROM t WHERE a = 1 AND b <= 20)
                    ORDER BY d.k
                    """;
            // t WHERE a = 1 AND b <= 20 has rows (1,1,10,100) and (2,1,20,200) -> avg(v) = 150.0.
            // x2.v >= 150.0 keeps k = 2 (200) and k = 3 (300).
            assertBothEngines(sql, """
                    k\tv\tv2
                    2\t200\t200
                    3\t300\t300
                    """);
        }));
    }

    @Test
    public void testTimeOrderRejectsCastTimestampColumn() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t_us (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO t_us VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 10),
                        ('2024-01-01T00:00:02.000000Z', 1, 20),
                        ('2024-01-01T00:00:04.000000Z', 1, 30)
                    """);
            execute("CREATE TABLE r_ns (ts TIMESTAMP_NS, k INT, rv INT) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO r_ns VALUES
                        ('2024-01-01T00:00:01.000000000Z', 1, 100),
                        ('2024-01-01T00:00:03.000000000Z', 1, 200)
                    """);

            // FP-3: casting TIMESTAMP -> TIMESTAMP_NS in a projection feeding SPLICE / ASOF JOIN
            // must not fool TimeOrder.isInTimeOrder into skipping ordering checks.
            final String qAsof = """
                    SELECT a.ts, a.v, b.rv
                    FROM ((SELECT ts::TIMESTAMP_NS AS ts, k, v FROM t_us) TIMESTAMP(ts)) a
                    ASOF JOIN r_ns b ON (k)
                    ORDER BY a.ts
                    """;
            assertBothEngines(qAsof, """
                    ts\tv\trv
                    2024-01-01T00:00:00.000000000Z\t10\tnull
                    2024-01-01T00:00:02.000000000Z\t20\t100
                    2024-01-01T00:00:04.000000000Z\t30\t200
                    """);

            final String qSplice = """
                    SELECT a.ts, a.v, b.ts AS bts, b.rv
                    FROM ((SELECT ts::TIMESTAMP_NS AS ts, k, v FROM t_us) TIMESTAMP(ts)) a
                    SPLICE JOIN r_ns b ON (k)
                    """;
            assertBothEngines(qSplice, """
                    ts\tv\tbts\trv
                    2024-01-01T00:00:00.000000000Z\t10\t\tnull
                    2024-01-01T00:00:00.000000000Z\t10\t2024-01-01T00:00:01.000000000Z\t100
                    2024-01-01T00:00:02.000000000Z\t20\t2024-01-01T00:00:01.000000000Z\t100
                    2024-01-01T00:00:02.000000000Z\t20\t2024-01-01T00:00:03.000000000Z\t200
                    2024-01-01T00:00:04.000000000Z\t30\t2024-01-01T00:00:03.000000000Z\t200
                    """);
        }));
    }

    @Test
    public void testWindowBackwardScanWhenOrderDiscarded() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:01.000000Z', 10),
                        ('2024-01-01T00:00:02.000000Z', 20),
                        ('2024-01-01T00:00:03.000000Z', 30),
                        ('2024-01-01T00:00:04.000000Z', 40),
                        ('2024-01-01T00:00:05.000000Z', 50),
                        ('2024-01-01T00:00:06.000000Z', 60),
                        ('2024-01-01T00:00:07.000000Z', 70)
                    """);

            // FN-7: outer max(w) discards row order -> WindowPlan pushes ts DESC into ScanPlan!
            // In ts DESC order: 70, 60, 50, 40, 30, 20, 10.
            // 6-row sliding sum (5 PRECEDING..CURRENT):
            //   70 -> 70
            //   60 -> 130
            //   50 -> 180
            //   40 -> 220
            //   30 -> 250
            //   20 -> 270
            //   10 -> 210 (60+50+40+30+20+10)
            // max = 270!
            final String sql = """
                    SELECT max(w) AS m FROM (
                        SELECT sum(v) OVER (ORDER BY ts DESC ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS w
                        FROM t
                    )
                    """;
            assertBothEngines(sql, "m\n270.0\n");
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            TestUtils.assertContains(batchPlan, "order: ts desc");
            Assert.assertFalse("expected no Sort in:\n" + batchPlan, SORT_OP.matcher(batchPlan).find());
        }));
    }

    @Test
    public void testWindowTopNWithExplicitNullPlacements() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE wt (id INT, sym SYMBOL, k1 INT, k2 INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wt VALUES
                        (1, 'a', NULL, 10,   NULL, '2024-01-01T00:00:10.000000Z'),
                        (2, 'b', NULL, 5,    NULL, '2024-01-01T00:00:20.000000Z'),
                        (3, 'a', 10,   NULL, 'b',  '2024-01-01T00:00:30.000000Z'),
                        (4, 'b', 10,   20,   'a',  '2024-01-01T00:00:40.000000Z'),
                        (5, 'a', 20,   15,   'c',  '2024-01-01T00:00:50.000000Z'),
                        (6, 'b', 20,   15,   'c',  '2024-01-01T00:01:00.000000Z'),
                        (7, 'a', 30,   1,    'd',  '2024-01-01T00:01:10.000000Z')
                    """);

            // Default NULL placement (no explicit NULLS FIRST/LAST) runs on BOTH LEGACY and BATCH!
            final String qDefaultRank = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 ASC) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBothEngines(qDefaultRank, """
                    id\tk1\trk
                    1\tnull\t1
                    2\tnull\t1
                    3\t10\t3
                    4\t10\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDefaultRank), "Top K");

            // Explicit NULLS FIRST / NULLS LAST in window ORDER BY is a BATCH-extended window feature;
            // LEGACY rejects it at bind time in WindowBinder.resolveWindowSyntax.
            final String qRnAscNullsLast = """
                    SELECT id, k1, rn FROM (
                        SELECT id, k1, row_number() OVER (ORDER BY k1 ASC NULLS LAST, id ASC) AS rn FROM wt
                    ) WHERE rn <= 3
                    ORDER BY rn
                    """;
            assertLegacyRejectsWindowNulls(qRnAscNullsLast);
            assertBatch(qRnAscNullsLast, """
                    id\tk1\trn
                    3\t10\t1
                    4\t10\t2
                    5\t20\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRnAscNullsLast), "Top K");

            // (b) row_number() ORDER BY k1 DESC NULLS FIRST, id ASC <= 3 -> (1, NULL), (2, NULL), (7, 30)
            final String qRnDescNullsFirst = """
                    SELECT id, k1, rn FROM (
                        SELECT id, k1, row_number() OVER (ORDER BY k1 DESC NULLS FIRST, id ASC) AS rn FROM wt
                    ) WHERE rn <= 3
                    ORDER BY rn
                    """;
            assertLegacyRejectsWindowNulls(qRnDescNullsFirst);
            assertBatch(qRnDescNullsFirst, """
                    id\tk1\trn
                    1\tnull\t1
                    2\tnull\t2
                    7\t30\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRnDescNullsFirst), "Top K");

            // (c) Multi-function matching specs with NULLS LAST: row_number() + rank()
            final String qMultiFn = """
                    SELECT id, k1, rn, rk FROM (
                        SELECT id, k1,
                               row_number() OVER (ORDER BY k1 ASC NULLS LAST, id ASC) AS rn,
                               rank() OVER (ORDER BY k1 ASC NULLS LAST, id ASC) AS rk
                        FROM wt
                    ) WHERE rn <= 3
                    ORDER BY rn
                    """;
            assertBatch(qMultiFn, """
                    id\tk1\trn\trk
                    3\t10\t1\t1
                    4\t10\t2\t2
                    5\t20\t3\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qMultiFn), "Top K");

            // (d) rank() ORDER BY k1 ASC NULLS LAST <= 3 -> ties at k1=20 (ranks 3, 3) BOTH kept, NULLs excluded!
            final String qRankAscNullsLast = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 ASC NULLS LAST) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qRankAscNullsLast, """
                    id\tk1\trk
                    3\t10\t1
                    4\t10\t1
                    5\t20\t3
                    6\t20\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRankAscNullsLast), "Top K");

            // (d2) rank() ORDER BY k1 ASC NULLS LAST <= 6 -> reaches into NULLs (rank 6, 6), ALL 7 rows kept!
            final String qRankAscNullsLastReachesNull = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 ASC NULLS LAST) AS rk FROM wt
                    ) WHERE rk <= 6
                    ORDER BY rk, id
                    """;
            assertBatch(qRankAscNullsLastReachesNull, """
                    id\tk1\trk
                    3\t10\t1
                    4\t10\t1
                    5\t20\t3
                    6\t20\t3
                    7\t30\t5
                    1\tnull\t6
                    2\tnull\t6
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRankAscNullsLastReachesNull), "Top K");

            // (e) rank() ORDER BY k1 DESC NULLS FIRST <= 1 -> NULL ties (id 1, 2 at rank 1), non-NULL excluded!
            final String qRankDescNullsFirst1 = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 DESC NULLS FIRST) AS rk FROM wt
                    ) WHERE rk <= 1
                    ORDER BY rk, id
                    """;
            assertBatch(qRankDescNullsFirst1, """
                    id\tk1\trk
                    1\tnull\t1
                    2\tnull\t1
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRankDescNullsFirst1), "Top K");

            // (e2) rank() ORDER BY k1 DESC NULLS FIRST <= 4 -> NULLs (rank 1,1), 30 (rank 3), 20 (rank 4,4)!
            final String qRankDescNullsFirst4 = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 DESC NULLS FIRST) AS rk FROM wt
                    ) WHERE rk <= 4
                    ORDER BY rk, id
                    """;
            assertBatch(qRankDescNullsFirst4, """
                    id\tk1\trk
                    1\tnull\t1
                    2\tnull\t1
                    7\t30\t3
                    5\t20\t4
                    6\t20\t4
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qRankDescNullsFirst4), "Top K");

            // (f) dense_rank() <= 1 with ASC NULLS LAST and DESC NULLS FIRST
            final String qDenseAsc = """
                    SELECT id, k1, dr FROM (
                        SELECT id, k1, dense_rank() OVER (ORDER BY k1 ASC NULLS LAST) AS dr FROM wt
                    ) WHERE dr <= 1
                    ORDER BY id
                    """;
            assertBatch(qDenseAsc, """
                    id\tk1\tdr
                    3\t10\t1
                    4\t10\t1
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDenseAsc), "Top K");

            final String qDenseDesc = """
                    SELECT id, k1, dr FROM (
                        SELECT id, k1, dense_rank() OVER (ORDER BY k1 DESC NULLS FIRST) AS dr FROM wt
                    ) WHERE dr <= 1
                    ORDER BY id
                    """;
            assertBatch(qDenseDesc, """
                    id\tk1\tdr
                    1\tnull\t1
                    2\tnull\t1
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDenseDesc), "Top K");

            // (g) Multi-key rank() ORDER BY k1 ASC NULLS LAST, k2 DESC NULLS FIRST <= 3:
            // Order: (k1=10, k2=NULL)[id=3, rk=1], (k1=10, k2=20)[id=4, rk=2], (k1=20, k2=15)[id=5,6, rk=3,3]
            final String qMultiKeyRank = """
                    SELECT id, k1, k2, rk FROM (
                        SELECT id, k1, k2, rank() OVER (ORDER BY k1 ASC NULLS LAST, k2 DESC NULLS FIRST) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qMultiKeyRank, """
                    id\tk1\tk2\trk
                    3\t10\tnull\t1
                    4\t10\t20\t2
                    5\t20\t15\t3
                    6\t20\t15\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qMultiKeyRank), "Top K");

            // (g2) Multi-key rank() ORDER BY k1 DESC NULLS FIRST, k2 ASC NULLS LAST <= 2:
            // Order: (k1=NULL, k2=5)[id=2, rk=1], (k1=NULL, k2=10)[id=1, rk=2]
            final String qMultiKeyRank2 = """
                    SELECT id, k1, k2, rk FROM (
                        SELECT id, k1, k2, rank() OVER (ORDER BY k1 DESC NULLS FIRST, k2 ASC NULLS LAST) AS rk FROM wt
                    ) WHERE rk <= 2
                    ORDER BY rk, id
                    """;
            assertBatch(qMultiKeyRank2, """
                    id\tk1\tk2\trk
                    2\tnull\t5\t1
                    1\tnull\t10\t2
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qMultiKeyRank2), "Top K");

            // (h) Designated timestamp with ASC NULLS LAST under timestamp-requiring consumer (ASOF JOIN)
            final String qTsNullsLast = """
                    SELECT a.id, a.ts, b.id AS bid
                    FROM (
                        SELECT id, ts, rn FROM (
                            SELECT id, ts, row_number() OVER (ORDER BY ts ASC NULLS LAST) AS rn FROM wt
                        ) WHERE rn <= 3
                    ) a
                    ASOF JOIN wt b
                    ORDER BY a.id
                    """;
            assertBatch(qTsNullsLast, """
                    id\tts\tbid
                    1\t2024-01-01T00:00:10.000000Z\t1
                    2\t2024-01-01T00:00:20.000000Z\t2
                    3\t2024-01-01T00:00:30.000000Z\t3
                    """);

            // (i) Partitioned row_number() with NULLS FIRST must NOT rewrite to LatestByPlan and must return exact rows!
            final String qPartitioned = """
                    SELECT id, sym, ts FROM (
                        SELECT id, sym, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC NULLS FIRST) AS rn FROM wt
                    ) WHERE rn = 1
                    ORDER BY sym
                    """;
            assertBatch(qPartitioned, """
                    id\tsym\tts
                    7\ta\t2024-01-01T00:01:10.000000Z
                    6\tb\t2024-01-01T00:01:00.000000Z
                    """);
            Assert.assertFalse(explain(QueryEngine.BATCH, qPartitioned).contains("Latest By"));

            // (j) Fewer rows than K (including all-NULL and empty table)
            execute("CREATE TABLE wt_small (id INT, k1 INT)");
            execute("INSERT INTO wt_small VALUES (1, NULL), (2, NULL)");
            final String qSmall = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 ASC NULLS LAST) AS rk FROM wt_small
                    ) WHERE rk <= 5
                    ORDER BY id
                    """;
            assertBatch(qSmall, """
                    id\tk1\trk
                    1\tnull\t1
                    2\tnull\t1
                    """);

            execute("CREATE TABLE wt_empty (id INT, k1 INT)");
            final String qEmpty = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 DESC NULLS FIRST) AS rk FROM wt_empty
                    ) WHERE rk <= 3
                    """;
            assertBatch(qEmpty, "id\tk1\trk\n");

            // (k) VARCHAR key column s in table wt with ASC NULLS LAST and DESC NULLS FIRST
            final String qVarcharRn = """
                    SELECT id, s, rn FROM (
                        SELECT id, s, row_number() OVER (ORDER BY s ASC NULLS LAST, id ASC) AS rn FROM wt
                    ) WHERE rn <= 3
                    ORDER BY rn
                    """;
            assertBatch(qVarcharRn, """
                    id\ts\trn
                    4\ta\t1
                    3\tb\t2
                    5\tc\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qVarcharRn), "Top K");

            final String qVarcharRankAsc = """
                    SELECT id, s, rk FROM (
                        SELECT id, s, rank() OVER (ORDER BY s ASC NULLS LAST) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qVarcharRankAsc, """
                    id\ts\trk
                    4\ta\t1
                    3\tb\t2
                    5\tc\t3
                    6\tc\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qVarcharRankAsc), "Top K");

            final String qVarcharRankDesc = """
                    SELECT id, s, rk FROM (
                        SELECT id, s, rank() OVER (ORDER BY s DESC NULLS FIRST) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qVarcharRankDesc, """
                    id\ts\trk
                    1\t\t1
                    2\t\t1
                    7\td\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qVarcharRankDesc), "Top K");

            // (l) DECIMAL(10, 2) with ASC NULLS LAST and DESC NULLS FIRST
            execute("CREATE TABLE wt_dec (id INT, d DECIMAL(10, 2))");
            execute("""
                    INSERT INTO wt_dec VALUES
                        (1, NULL),
                        (2, NULL),
                        (3, -5.25m),
                        (4, 0.00m),
                        (5, 10.50m),
                        (6, 10.50m),
                        (7, 25.00m)
                    """);
            final String qDecAsc = """
                    SELECT id, d, rk FROM (
                        SELECT id, d, rank() OVER (ORDER BY d ASC NULLS LAST) AS rk FROM wt_dec
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qDecAsc, """
                    id\td\trk
                    3\t-5.25\t1
                    4\t0.00\t2
                    5\t10.50\t3
                    6\t10.50\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDecAsc), "Top K");

            final String qDecDesc = """
                    SELECT id, d, rk FROM (
                        SELECT id, d, rank() OVER (ORDER BY d DESC NULLS FIRST) AS rk FROM wt_dec
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qDecDesc, """
                    id\td\trk
                    1\t\t1
                    2\t\t1
                    7\t25.00\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDecDesc), "Top K");

            // (m) DOUBLE and FLOAT with NaN (NULL), -Infinity, -1.5, -0.0, +0.0, 1.5, +Infinity
            // In QuestDB, NaN and both +/-Infinity are NULL (non-finite) and tie with each other, while -0.0 == +0.0.
            execute("CREATE TABLE wt_flt (id INT, d DOUBLE, f FLOAT)");
            execute("""
                    INSERT INTO wt_flt VALUES
                        (1, NULL, NULL),
                        (2, '-Infinity', '-Infinity'),
                        (3, -1.5, -1.5),
                        (4, -0.0, -0.0),
                        (5, 0.0, 0.0),
                        (6, 1.5, 1.5),
                        (7, 'Infinity', 'Infinity')
                    """);
            final String qDblRnAsc = """
                    SELECT id, rn FROM (
                        SELECT id, row_number() OVER (ORDER BY d ASC NULLS LAST, id ASC) AS rn FROM wt_flt
                    ) WHERE rn <= 4
                    ORDER BY rn
                    """;
            assertBatch(qDblRnAsc, """
                    id\trn
                    3\t1
                    4\t2
                    5\t3
                    6\t4
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDblRnAsc), "Top K");

            final String qDblRnDesc = """
                    SELECT id, rn FROM (
                        SELECT id, row_number() OVER (ORDER BY d DESC NULLS FIRST, id ASC) AS rn FROM wt_flt
                    ) WHERE rn <= 4
                    ORDER BY rn
                    """;
            assertBatch(qDblRnDesc, """
                    id\trn
                    1\t1
                    2\t2
                    7\t3
                    6\t4
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDblRnDesc), "Top K");

            final String qFltRnAsc = """
                    SELECT id, rn FROM (
                        SELECT id, row_number() OVER (ORDER BY f ASC NULLS LAST, id ASC) AS rn FROM wt_flt
                    ) WHERE rn <= 4
                    ORDER BY rn
                    """;
            assertBatch(qFltRnAsc, """
                    id\trn
                    3\t1
                    4\t2
                    5\t3
                    6\t4
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qFltRnAsc), "Top K");

            final String qFltRnDesc = """
                    SELECT id, rn FROM (
                        SELECT id, row_number() OVER (ORDER BY f DESC NULLS FIRST, id ASC) AS rn FROM wt_flt
                    ) WHERE rn <= 4
                    ORDER BY rn
                    """;
            assertBatch(qFltRnDesc, """
                    id\trn
                    1\t1
                    2\t2
                    7\t3
                    6\t4
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qFltRnDesc), "Top K");

            // rank() over DOUBLE/FLOAT intentionally stays on Cached Window (excluded from threshold predicate),
            // and must still produce exact ranks with NaN, +/-Infinity, -0.0, +0.0.
            final String qDblAsc = """
                    SELECT id, rk FROM (
                        SELECT id, rank() OVER (ORDER BY d ASC NULLS LAST) AS rk FROM wt_flt
                    ) WHERE rk <= 2
                    ORDER BY rk, id
                    """;
            assertBatch(qDblAsc, """
                    id\trk
                    3\t1
                    4\t2
                    5\t2
                    """);

            final String qDblAscReachesInf = """
                    SELECT id, rk FROM (
                        SELECT id, rank() OVER (ORDER BY d ASC NULLS LAST) AS rk FROM wt_flt
                    ) WHERE rk <= 5
                    ORDER BY rk, id
                    """;
            assertBatch(qDblAscReachesInf, """
                    id\trk
                    3\t1
                    4\t2
                    5\t2
                    6\t4
                    1\t5
                    2\t5
                    7\t5
                    """);

            final String qDblDesc = """
                    SELECT id, rk FROM (
                        SELECT id, rank() OVER (ORDER BY d DESC NULLS FIRST) AS rk FROM wt_flt
                    ) WHERE rk <= 5
                    ORDER BY rk, id
                    """;
            assertBatch(qDblDesc, """
                    id\trk
                    1\t1
                    2\t1
                    7\t1
                    6\t4
                    4\t5
                    5\t5
                    """);

            final String qFltAsc = """
                    SELECT id, rk FROM (
                        SELECT id, rank() OVER (ORDER BY f ASC NULLS LAST) AS rk FROM wt_flt
                    ) WHERE rk <= 2
                    ORDER BY rk, id
                    """;
            assertBatch(qFltAsc, """
                    id\trk
                    3\t1
                    4\t2
                    5\t2
                    """);

            final String qFltDesc = """
                    SELECT id, rk FROM (
                        SELECT id, rank() OVER (ORDER BY f DESC NULLS FIRST) AS rk FROM wt_flt
                    ) WHERE rk <= 5
                    ORDER BY rk, id
                    """;
            assertBatch(qFltDesc, """
                    id\trk
                    1\t1
                    2\t1
                    7\t1
                    6\t4
                    4\t5
                    5\t5
                    """);

            // (n) Explicit default placements: ASC NULLS FIRST and DESC NULLS LAST
            final String qExplicitDefaultAsc = """
                    SELECT id, k1, rn FROM (
                        SELECT id, k1, row_number() OVER (ORDER BY k1 ASC NULLS FIRST, id ASC) AS rn FROM wt
                    ) WHERE rn <= 3
                    ORDER BY rn
                    """;
            assertBatch(qExplicitDefaultAsc, """
                    id\tk1\trn
                    1\tnull\t1
                    2\tnull\t2
                    3\t10\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qExplicitDefaultAsc), "Top K");

            final String qExplicitDefaultDesc = """
                    SELECT id, k1, rk FROM (
                        SELECT id, k1, rank() OVER (ORDER BY k1 DESC NULLS LAST) AS rk FROM wt
                    ) WHERE rk <= 3
                    ORDER BY rk, id
                    """;
            assertBatch(qExplicitDefaultDesc, """
                    id\tk1\trk
                    7\t30\t1
                    5\t20\t2
                    6\t20\t2
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qExplicitDefaultDesc), "Top K");
        }));
    }

    @Test
    public void testSharedMaterializedCteNotReversedOrTruncatedBySiblingConsumer() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 10),
                        ('2024-01-01T00:00:10.000000Z', 20),
                        ('2024-01-01T00:00:20.000000Z', 30)
                    """);

            // Blocking #1a: requireAggregate DESC pushdown must NOT reverse shared MATERIALIZED CTE for sibling first(v) / LIMIT 1.
            final String qAggDesc = """
                    WITH cte AS MATERIALIZED (
                        SELECT ts, v FROM t
                    )
                    SELECT a.ts, a.s, b.fv
                    FROM (SELECT ts, sum(v) AS s FROM cte GROUP BY ts ORDER BY ts DESC) a
                    CROSS JOIN (SELECT first(v) AS fv FROM cte) b
                    """;
            assertBothEngines(qAggDesc, """
                    ts\ts\tfv
                    2024-01-01T00:00:20.000000Z\t30\t10
                    2024-01-01T00:00:10.000000Z\t20\t10
                    2024-01-01T00:00:00.000000Z\t10\t10
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qAggDesc), "Shared Result");

            // Blocking #1b: requireDistinct DESC pushdown must NOT reverse shared MATERIALIZED CTE.
            final String qDistinctDesc = """
                    WITH cte AS MATERIALIZED (
                        SELECT ts, v FROM t
                    )
                    SELECT a.ts, a.v, b.fv
                    FROM (SELECT DISTINCT ts, v FROM cte ORDER BY ts DESC) a
                    CROSS JOIN (SELECT first(v) AS fv FROM cte) b
                    """;
            assertBothEngines(qDistinctDesc, """
                    ts\tv\tfv
                    2024-01-01T00:00:20.000000Z\t30\t10
                    2024-01-01T00:00:10.000000Z\t20\t10
                    2024-01-01T00:00:00.000000Z\t10\t10
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qDistinctDesc), "Shared Result");

            // Blocking #1c: requireWindow DESC pushdown must NOT reverse shared MATERIALIZED CTE beneath WindowPlan.
            final String qWindowDesc = """
                    WITH cte AS MATERIALIZED (
                        SELECT ts, v FROM t
                    )
                    SELECT a.s, b.fv
                    FROM (SELECT sum(rn) AS s FROM (SELECT row_number() OVER (ORDER BY ts DESC) AS rn FROM cte)) a
                    CROSS JOIN (SELECT first(v) AS fv FROM cte) b
                    """;
            assertBothEngines(qWindowDesc, """
                    s\tfv
                    6\t10
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qWindowDesc), "Shared Result");

            // Blocking #1d: sibling LIMIT 1 on DESC consumer must NOT reverse or truncate sibling LIMIT 1 / count() consumer.
            final String qLimitSibling = """
                    WITH cte AS MATERIALIZED (
                        SELECT ts, v FROM t
                    )
                    SELECT a.v AS desc_first, b.v AS asc_first
                    FROM (SELECT ts, v FROM cte ORDER BY ts DESC LIMIT 1) a
                    CROSS JOIN (SELECT ts, v FROM cte LIMIT 1) b
                    """;
            assertBothEngines(qLimitSibling, """
                    desc_first\tasc_first
                    30\t10
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qLimitSibling), "Shared Result");

            // Blocking #1e: LIMIT above a shared sorted MATERIALIZED CTE must NOT truncate sibling sum() consumer.
            final String qSortedLimit = """
                    WITH s AS MATERIALIZED (
                        SELECT v, count() AS c FROM t GROUP BY v ORDER BY v DESC
                    )
                    SELECT a.v AS top_v, b.sv
                    FROM (SELECT v FROM s LIMIT 1) a
                    CROSS JOIN (SELECT sum(v) AS sv FROM s) b
                    """;
            assertBothEngines(qSortedLimit, """
                    top_v\tsv
                    30\t60
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qSortedLimit), "Shared Result");

            // Blocking #1f: consumer FilterPlan + ORDER BY DESC + LIMIT above a shared ScanPlan must NOT filter,
            // reverse, or truncate sibling consumers.
            final String qFilteredScan = """
                    WITH cte AS MATERIALIZED (
                        SELECT * FROM t
                    )
                    SELECT a.v AS filtered_desc, b.fv, b.cnt
                    FROM (SELECT ts, v FROM cte WHERE v > 10 ORDER BY ts DESC LIMIT 1) a
                    CROSS JOIN (SELECT first(v) AS fv, count() AS cnt FROM cte) b
                    """;
            assertBothEngines(qFilteredScan, """
                    filtered_desc\tfv\tcnt
                    30\t10\t3
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qFilteredScan), "Shared Result");

            // Round-2 Blocking #2a: shared MATERIALIZED CTE over a table with StorageOrder (ts ASC, k DESC):
            // consumer 1 requests ORDER BY k ASC (which would reverse the scan if ASCENDING orderBy crossed the shared
            // producer!), while sibling consumer 2 reads first(k) / LIMIT 1 in the original stored DESC order.
            execute("CREATE TABLE t_desc_k (ts TIMESTAMP, k LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_desc_k VALUES
                        ('2024-01-01T00:00:00.000000Z', 30L),
                        ('2024-01-01T00:00:00.000000Z', 20L),
                        ('2024-01-01T00:00:00.000000Z', 10L)
                    """);
            engine.setStorageOrderOverride((token, table, order) -> {
                if ("t_desc_k".equals(token.getTableName())) {
                    order.clear();
                    order.add(table.getColumnIndex("ts"), false);
                    order.add(table.getColumnIndex("k"), true); // k DESC
                    order.setGlobal(true);
                }
            });
            try {
                final String qDescStorageAscConsumer = """
                        WITH cte AS MATERIALIZED (
                            SELECT ts, k FROM t_desc_k WHERE ts = '2024-01-01T00:00:00.000000Z'
                        )
                        SELECT a.k AS asc_k, b.fk, c.lim_k
                        FROM (SELECT k FROM cte ORDER BY k ASC) a
                        CROSS JOIN (SELECT first(k) AS fk FROM cte) b
                        CROSS JOIN (SELECT k AS lim_k FROM cte LIMIT 1) c
                        """;
                assertBothEngines(qDescStorageAscConsumer, """
                        asc_k\tfk\tlim_k
                        10\t30\t30
                        20\t30\t30
                        30\t30\t30
                        """);
                TestUtils.assertContains(explain(QueryEngine.BATCH, qDescStorageAscConsumer), "Shared Result");
            } finally {
                engine.setStorageOrderOverride(null);
            }

            // Round-2 Blocking #2b: shared MATERIALIZED UNION ALL CTE where branch 1 has larger timestamps than branch 2:
            // consumer 1 requests ORDER BY ts ASC (must NOT convert shared UNION ALL into MergeUnionAll!), so sibling
            // consumer 2's first(v) / LIMIT 1 keeps branch 1's first row (100), matching LEGACY!
            execute("CREATE TABLE u_hi (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u_hi VALUES ('2024-01-02T00:00:00.000000Z', 100), ('2024-01-02T00:00:10.000000Z', 200)");
            execute("CREATE TABLE u_lo (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u_lo VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T00:00:10.000000Z', 2)");
            final String qSharedUnionAll = """
                    WITH u AS MATERIALIZED (
                        SELECT ts, v FROM u_hi
                        UNION ALL
                        SELECT ts, v FROM u_lo
                    )
                    SELECT a.ts, a.v, b.fv, c.lim_v
                    FROM (SELECT ts, v FROM u ORDER BY ts ASC) a
                    CROSS JOIN (SELECT first(v) AS fv FROM u) b
                    CROSS JOIN (SELECT v AS lim_v FROM u LIMIT 1) c
                    """;
            assertBothEngines(qSharedUnionAll, """
                    ts\tv\tfv\tlim_v
                    2024-01-01T00:00:00.000000Z\t1\t100\t100
                    2024-01-01T00:00:10.000000Z\t2\t100\t100
                    2024-01-02T00:00:00.000000Z\t100\t100\t100
                    2024-01-02T00:00:10.000000Z\t200\t100\t100
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qSharedUnionAll), "Shared Result");
        }));
    }

    @Test
    public void testSharedReadPlanUnderHorizonJoinMasterAndSlave() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE ht (ts TIMESTAMP, sym SYMBOL INDEX, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ht VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A', 10),
                        ('2024-01-01T00:00:05.000000Z', 'B', 100),
                        ('2024-01-01T00:00:10.000000Z', 'A', 20),
                        ('2024-01-01T00:00:20.000000Z', 'A', 30)
                    """);

            // Blocking #2a: HORIZON JOIN sharing a MATERIALIZED filtered indexed scan between master and a scalar subquery
            // inside slave's WHERE filter (walkHorizon walks slave BEFORE master; AccessPathPlanning must pre-walk
            // the producer in master before slave's SortPlan runs OperatorPlanning!).
            final String qHorizonScan = """
                    WITH cte AS MATERIALIZED (
                        SELECT ts, sym, v FROM ht WHERE sym = 'A'
                    )
                    SELECT h.timestamp, a.v, b.v AS bv
                    FROM cte a
                    HORIZON JOIN (
                        SELECT ts, sym, v FROM ht
                        WHERE v >= (SELECT min(v) FROM (SELECT ts, v FROM cte ORDER BY ts))
                    ) b ON (a.sym = b.sym)
                    LIST (0s, 10s) AS h
                    ORDER BY h.timestamp, a.v
                    """;
            assertBothEngines(qHorizonScan, """
                    timestamp\tv\tbv
                    2024-01-01T00:00:00.000000Z\t10\t10
                    2024-01-01T00:00:10.000000Z\t10\t20
                    2024-01-01T00:00:10.000000Z\t20\t20
                    2024-01-01T00:00:20.000000Z\t20\t30
                    2024-01-01T00:00:20.000000Z\t30\t30
                    2024-01-01T00:00:30.000000Z\t30\t30
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qHorizonScan), "Shared Result");

            // Blocking #2b: HORIZON JOIN sharing a MATERIALIZED AggregatePlan between master and a slave filter
            // containing DISTINCT + ORDER BY over the shared AggregatePlan.
            final String qHorizonAgg = """
                    WITH agg AS MATERIALIZED (
                        SELECT ts, sym, sum(v) AS sv FROM ht GROUP BY ts, sym
                    )
                    SELECT h.timestamp, a.sv, b.v AS bv
                    FROM ((SELECT ts, sym, sv FROM agg) TIMESTAMP(ts)) a
                    HORIZON JOIN (
                        SELECT ts, sym, v FROM ht
                        WHERE v >= (SELECT min(sv) FROM (SELECT DISTINCT ts, sym, sv FROM agg ORDER BY ts))
                    ) b ON (a.sym = b.sym)
                    LIST (0s, 10s) AS h
                    ORDER BY h.timestamp, a.sv
                    """;
            assertBothEngines(qHorizonAgg, """
                    timestamp\tsv\tbv
                    2024-01-01T00:00:00.000000Z\t10\t10
                    2024-01-01T00:00:05.000000Z\t100\t100
                    2024-01-01T00:00:10.000000Z\t10\t20
                    2024-01-01T00:00:10.000000Z\t20\t20
                    2024-01-01T00:00:15.000000Z\t100\t100
                    2024-01-01T00:00:20.000000Z\t20\t30
                    2024-01-01T00:00:20.000000Z\t30\t30
                    2024-01-01T00:00:30.000000Z\t30\t30
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qHorizonAgg), "Shared Result");

            // Blocking #2c: SharedReadPlan over a MATERIALIZED INNER JoinPlan.
            execute("CREATE TABLE dim (sym SYMBOL, w INT)");
            execute("INSERT INTO dim VALUES ('A', 1), ('B', 2)");
            final String qSharedJoin = """
                    WITH j AS MATERIALIZED (
                        SELECT ht.ts, ht.v, dim.w FROM ht INNER JOIN dim ON ht.sym = dim.sym
                    )
                    SELECT b.ts, b.v, b.w, a.total
                    FROM (SELECT sum(v) AS total FROM j) a
                    CROSS JOIN (SELECT ts, v, w FROM j ORDER BY ts) b
                    """;
            assertBothEngines(qSharedJoin, """
                    ts\tv\tw\ttotal
                    2024-01-01T00:00:00.000000Z\t10\t1\t160
                    2024-01-01T00:00:05.000000Z\t100\t2\t160
                    2024-01-01T00:00:10.000000Z\t20\t1\t160
                    2024-01-01T00:00:20.000000Z\t30\t1\t160
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qSharedJoin), "Shared Result");

            // Round-2 High #3: HORIZON JOIN + shared MATERIALIZED CTE wrapped inside an unabsorbed scalar subquery
            // (CASE WHEN prevents SubplanSharing scalar absorption so AccessPathPlanning.planSubqueries directly runs
            // collectSharedProducerContext(subquery.getRoot(), false, false) + walk(subquery.getRoot(), false)!).
            final String qHorizonInScalarSubquery = """
                    SELECT x
                    FROM long_sequence(2)
                    WHERE CASE WHEN x * 100 <= (
                        SELECT sum(bv) FROM (
                            WITH cte AS MATERIALIZED (
                                SELECT ts, sym, v FROM ht WHERE sym = 'A'
                            )
                            SELECT b.v AS bv
                            FROM cte a
                            HORIZON JOIN (
                                SELECT ts, sym, v FROM ht
                                WHERE v >= (SELECT min(v) FROM (SELECT ts, v FROM cte ORDER BY ts))
                            ) b ON (a.sym = b.sym)
                            LIST (0s, 10s) AS h
                        )
                    ) THEN true ELSE false END
                    """;
            // Sum of bv across the 6 horizon rows (10, 20, 20, 30, 30, 30) = 140; x=1 (100 <= 140) passes, x=2 (200) does not.
            assertBothEngines(qHorizonInScalarSubquery, "x\n1\n");
        }));
    }

    @Test
    public void testLatestBySubqueryOrderByTsNotDroppedUnderRangeWindow() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            // 'A' appears first in hash-key insertion order (ts=00:00:00) and gets updated to ts=00:00:25,
            // while 'B' stays at ts=00:00:10. Subquery LATEST ON (ASCENDING_LIGHT) emits 'A'(00:00:25) BEFORE 'B'(00:00:10)!
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A', 5),
                        ('2024-01-01T00:00:10.000000Z', 'B', 100),
                        ('2024-01-01T00:00:25.000000Z', 'A', 20)
                    """);

            // Blocking #3: TimeOrder.isInTimestampOrder must NOT assume LatestByPlan emits timestamp order;
            // ORDER BY ts must be preserved so the 15s RANGE window sees B(00:00:10, 100) then A(00:00:25, 20) -> sum(A) = 120.0!
            final String sql = """
                    SELECT ts, sym, v, sum(v) OVER (ORDER BY ts RANGE BETWEEN 15 SECOND PRECEDING AND CURRENT ROW) AS s
                    FROM (
                        SELECT ts, sym, v
                        FROM (SELECT ts, sym, v FROM t WHERE v > 0) LATEST ON ts PARTITION BY sym
                        ORDER BY ts
                    )
                    ORDER BY sym
                    """;
            assertBothEngines(sql, """
                    ts\tsym\tv\ts
                    2024-01-01T00:00:25.000000Z\tA\t20\t120.0
                    2024-01-01T00:00:10.000000Z\tB\t100\t100.0
                    """);
        }));
    }

    @Test
    public void testForcedMasterBuildInnerJoinAndUnorderedAggregateOverMarkout() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE left_t (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO left_t VALUES
                        ('2024-01-01T00:00:00.000000Z', 2, 10),
                        ('2024-01-01T00:00:10.000000Z', 1, 20),
                        ('2024-01-01T00:00:20.000000Z', 3, 30)
                    """);
            execute("CREATE TABLE right_t (k INT)");
            execute("INSERT INTO right_t VALUES (3), (1), (2)");

            // High #4 (Round-2 Medium #4): INNER JOIN with genuine copy-rejected RECORD column retained through
            // the query forces BuildSide.MASTER on LEGACY (emitting rows in slave order k=3,1,2 -> ts=20,10,0).
            // TimeOrder.isInTimestampOrder must NOT drop ORDER BY l.ts under the outer ORDER BY v:
            // - LEGACY preserves ORDER BY l.ts and rejects sorting the RECORD column instead of silently returning
            //   corrupted RANGE window sums;
            // - BATCH sorts the RECORD column via ColumnBuffer and returns exact RANGE window sums!
            final String qForcedMaster = """
                    SELECT ts, v, rec, sum(v) OVER (ORDER BY ts RANGE BETWEEN 15 SECOND PRECEDING AND CURRENT ROW) AS s
                    FROM (
                        SELECT l.ts, l.v, s.rec
                        FROM left_t l
                        INNER JOIN (SELECT k, pg_catalog.pg_class() rec FROM right_t) s ON l.k = s.k
                        ORDER BY l.ts
                    )
                    ORDER BY v, s
                    """;
            try {
                runSql(sqlExecutionContext, QueryEngine.LEGACY, qForcedMaster);
                Assert.fail("expected ORDER BY l.ts to be preserved and reject sorting RECORD column on LEGACY");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cannot sort rows with a RECORD column [column=rec]");
            }
            // Independent exact expectation from pg_catalog.pg_class() row count N:
            // ts=00:00:00 (v=10): 10*i; ts=00:00:10 (v=20, 10s<=15s): 10*N + 20*i; ts=00:00:20 (v=30, 20s>15s): 20*N + 30*i.
            final String classCountOut = runSql(sqlExecutionContext, QueryEngine.BATCH, "SELECT count() AS c FROM pg_catalog.pg_class()");
            final int classCount = Integer.parseInt(classCountOut.split("\n")[1].trim());
            Assert.assertTrue(classCount > 0);
            final StringSink expectedBatch = new StringSink();
            expectedBatch.put("ts\tv\trec\ts\n");
            for (int i = 1; i <= classCount; i++) {
                expectedBatch.put("2024-01-01T00:00:00.000000Z\t10\t\t").put(10.0 * i).put('\n');
            }
            for (int i = 1; i <= classCount; i++) {
                expectedBatch.put("2024-01-01T00:00:10.000000Z\t20\t\t").put(10.0 * classCount + 20.0 * i).put('\n');
            }
            for (int i = 1; i <= classCount; i++) {
                expectedBatch.put("2024-01-01T00:00:20.000000Z\t30\t\t").put(20.0 * classCount + 30.0 * i).put('\n');
            }
            assertBatch(qForcedMaster, expectedBatch.toString());

            // NIT #3 (Round-2 Medium #4): Unordered aggregate (sum/count) over a markout_horizon join must NOT drop
            // ORDER BY off on the offset slave, keeping Markout Horizon Join active!
            execute("CREATE TABLE off_t (off LONG)");
            execute("INSERT INTO off_t VALUES (10_000_000L), (0L)");
            final String qAggMarkout = """
                    SELECT count() AS cnt, sum(v) AS sv
                    FROM (
                        SELECT /*+ markout_horizon(l o) */ (l.ts + o.off)::TIMESTAMP AS hts, l.v
                        FROM left_t l
                        CROSS JOIN (SELECT off FROM off_t ORDER BY off) o
                        ORDER BY hts
                    )
                    """;
            assertBothEngines(qAggMarkout, """
                    cnt\tsv
                    6\t120
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, qAggMarkout), "Markout Horizon Join");
        }));
    }

    @Test
    public void testWindowTopNPartitionedLatestByPreservesOrderAndTimestamp() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE wt_ord (ts TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wt_ord VALUES
                        ('2024-01-01T00:00:01.000000Z', 'k1', 10),
                        ('2024-01-01T00:00:02.000000Z', 'k2', 20),
                        ('2024-01-01T00:00:03.000000Z', 'k1', 30),
                        ('2024-01-01T00:00:04.000000Z', 'k3', 40),
                        ('2024-01-01T00:00:05.000000Z', 'k2', 50)
                    """);

            // Projected row_number() OVER (PARTITION BY k ORDER BY ts DESC) = 1:
            // When an outer consumer requires timestamp or observes order, WindowTopN must not rewrite
            // a projected input into LatestByPlan (whose output order differs from the window sort order).
            final String projectedInner = """
                    SELECT ts, k, v * 2 AS v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) AS rn
                    FROM wt_ord
                    """;

            // 1. SAMPLE BY over projected rn = 1 (timestamp required).
            assertBothEngines(
                    "SELECT ts, sum(v) AS s FROM (SELECT ts, k, v FROM (" + projectedInner + ") WHERE rn = 1) SAMPLE BY 2s",
                    """
                            ts\ts
                            2024-01-01T00:00:02.000000Z\t60
                            2024-01-01T00:00:04.000000Z\t180
                            """
            );

            // 2. CREATE TABLE AS .. PARTITION BY DAY (designated timestamp must survive without explicit TIMESTAMP(ts)).
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE wt_ord_ctas AS (SELECT ts, k, v FROM (" + projectedInner + ") WHERE rn = 1) PARTITION BY DAY");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            assertBothEngines(
                    "SELECT ts, k, v FROM wt_ord_ctas",
                    """
                            ts\tk\tv
                            2024-01-01T00:00:03.000000Z\tk1\t60
                            2024-01-01T00:00:04.000000Z\tk3\t80
                            2024-01-01T00:00:05.000000Z\tk2\t100
                            """
            );

            // 3. LIMIT 1, first/last, and lag() OVER () observe input row order (ts ASC: k1@03, k3@04, k2@05).
            assertBothEngines(
                    "SELECT ts, k, v FROM (" + projectedInner + ") WHERE rn = 1 LIMIT 1",
                    """
                            ts\tk\tv
                            2024-01-01T00:00:03.000000Z\tk1\t60
                            """
            );
            assertBothEngines(
                    "SELECT first(k) AS fk, last(k) AS lk FROM (SELECT ts, k, v FROM (" + projectedInner + ") WHERE rn = 1)",
                    """
                            fk\tlk
                            k1\tk2
                            """
            );
            assertBothEngines(
                    "SELECT ts, k, lag(k) OVER () AS prev_k FROM (SELECT ts, k, v FROM (" + projectedInner + ") WHERE rn = 1)",
                    """
                            ts\tk\tprev_k
                            2024-01-01T00:00:03.000000Z\tk1\t
                            2024-01-01T00:00:04.000000Z\tk3\tk1
                            2024-01-01T00:00:05.000000Z\tk2\tk3
                            """
            );

            // 4. Direct scan without projection STILL uses Latest On when timestamp is required (zero perf regression).
            final String directSample = """
                    SELECT ts, sum(v) AS s FROM (
                        SELECT ts, k, v FROM (
                            SELECT ts, k, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) AS rn FROM wt_ord
                        ) WHERE rn = 1
                    ) SAMPLE BY 2s
                    """;
            assertBothEngines(directSample, """
                    ts\ts
                    2024-01-01T00:00:02.000000Z\t30
                    2024-01-01T00:00:04.000000Z\t90
                    """);
            TestUtils.assertContains(explain(QueryEngine.BATCH, directSample), "Latest By");
        }));
    }

    @Test
    public void testWalUpdateInvalidTimestampIntervalStillRaisesSqlException() throws Exception {
        withParanoia(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE wt_wal (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wt_wal VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            // Round-2 Blocking #1: client-side WAL UPDATE (scan.isSequencedUpdate() == true) must still run
            // AccessPathPlanning.planScan with filter.getPredicate() so invalid interval bounds throw SqlException!
            final String invalidUpdate = "UPDATE wt_wal SET v = 99 WHERE ts IN 'not-a-date'";
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    engine.execute(invalidUpdate, sqlExecutionContext);
                    Assert.fail("expected SqlException for invalid interval on " + queryEngine);
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid date");
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            }
        }));
    }

    private static void appendTimestampLine(StringSink sink, long tsUs, int x, long off, int label) {
        sink.putISODate(tsUs).put('\t').put(x).put('\t').put(off).put('\t').put(label).put('\n');
    }

    private static void assertBatch(String sql, String expected) throws Exception {
        TestUtils.assertEquals("BATCH: " + sql, expected, runSql(sqlExecutionContext, QueryEngine.BATCH, sql));
    }

    private static void assertBothEngines(String sql, String expected) throws Exception {
        TestUtils.assertEquals("LEGACY: " + sql, expected, runSql(sqlExecutionContext, QueryEngine.LEGACY, sql));
        TestUtils.assertEquals("BATCH: " + sql, expected, runSql(sqlExecutionContext, QueryEngine.BATCH, sql));
    }

    private static void assertLegacyRejectsWindowNulls(String sql) throws Exception {
        try {
            runSql(sqlExecutionContext, QueryEngine.LEGACY, sql);
            Assert.fail("expected LEGACY to reject explicit NULLS placement in window ORDER BY: " + sql);
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "'rows', 'range', 'groups', 'cumulative' or ')' expected");
        }
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private static int countSortOperations(String plan) {
        int count = 0;
        final String[] lines = plan.split("\n");
        for (String line : lines) {
            if (line.startsWith("|") && !line.contains("Partial Sort")) {
                final Matcher m = SORT_OP.matcher(line);
                if (m.find()) {
                    count++;
                }
            }
        }
        return count;
    }

    private static String explain(QueryEngine queryEngine, String sql) throws Exception {
        return explain(sqlExecutionContext, queryEngine, sql);
    }

    private static String explain(SqlExecutionContext ctx, QueryEngine queryEngine, String sql) throws Exception {
        return runSql(ctx, queryEngine, "EXPLAIN " + sql);
    }

    private static String runSql(SqlExecutionContext ctx, QueryEngine queryEngine, String sql) throws Exception {
        return runSql(ctx, queryEngine, sql, null);
    }

    private static String runSql(SqlExecutionContext ctx, QueryEngine queryEngine, String sql, @Nullable PlanAnalysis metrics) throws Exception {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(factory.getMetadata(), sink);
            try (
                    BatchMetrics ignored = metrics != null ? BatchMetrics.open(metrics) : null;
                    RecordCursor cursor = factory.getCursor(ctx)
            ) {
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                }
                final String firstPass = sink.toString();
                if (metrics == null) {
                    cursor.toTop();
                    sink.clear();
                    CursorPrinter.println(factory.getMetadata(), sink);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                    }
                    TestUtils.assertEquals("second pass mismatch (" + queryEngine + "): " + sql, firstPass, sink.toString());
                }
                return firstPass;
            }
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static void withParanoia(ThrowingRunnable body) throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            body.run();
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
