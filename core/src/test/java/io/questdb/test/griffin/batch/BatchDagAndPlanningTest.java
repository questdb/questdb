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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * DAG optimisation, delivery planning, and compile-time complexity regression tests (Test Gaps 6, 9, and 10).
 */
public class BatchDagAndPlanningTest extends AbstractCairoTest {

    /**
     * Gap 6 (C6): {@code SubplanSharing} interacting with {@code Decorrelation} ({@code SourceReadPlan} and
     * {@code DomainReadPlan}), scalar subqueries inside dropped duplicate candidates, narrowed {@code JoinPlan}s, and
     * {@code FilterPlan} with {@code LIMIT}.
     */
    @Test(timeout = 30_000)
    public void testSubplanSharingWithDecorrelationScalarsAndNarrowedJoins() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sales AS (SELECT (x % 10)::INT shop, (x % 5)::INT item, x::DOUBLE amount FROM long_sequence(500))", context);
            engine.execute("CREATE TABLE shops AS (SELECT x::INT shop, (x % 3)::INT region, (x * 10)::DOUBLE quota FROM long_sequence(10))", context);

            final String[] queries = {
                    // Correlated subquery (Decorrelation SourceReadPlan/DomainReadPlan) combined with shared GROUP BY CTE
                    """
                    WITH totals AS (SELECT shop, sum(amount) s FROM sales GROUP BY shop)
                    SELECT t.shop, t.s
                    FROM totals t
                    WHERE t.s > (SELECT avg(s2.amount) FROM sales s2 WHERE s2.shop = t.shop)
                    UNION ALL
                    SELECT shop, s FROM totals WHERE s > 0
                    ORDER BY 1, 2""",
                    // Duplicated correlated subqueries alongside shared aggregates
                    """
                    SELECT a.shop, a.s FROM (
                        SELECT s1.shop, sum(s1.amount) s FROM sales s1
                        WHERE s1.amount > (SELECT avg(s2.amount) FROM sales s2 WHERE s2.shop = s1.shop)
                        GROUP BY s1.shop
                    ) a
                    JOIN (
                        SELECT s1.shop, sum(s1.amount) s FROM sales s1
                        WHERE s1.amount > (SELECT avg(s2.amount) FROM sales s2 WHERE s2.shop = s1.shop)
                        GROUP BY s1.shop
                    ) b ON a.shop = b.shop
                    ORDER BY 1""",
                    // Scalar subqueries inside duplicate candidates where the duplicate copy is eliminated
                    """
                    WITH g AS (
                        SELECT shop, sum(amount) s FROM sales
                        WHERE amount > (SELECT min(quota) FROM shops)
                        GROUP BY shop
                        HAVING sum(amount) > (SELECT avg(quota) FROM shops)
                    )
                    SELECT a.shop, a.s, b.s s2 FROM g a JOIN g b ON a.shop = b.shop ORDER BY 1""",
                    // Narrowed JoinPlan inside subquery combined with scalar comparison and shared CTE
                    """
                    WITH totals AS (SELECT shop, sum(amount) s FROM sales GROUP BY shop)
                    SELECT q.shop, q.s
                    FROM (SELECT t.shop, t.s FROM totals t JOIN shops p ON t.shop = p.shop WHERE p.region = 1) q
                    WHERE q.s >= (SELECT min(s) FROM totals)
                    ORDER BY 1""",
                    // FilterPlan with LIMIT alongside shared CTE and scalar subquery
                    """
                    WITH totals AS (SELECT shop, sum(amount) s FROM sales GROUP BY shop)
                    SELECT shop, s FROM (SELECT shop, s FROM totals WHERE s > (SELECT avg(s) FROM totals) ORDER BY shop LIMIT 4)
                    UNION ALL
                    SELECT shop, s FROM (SELECT shop, s FROM totals WHERE s > 0 ORDER BY shop LIMIT 3)
                    ORDER BY 1, 2""",
            };
            // Compute exact expected results independently from sales (x=1..500) and shops (x=1..10).
            final double[] totalByShop = new double[10];
            final double[] avgByShop = new double[10];
            final double[] aboveAvgByShop = new double[10];
            final double[] aboveMinQuotaByShop = new double[10];
            for (int x = 1; x <= 500; x++) {
                final int shop = x % 10;
                totalByShop[shop] += x;
                if (x > 10) {
                    aboveMinQuotaByShop[shop] += x;
                }
            }
            double totalSumAll = 0;
            for (int s = 0; s < 10; s++) {
                avgByShop[s] = totalByShop[s] / 50.0;
                totalSumAll += totalByShop[s];
            }
            final double avgTotal = totalSumAll / 10.0;
            for (int x = 1; x <= 500; x++) {
                final int shop = x % 10;
                if (x > avgByShop[shop]) {
                    aboveAvgByShop[shop] += x;
                }
            }

            final StringSink exp0 = new StringSink();

            exp0.put("shop\ts\n");
            final StringSink exp1 = new StringSink();
            exp1.put("shop\ts\n");
            final StringSink exp2 = new StringSink();
            exp2.put("shop\ts\ts2\n");
            for (int s = 0; s < 10; s++) {
                exp0.put(s).put('\t').put(totalByShop[s]).put('\n');
                exp0.put(s).put('\t').put(totalByShop[s]).put('\n');
                exp1.put(s).put('\t').put(aboveAvgByShop[s]).put('\n');
                exp2.put(s).put('\t').put(aboveMinQuotaByShop[s]).put('\t').put(aboveMinQuotaByShop[s]).put('\n');
            }
            final StringSink exp3 = new StringSink();
            exp3.put("shop\ts\n");
            for (int s : new int[]{1, 4, 7}) {
                exp3.put(s).put('\t').put(totalByShop[s]).put('\n');
            }
            final StringSink exp4 = new StringSink();
            exp4.put("shop\ts\n");
            final int[] q5Shops = new int[7];
            int p = 0;
            for (int s = 0; s < 10 && p < 4; s++) {
                if (totalByShop[s] > avgTotal) {
                    q5Shops[p++] = s;
                }
            }
            for (int s = 0; s < 3; s++) {
                q5Shops[p++] = s;
            }
            Arrays.sort(q5Shops);
            for (int s : q5Shops) {
                exp4.put(s).put('\t').put(totalByShop[s]).put('\n');
            }
            final String[] expectedResults = {
                    exp0.toString(),
                    exp1.toString(),
                    exp2.toString(),
                    exp3.toString(),
                    exp4.toString(),
            };

            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final String expected = expectedResults[i];
                TestUtils.assertEquals(sql, expected, rows(compiler, context, sql));
                final String serialSql = "SELECT /*+ parallel(1) */ * FROM (" + sql + ")";
                TestUtils.assertEquals(serialSql, expected, rows(compiler, context, serialSql));
            }
        });
    }

    /**
     * Gap 9 (H1): {@code DeliveryPlanning} must follow {@code ReadPlan.getTarget()} to preserve row ordering when a
     * shared subplan is consumed first by an unordered consumer and second by an ordered consumer, AND must avoid
     * spurious {@code Ordered Gather} when a shared producer itself has {@code OutputOrder.NONE}.
     */
    @Test(timeout = 30_000)
    public void testDeliveryPlanningOrderPreservationAndAvoidsSpuriousOrderedGather() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 20)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x w FROM long_sequence(20))", context);

            // Precompute exact sums of v per key k (0..19) for t (x=1..20_000).
            final long[] sumByKey = new long[20];
            for (int x = 1; x <= 20_000; x++) {
                sumByKey[x % 20] += x;
            }

            // 1A) Genuinely shared ordered JoinPlan (t JOIN d -> OutputOrder.TOTAL) read FIRST by an unordered
            // aggregate (GROUP BY k with LONG sum) and SECOND by an ordered single-group aggregate (DOUBLE sum):
            // DeliveryPlanning follows ReadPlan.getTarget() and upgrades the producer across its fixpoint loop.
            final String orderedSecondSql = """
                    SELECT k, s FROM (SELECT t.k, sum(t.v) s FROM t JOIN d ON t.k = d.k GROUP BY t.k)
                    WHERE s > (SELECT sum(t.v / 7.0) * 0.01 FROM t JOIN d ON t.k = d.k)
                    ORDER BY k""";
            final String orderedPlan = rows(compiler, context, "EXPLAIN " + orderedSecondSql);
            TestUtils.assertContains("expected genuine subplan sharing:\n" + orderedPlan, orderedPlan, "Shared Result");
            TestUtils.assertContains("expected ordered morsel merge for second reader:\n" + orderedPlan,
                    orderedPlan, "merges the partial states of the morsels in scan order");
            final StringSink expectedOrderedSink = new StringSink();
            expectedOrderedSink.put("k\ts\n");
            for (int k = 1; k < 20; k++) {
                expectedOrderedSink.put(k).put('\t').put(sumByKey[k]).put('\n');
            }
            final String expectedOrdered = expectedOrderedSink.toString();
            TestUtils.assertEquals("serial", expectedOrdered,
                    rows(compiler, context, "SELECT /*+ parallel(1) */ * FROM (" + orderedSecondSql + ")"));
            for (boolean shareSmall : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setSmallDataShared(shareSmall);
                try {
                    TestUtils.assertEquals("shareSmall=" + shareSmall,
                            expectedOrdered, rows(compiler, context, orderedSecondSql));
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }

            // 1B) Decorrelated SourceReadPlan over an ordered JoinPlan (t JOIN d -> OutputOrder.TOTAL) shared between
            // the unordered lateral domain and an ordered outer consumer must emit both Shared Result and Ordered Gather.
            final String orderedSourceReadSql = """
                    SELECT g.ts, g.k, g.v, l.c, row_number() OVER () r
                    FROM (SELECT t.ts, t.k, t.v FROM t JOIN d ON t.k = d.k WHERE t.v <= 200) g
                    JOIN LATERAL (SELECT count() c FROM d WHERE d.k <= g.k) l ON true""";
            final String sourceReadPlan = rows(compiler, context, "EXPLAIN " + orderedSourceReadSql);
            TestUtils.assertContains("expected genuine subplan sharing:\n" + sourceReadPlan, sourceReadPlan, "Shared Result");
            TestUtils.assertContains("expected Ordered Gather for ordered shared consumer:\n" + sourceReadPlan,
                    sourceReadPlan, "Ordered Gather");
            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final StringSink expectedSourceReadSink = new StringSink();
            expectedSourceReadSink.put("ts\tk\tv\tc\tr\n");
            long rowNum = 0;
            for (int x = 1; x <= 200; x++) {
                final int k = x % 20;
                if (k == 0) {
                    continue;
                }
                rowNum++;
                MicrosTimestampDriver.INSTANCE.append(expectedSourceReadSink, baseTs + (x - 1L) * 1_000_000L);
                expectedSourceReadSink.put('\t').put(k).put('\t').put(x).put('\t').put(k).put('\t').put(rowNum).put('\n');
            }
            final String expectedSourceRead = expectedSourceReadSink.toString();
            for (boolean shareSmall : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setSmallDataShared(shareSmall);
                try {
                    TestUtils.assertEquals("sourceRead shareSmall=" + shareSmall,
                            expectedSourceRead, rows(compiler, context, orderedSourceReadSql));
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }

            // 2) Shared unordered HashGroupBy read by two consumers:
            // OutputOrder.NONE must propagate across ReadPlan so EXPLAIN uses Gather, NOT Ordered Gather.
            final String unorderedSharedSql = """
                    WITH g AS (SELECT k, sum(v) s FROM t GROUP BY k)
                    SELECT a.k, a.s, b.s s2 FROM g a JOIN g b ON a.k = b.k""";
            final String plan = rows(compiler, context, "EXPLAIN " + unorderedSharedSql);
            Assert.assertFalse("spurious Ordered Gather for unordered shared GROUP BY:\n" + plan,
                    plan.contains("Ordered Gather"));
            TestUtils.assertContains(plan, "| Gather");
            final StringSink expectedUnordered = new StringSink();
            expectedUnordered.put("k\ts\ts2\n");
            for (int k = 0; k < 20; k++) {
                expectedUnordered.put(k).put('\t').put(sumByKey[k]).put('\t').put(sumByKey[k]).put('\n');
            }
            TestUtils.assertEquals(
                    sortedLines(expectedUnordered.toString()),
                    sortedLines(rows(compiler, context, unorderedSharedSql))
            );
            // Also verify UNION ALL over unordered shared GROUP BY avoids Ordered Gather
            final String unionSharedSql = """
                    WITH g AS (SELECT k, sum(v) s FROM t GROUP BY k)
                    SELECT k, s FROM g
                    UNION ALL
                    SELECT k, s + 1 FROM g""";
            final String unionPlan = rows(compiler, context, "EXPLAIN " + unionSharedSql);
            Assert.assertFalse("spurious Ordered Gather for union over unordered shared GROUP BY:\n" + unionPlan,
                    unionPlan.contains("Ordered Gather"));
            final StringSink expectedUnion = new StringSink();
            expectedUnion.put("k\ts\n");
            for (int k = 0; k < 20; k++) {
                expectedUnion.put(k).put('\t').put(sumByKey[k]).put('\n');
                expectedUnion.put(k).put('\t').put(sumByKey[k] + 1).put('\n');
            }
            TestUtils.assertEquals(
                    sortedLines(expectedUnion.toString()),
                    sortedLines(rows(compiler, context, unionSharedSql))
            );
        });
    }

    /**
     * Gap 10 (H2): A deep 26-level alternating {@code JoinPlan} / {@code UNION ALL} tree must compile in linear time
     * (without {@code O(2^D)} blowup in {@code JoinStepRules.hasObservedDrivingPlan()}) and return exact results.
     */
    @Test(timeout = 30_000)
    public void testDeepAlternatingJoinAndUnionAllCompilesLinearly() throws Exception {
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE tiny AS (SELECT x::INT k, x v FROM long_sequence(2))", context);
            // Build a 26-level alternating JoinPlan / UNION ALL subquery tree (linear in SQL text size,
            // deep in JoinPlan/SetOperationPlan DAG depth so unmemoized recursion would be O(2^26)).
            String expr = "SELECT k, v FROM tiny WHERE k = 1";
            for (int i = 1; i <= 26; i++) {
                if ((i & 1) == 1) {
                    expr = "SELECT a.k, a.v FROM (" + expr + ") a JOIN tiny b ON a.k = b.k";
                } else {
                    expr = "SELECT k, v FROM (" + expr + ") UNION ALL SELECT k, v FROM tiny WHERE k < 0";
                }
            }
            final String query = expr + " ORDER BY k";
            final String actual = rows(compiler, context, query);
            TestUtils.assertEquals("k\tv\n1\t1\n", actual);
        });
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-dag-plan", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, test::run, configuration, LOG);
        });
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String sortedLines(String output) {
        final String[] lines = output.split("\n");
        if (lines.length <= 2) {
            return output;
        }
        Arrays.sort(lines, 1, lines.length);
        final StringSink sink = new StringSink();
        for (String line : lines) {
            sink.put(line).put('\n');
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
