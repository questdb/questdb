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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ParallelFree;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Targeted regression tests for Round-2 pure-Java fixes across the batch scheduler,
 * expression filters/lowering, time-series operators, and hash-join planning/execution.
 */
public class BatchRound2SchedExprTimeTest extends AbstractBatchEngineTest {

    @Test(timeout = 120_000)
    public void testAdaptiveWindowStreamedBranchUnderMemoryLimit() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE w AS (
                        SELECT x::INT id, (x % 7)::DOUBLE v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT id, avg(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a FROM w";
            final StringSink expected = new StringSink();
            expected.put("id\ta\n");
            long runningSum = 0;
            for (int x = 1; x <= 8_000; x++) {
                runningSum += x % 7;
                expected.put(x).put('\t').put(runningSum / (double) x).put('\n');
            }

            // Unlimited: runs adaptive stored/streamed path cleanly
            TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));

            // Tight memory limit: forces AdaptiveWindowInput StreamedBranch (which emits from BufferPool, not native pages)
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            try {
                TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Sparse filtered rows fed into a window function exercise WindowCopier sparse-column densification
            final String sparseWindowSql = """
                    SELECT id,
                           sum(v) OVER (ORDER BY ts ROWS BETWEEN 8 PRECEDING AND CURRENT ROW) s,
                           avg(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a
                    FROM w
                    WHERE id % 13 = 0""";
            final StringSink expectedSparse = new StringSink();
            expectedSparse.put("id\ts\ta\n");
            final int[] sparseVals = new int[8_000 / 13];
            int sparseCount = 0;
            long sparseTotal = 0;
            for (int x = 13; x <= 8_000; x += 13) {
                final int v = x % 7;
                sparseVals[sparseCount] = v;
                sparseTotal += v;
                long winSum = 0;
                for (int j = Math.max(0, sparseCount - 8); j <= sparseCount; j++) {
                    winSum += sparseVals[j];
                }
                sparseCount++;
                expectedSparse.put(x).put('\t').put((double) winSum).put('\t').put(sparseTotal / (double) sparseCount).put('\n');
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try {
                TestUtils.assertEquals(expectedSparse, printRows(compiler, context, sparseWindowSql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testAlwaysEmptyFilterWithNonDeferrablePredicatesAndBindValidation() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE logs AS (
                        SELECT x id,
                               CASE x % 3 WHEN 0 THEN 'INFO' WHEN 1 THEN 'WARN' ELSE 'ERROR' END::SYMBOL level,
                               ('service:timeout:' || x)::VARCHAR msg,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE metrics AS (
                        SELECT x mid, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final StringSink expectedAsofMetricsEmpty = new StringSink();
            expectedAsofMetricsEmpty.put("mid\tid\n");
            for (int x = 1; x <= 5_000; x++) {
                expectedAsofMetricsEmpty.put(x).put("\tnull\n");
            }
            final String[][] emptyCases = {
                    {"SELECT ts, count() c FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%' SAMPLE BY 1h", "ts\tc\n"},
                    {"SELECT ts, count() c FROM logs WHERE level = 'FATAL' AND msg ILIKE '%TIMEOUT%' SAMPLE BY 1h", "ts\tc\n"},
                    {"SELECT ts, count() c FROM logs WHERE level = 'FATAL' AND split_part(msg, ':', 2) = 'timeout' SAMPLE BY 1h", "ts\tc\n"},
                    {"SELECT level, count() c FROM logs WHERE level IN ('FATAL', 'PANIC') AND msg LIKE '%timeout%' GROUP BY level", "level\tc\n"},
                    {"SELECT id, msg FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%' ORDER BY ts DESC LIMIT 10", "id\tmsg\n"},
                    {"SELECT count() c FROM (SELECT id FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%' UNION ALL SELECT id FROM logs WHERE id <= 5)", "c\n5\n"},
                    {"SELECT l.id, m.mid FROM (SELECT * FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%') l ASOF JOIN metrics m", "id\tmid\n"},
                    {"SELECT m.mid, l.id FROM metrics m ASOF JOIN (SELECT * FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%') l", expectedAsofMetricsEmpty.toString()},
                    {"SELECT id, count() OVER (PARTITION BY level ORDER BY ts) c FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%'", "id\tc\n"}
            };
            for (String[] tc : emptyCases) {
                final String sql = tc[0];
                final String expectedOut = tc[1];
                TestUtils.assertEquals(sql, expectedOut, printRows(compiler, context, sql, QueryEngine.BATCH));
                final String serialSql = sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
                TestUtils.assertEquals(serialSql, expectedOut, printRows(compiler, context, serialSql, QueryEngine.BATCH));
            }

            // Cached factory reuse: starts always-empty (0 rows), survives toTop(), then returns rows after INSERT adds 'FATAL'
            final String cachedSql = "SELECT id, msg FROM logs WHERE level = 'FATAL' AND msg LIKE '%timeout%' ORDER BY ts";
            final QueryEngine prevEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(cachedSql, context).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertFalse(cursor.hasNext());
                        cursor.toTop();
                        Assert.assertFalse(cursor.hasNext());
                    }
                    engine.execute("INSERT INTO logs VALUES (99999, 'FATAL', 'db:timeout:oom', '2024-01-02T00:00:00.000000Z')", context);
                    final String expectedAfterInsert = "id\tmsg\n99999\tdb:timeout:oom\n";
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        cursor.toTop();
                        final StringSink secondPass = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), secondPass);
                        TestUtils.assertEquals(expectedAfterInsert, actual);
                        TestUtils.assertEquals(expectedAfterInsert, secondPass);
                    }
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }

            // Open-time bind validation must still throw even when a sibling symbol equality is always-empty
            final BindVariableServiceImpl binds = new BindVariableServiceImpl(engine.getConfiguration());
            final SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 4);
            bindCtx.with(context.getSecurityContext(), binds, null, -1, null);
            binds.clear();
            binds.setStr(0, "not_a_number");
            bindCtx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile("SELECT id FROM logs WHERE level = 'NEVER_EXISTS' AND id IN ($1, 5)", bindCtx).getRecordCursorFactory()) {
                try (RecordCursor c = f.getCursor(bindCtx)) {
                    while (c.hasNext()) {
                        // consume
                    }
                    Assert.fail("expected invalid bind conversion error in BATCH");
                } catch (CairoException | SqlException expected) {
                    Assert.assertNotNull(expected.getMessage());
                }
            } catch (CairoException | SqlException expected) {
                Assert.assertNotNull(expected.getMessage());
            }

            // Unbound bind variable on non-deferrable predicate must still throw when cleared before execution
            binds.clear();
            binds.setStr(0, "%timeout%");
            bindCtx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile("SELECT id FROM logs WHERE level = 'NEVER_EXISTS' AND msg LIKE $1", bindCtx).getRecordCursorFactory()) {
                binds.clear();
                try (RecordCursor c = f.getCursor(bindCtx)) {
                    while (c.hasNext()) {
                        // consume
                    }
                    Assert.fail("expected error for unbound bind variable");
                }
            } catch (CairoException | SqlException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "undefined bind variable");
            }
        });
    }

    @Test(timeout = 120_000)
    public void testAsofAndLtOverSingleStreamAndBriefLimitRightSubqueries() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE l AS (
                        SELECT x id, (x % 8)::INT k, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE r AS (
                        SELECT x id, (x % 8)::INT k, (x * 10)::LONG px, (x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Single-stream ordered right plans (non-brief LIMIT or WindowPlan) stay on ORDERED_BUILD
            // and decide adaptively at open time in AdaptiveAsofSource using actual row bounds.
            final String[][] sweptCases = {
                    {"sum(r.px) s", "(SELECT ts, k, px FROM r LIMIT 10_000)", " ON (k)", "10000", "false"},
                    {"sum(r.px) s, sum(r.rn) rn", "(SELECT ts, k, px, row_number() OVER (ORDER BY ts) rn FROM r)", " ON (k)", "12000", "true"}
            };
            for (String[] sweptCase : sweptCases) {
                final long rightLimit = Long.parseLong(sweptCase[3]);
                final boolean includeRn = Boolean.parseBoolean(sweptCase[4]);
                for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                    final boolean isLt = joinKind.equals("LT JOIN");
                    final String sql = "SELECT count() c, " + sweptCase[0] + " FROM l " + joinKind + " " + sweptCase[1] + " r" + sweptCase[2];
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql + "\n" + plan, plan, isLt ? "Lt Join" : "Asof Join");
                    TestUtils.assertContains(sql + "\n" + plan, plan, "Ordered Build");
                    TestUtils.assertNotContains(sql + "\n" + plan, plan, "Join Sweep");
                    TestUtils.assertEquals(sql, expectedAsofLtSweep(rightLimit, isLt, includeRn), printRows(compiler, context, sql, QueryEngine.BATCH));
                }
            }

            // Brief constant LIMIT on the right side (<= 2,048 rows) keeps parallel Ordered Build over the large left side
            final String briefRightSql = "SELECT count() c, sum(r.px) s FROM l ASOF JOIN (SELECT ts, k, px FROM r LIMIT 100) r ON (k)";
            final String briefRightPlan = explainBatch(compiler, context, briefRightSql);
            TestUtils.assertContains(briefRightPlan, "Ordered Build");
            TestUtils.assertNotContains(briefRightPlan, "Join Sweep");
            TestUtils.assertEquals(briefRightSql, expectedAsofLtSweep(100, false, false), printRows(compiler, context, briefRightSql, QueryEngine.BATCH));

            // Outer brief LIMIT still reports the small-LIMIT note
            final String outerBriefSql = "SELECT l.id, r.px FROM l ASOF JOIN (SELECT ts, k, max(px) px FROM r SAMPLE BY 2s) r ON (k) LIMIT 5";
            final String outerBriefPlan = explainBatch(compiler, context, outerBriefSql);
            TestUtils.assertContains(outerBriefPlan, "Asof Join Sweep");
            TestUtils.assertContains(outerBriefPlan, "streams rows for a small LIMIT");
            TestUtils.assertEquals(outerBriefSql, """
                    id\tpx
                    1\t10
                    2\t20
                    3\t30
                    4\t40
                    5\t50
                    """, printRows(compiler, context, outerBriefSql, QueryEngine.BATCH));
        });
    }

    @Test(timeout = 120_000)
    public void testBackwardSymbolFilterLatestOnAndSingleDriverGroupFusion() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE trades AS (
                        SELECT x id,
                               ('SYM_' || (x % 16))::SYMBOL sym,
                               (x * 1.25)::DOUBLE px,
                               (x % 100)::LONG qty,
                               timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Independent Java reference expectations for trades queries
            final StringSink expSym3Desc = new StringSink();
            expSym3Desc.put("id\tsym\tpx\n");
            final StringSink expSym3DescLim10 = new StringSink();
            expSym3DescLim10.put("id\tsym\tpx\n");
            int sym3Count = 0;
            for (long x = 9_987; x >= 3; x -= 16) {
                expSym3Desc.put(x).put("\tSYM_3\t").put(x * 1.25).put('\n');
                if (sym3Count < 10) {
                    expSym3DescLim10.put(x).put("\tSYM_3\t").put(x * 1.25).put('\n');
                    sym3Count++;
                }
            }
            final long baseTs2024 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expLatestSym5 = new StringSink();
            expLatestSym5.put("id\tsym\tpx\tqty\tts\n");
            expLatestSym5.put(9_989L).put("\tSYM_5\t").put(9_989 * 1.25).put('\t').put(89L).put('\t');
            MicrosTimestampDriver.INSTANCE.append(expLatestSym5, baseTs2024 + 9_988L * 1_000_000L);
            expLatestSym5.put('\n');

            long evenQtyGt50Sum = 0;
            final Map<String, Long> evenQtyGt50BySym = new TreeMap<>();
            final Map<String, Long> evenQtyBySym = new TreeMap<>();
            double evenPxSum = 0.0;
            for (long x = 2; x <= 10_000; x += 2) {
                final String sym = "SYM_" + (x % 16);
                final long qty = x % 100;
                final long add = qty > 50 ? qty : 0;
                evenQtyGt50Sum += add;
                evenQtyGt50BySym.merge(sym, add, Long::sum);
                evenQtyBySym.merge(sym, qty, Long::sum);
                evenPxSum += x * 1.25;
            }
            final StringSink expEvenQtyGt50BySym = new StringSink();
            expEvenQtyGt50BySym.put("sym\ts\n");
            for (Map.Entry<String, Long> e : evenQtyGt50BySym.entrySet()) {
                expEvenQtyGt50BySym.put(e.getKey()).put('\t').put(e.getValue()).put('\n');
            }
            final StringSink expEvenPxSum = new StringSink();
            expEvenPxSum.put("s\tc\n").put(evenPxSum).put("\t5000\n");

            final List<Map.Entry<String, Long>> top3Entries = new ArrayList<>(evenQtyBySym.entrySet());
            top3Entries.sort((a, b) -> {
                int cmp = Long.compare(b.getValue(), a.getValue());
                return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
            });
            final StringSink expTop3 = new StringSink();
            expTop3.put("sym\ts\n");
            for (int i = 0; i < 3; i++) {
                expTop3.put(top3Entries.get(i).getKey()).put('\t').put(top3Entries.get(i).getValue()).put('\n');
            }

            // Backward symbol equality: unbounded (native path), bounded LIMIT (direct scan path), and LATEST ON
            final String[][] cases = {
                    {"SELECT id, sym, px FROM trades WHERE sym = 'SYM_3' ORDER BY ts DESC", expSym3Desc.toString()},
                    {"SELECT id, sym, px FROM trades WHERE sym = 'SYM_3' ORDER BY ts DESC LIMIT 10", expSym3DescLim10.toString()},
                    {"SELECT id, sym, px FROM trades WHERE sym = 'ABSENT' ORDER BY ts DESC LIMIT 10", "id\tsym\tpx\n"},
                    {"SELECT * FROM trades WHERE sym = 'SYM_5' LATEST ON ts PARTITION BY sym", expLatestSym5.toString()},
                    {"SELECT /*+ parallel(1) */ id, sym, px FROM trades WHERE sym = 'SYM_3' ORDER BY ts DESC", expSym3Desc.toString()},
                    {"SELECT /*+ parallel(1) */ id, sym, px FROM trades WHERE sym = 'SYM_3' ORDER BY ts DESC LIMIT 10", expSym3DescLim10.toString()},
                    {"SELECT /*+ parallel(1) */ * FROM trades WHERE sym = 'SYM_5' LATEST ON ts PARTITION BY sym", expLatestSym5.toString()},
                    // Single-driver filter + projection + aggregate fusion (non-morsel-ordered LONG sum and morsel-ordered DOUBLE sum)
                    {"SELECT /*+ parallel(1) */ sum(CASE WHEN qty > 50 THEN qty ELSE 0 END) s, count() c FROM trades WHERE id % 2 = 0", "s\tc\n" + evenQtyGt50Sum + "\t5000\n"},
                    {"SELECT /*+ parallel(1) */ sym, sum(CASE WHEN qty > 50 THEN qty ELSE 0 END) s FROM trades WHERE id % 2 = 0 GROUP BY sym ORDER BY sym", expEvenQtyGt50BySym.toString()},
                    {"SELECT /*+ parallel(1) */ sum(px) s, count() c FROM trades WHERE id % 2 = 0", expEvenPxSum.toString()}
            };
            for (String[] tc : cases) {
                TestUtils.assertEquals(tc[0], tc[1], printRows(compiler, context, tc[0], QueryEngine.BATCH));
            }

            // Single-driver morsel-ordered DOUBLE sum must not annotate partial-group merge
            final String singleDoublePlan = explainBatch(compiler, context, "SELECT /*+ parallel(1) */ sum(px) s FROM trades WHERE id % 2 = 0");
            TestUtils.assertNotContains(singleDoublePlan, "merges partial groups");
            TestUtils.assertNotContains(singleDoublePlan, "merges the partial states of the morsels in scan order");

            // Single-driver countedGroups and fusedGroups under a 4-worker pool must not emit multi-driver merge notes
            final String singleCountedGroupsSql = "SELECT /*+ parallel(1) */ count() c FROM (SELECT sym FROM trades WHERE id % 2 = 0 GROUP BY sym)";
            final String singleCountedGroupsPlan = explainBatch(compiler, context, singleCountedGroupsSql);
            TestUtils.assertNotContains(singleCountedGroupsPlan, "counts merged groups");
            TestUtils.assertEquals(singleCountedGroupsSql, "c\n8\n", printRows(compiler, context, singleCountedGroupsSql, QueryEngine.BATCH));

            final String singleFusedTopNSql = "SELECT /*+ parallel(1) */ sym, sum(qty) s FROM trades WHERE id % 2 = 0 GROUP BY sym ORDER BY s DESC, sym ASC LIMIT 3";
            final String singleFusedTopNPlan = explainBatch(compiler, context, singleFusedTopNSql);
            TestUtils.assertNotContains(singleFusedTopNPlan, "merges partial groups");
            TestUtils.assertEquals(singleFusedTopNSql, expTop3, printRows(compiler, context, singleFusedTopNSql, QueryEngine.BATCH));
        });
    }

    @Test(timeout = 120_000)
    public void testCachedPlanFlipsBuildSideOnParallelDriversAfterGrowth() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a (k LONG, v LONG, pad VARCHAR)", context);
            engine.execute("CREATE TABLE b (k LONG, v LONG)", context);
            engine.execute("INSERT INTO a SELECT x, x, rpad('p', 128, 'x') FROM long_sequence(10)", context);
            engine.execute("INSERT INTO b SELECT x, x FROM long_sequence(40_000)", context);

            final String sql = "SELECT count() c, sum(a.v + b.v) s FROM a JOIN b ON a.k = b.k";
            // Before growth: 10 matching keys k=1..10 -> sum(x + x) = 110.
            final String expectedBefore = "c\ts\n10\t110\n";

            final QueryEngine prevEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Run 1: a (10 rows) is smaller than b (40,000 rows)
                    final StringSink actualBefore = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actualBefore);
                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals(expectedBefore, actualBefore);
                        TestUtils.assertEquals(expectedBefore, pass2);
                    }

                    // Grow a far past b (200,000 wide rows ~30+ MiB vs 40,000 narrow rows ~2 MiB in b)
                    engine.execute("INSERT INTO a SELECT (x % 40_000) + 1, x, rpad('p', 128, 'x') FROM long_sequence(200_000)", context);
                    // After growth: 200_010 matches; sum(a.v) = 55 + 200000*200001/2 = 20_000_100_055;
                    // sum(b.v) = 55 + 5 * (40000*40001/2) = 4_000_100_055; total = 24_000_200_110.
                    final String expectedAfter = "c\ts\n200010\t24000200110\n";

                    // Re-execute the SAME compiled factory on 4 drivers under an 8 MiB memory limit:
                    // building grown 'a' (200k wide rows) would OOM; flipping dynamically to build 'b' (40k narrow rows) succeeds.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        final StringSink actualAfter = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actualAfter);
                            cursor.toTop();
                            final StringSink pass2 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                            TestUtils.assertEquals(expectedAfter, actualAfter);
                            TestUtils.assertEquals(expectedAfter, pass2);
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // Tight memory limit that triggers OOM during JoinSides must fail cleanly without leaking and leave factory reusable
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 10);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                // consume
                            }
                            Assert.fail("expected OOM under 64 KiB limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    assertCursorMatches(factory, context, expectedAfter, "post-oom cached factory reuse");
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }

            // Also verify INNER JOIN with runtime_filter and LIMIT still keeps parallel build and produces valid rows
            TestUtils.assertEquals("c\ts\n200010\t24000200110\n",
                    printRows(compiler, context, "SELECT /*+ runtime_filter */ count() c, sum(a.v + b.v) s FROM a JOIN b ON a.k = b.k", QueryEngine.BATCH));
            final String limitOut = printRows(compiler, context, "SELECT a.k, b.v FROM a JOIN b ON a.k = b.k LIMIT 20", QueryEngine.BATCH);
            final String[] limitLines = limitOut.split("\n");
            Assert.assertEquals("k\tv", limitLines[0]);
            Assert.assertEquals(21, limitLines.length);
            for (int i = 1; i < limitLines.length; i++) {
                final String[] cols = limitLines[i].split("\t");
                Assert.assertEquals(2, cols.length);
                final long k = Long.parseLong(cols[0]);
                final long v = Long.parseLong(cols[1]);
                Assert.assertTrue("key out of range: " + k, k >= 1 && k <= 40_000);
                Assert.assertEquals("join condition a.k = b.k (= b.v) must hold", k, v);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testCaseWhenSymbolDirectLookupAndEdgeCases() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE sym_t AS (
                        SELECT x id,
                               CASE x % 6
                                   WHEN 0 THEN NULL
                                   WHEN 1 THEN ''
                                   WHEN 2 THEN 'alpha'
                                   WHEN 3 THEN 'beta'
                                   WHEN 4 THEN 'gamma_utf8_\u00e9\u2603'
                                   ELSE 'delta_long_symbol_name_for_lookup_table_test'
                               END::SYMBOL s,
                               (x % 5)::FLOAT f,
                               (x % 7)::INT i
                        FROM long_sequence(5_000)
                    )""", context);

            long s0 = 0, s1 = 0, s2 = 0, s3 = 0, s4 = 0, s5 = 0;
            for (int x = 1; x <= 5_000; x++) {
                final int m6 = x % 6;
                final int m5 = x % 5;
                final int m7 = x % 7;
                s0 += m6 == 2 ? 10 : m6 == 3 ? 20 : 1;
                s1 += m6 == 2 ? 10 : m6 == 3 ? 20 : m6 == 1 ? 30 : m6 == 4 ? 40 : -1;
                s2 += m6 == 5 ? 7 : 0;
                s3 += m5 == 1 ? 10 : m5 == 2 ? 20 : 0;
                s4 += m6 == 2 ? 1 : m7 == 3 ? 2 : 0;
                s5 += m6 == 2 ? 10 : m6 == 3 ? 20 : 0;
            }
            final String[][] cases = {
                    {"SELECT count() c, sum(CASE s WHEN 'alpha' THEN 10 WHEN 'beta' THEN 20 WHEN 'absent' THEN 99 ELSE 1 END) v FROM sym_t", "c\tv\n5000\t" + s0 + "\n"},
                    {"SELECT count() c, sum(CASE WHEN s = 'alpha' THEN 10 WHEN s = 'beta' THEN 20 WHEN s = '' THEN 30 WHEN s = 'gamma_utf8_\u00e9\u2603' THEN 40 ELSE -1 END) v FROM sym_t", "c\tv\n5000\t" + s1 + "\n"},
                    {"SELECT count() c, sum(CASE WHEN s = 'delta_long_symbol_name_for_lookup_table_test' THEN 7 WHEN s = 'missing' THEN 3 ELSE 0 END) v FROM sym_t", "c\tv\n5000\t" + s2 + "\n"},
                    {"SELECT count() c, sum(CASE f WHEN 1.0::FLOAT THEN 10 WHEN 2.0::FLOAT THEN 20 ELSE 0 END) v FROM sym_t", "c\tv\n5000\t" + s3 + "\n"},
                    {"SELECT count() c, sum(CASE WHEN s = 'alpha' THEN 1 WHEN i = 3 THEN 2 ELSE 0 END) v FROM sym_t", "c\tv\n5000\t" + s4 + "\n"},
                    {"SELECT count() c, sum(CASE upper(s) WHEN 'ALPHA' THEN 10 WHEN 'BETA' THEN 20 ELSE 0 END) v FROM sym_t", "c\tv\n5000\t" + s5 + "\n"}
            };
            for (String[] tc : cases) {
                TestUtils.assertEquals(tc[0], tc[1], printRows(compiler, context, tc[0], QueryEngine.BATCH));
                final String serialSql = tc[0].replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
                TestUtils.assertEquals(serialSql, tc[1], printRows(compiler, context, serialSql, QueryEngine.BATCH));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testDirectKeySetSemiScanSkipsRedundantDynamicFilter() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE fact AS (
                        SELECT x id, (x % 200)::INT k, (x % 10)::INT p, timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE dk AS (
                        SELECT x::INT k, (x % 100)::INT p
                        FROM long_sequence(200)
                    )""", context);

            // Independent Java reference: dk keys with p < 50 are k in [1..49] U [100..149] U {200}.
            long directCnt = 0, directSum = 0, filtCnt = 0, filtSum = 0;
            for (long x = 1; x <= 10_000; x++) {
                final int k = (int) (x % 200);
                if ((k >= 1 && k <= 49) || (k >= 100 && k <= 149)) {
                    directCnt++;
                    directSum += x;
                    if (x % 10 < 5) {
                        filtCnt++;
                        filtSum += x;
                    }
                }
            }
            final String expectedDirect = "c\ts\n" + directCnt + "\t" + directSum + "\n";
            final String expectedFiltered = "c\ts\n" + filtCnt + "\t" + filtSum + "\n";

            // Native scan with no residual feeding a direct KeySet SEMI join skips redundant Level-3 dynamic filter
            final String directSemi = "SELECT /*+ runtime_filter */ count() c, sum(f.id) s FROM fact f WHERE EXISTS (SELECT 1 FROM dk d WHERE d.k = f.k AND d.p < 50)";
            final String directPlan = explainBatch(compiler, context, directSemi);
            TestUtils.assertNotContains(directPlan, "dynamic filter");
            TestUtils.assertEquals(expectedDirect, printRows(compiler, context, directSemi, QueryEngine.BATCH));

            // Native scan WITH a residual predicate keeps dynamic filter active
            final String filteredSemi = "SELECT /*+ runtime_filter */ count() c, sum(f.id) s FROM fact f WHERE f.p < 5 AND EXISTS (SELECT 1 FROM dk d WHERE d.k = f.k AND d.p < 50)";
            final String filteredPlan = explainBatch(compiler, context, filteredSemi);
            TestUtils.assertContains(filteredPlan, "dynamic filter");
            TestUtils.assertEquals(expectedFiltered, printRows(compiler, context, filteredSemi, QueryEngine.BATCH));

            // Parquet partition keeps Parquet pruning/dynamic filter active even without residual
            engine.execute("ALTER TABLE fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            final String parquetPlan = explainBatch(compiler, context, directSemi);
            TestUtils.assertContains(parquetPlan, "dynamic filter");
            TestUtils.assertEquals(expectedDirect, printRows(compiler, context, directSemi, QueryEngine.BATCH));
        });
    }

    @Test(timeout = 120_000)
    public void testHorizonAndWindowJoinParallelBelowMinMorselRows() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE few AS (
                        SELECT x id, ('s' || (x % 10))::SYMBOL s10, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT x id, ('s' || (x % 10))::SYMBOL s10, (x % 100)::DOUBLE px, timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE one_row AS (
                        SELECT 1::LONG id, 's1'::SYMBOL s10, '2024-01-01T00:05:00.000000Z'::TIMESTAMP ts
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Independent Java reference for HORIZON JOIN and WINDOW JOIN over few/q and one_row/q.
            final int[] offsetsSec = {-10, 0, 10, 20, 30, 60};
            long totalHorizonPx = 0;
            final StringSink expectedHorizonByOff = new StringSink();
            expectedHorizonByOff.put("offset\tc\ts\n");
            for (int off : offsetsSec) {
                long offPx = 0;
                for (long x = 1; x <= 4_000; x++) {
                    final long t = (x - 1) * 60L + off;
                    if (t >= 0) {
                        final long maxY = Math.min(t / 10L + 1L, 25_000L);
                        final long k = x % 10;
                        final long rem = ((maxY % 10) - k + 10) % 10;
                        final long y = maxY - rem;
                        if (y >= 1) {
                            offPx += y % 100;
                        }
                    }
                }
                totalHorizonPx += offPx;
                expectedHorizonByOff.put(off * 1_000_000L).put("\t4000\t").put((double) offPx).put('\n');
            }
            final StringSink expectedHorizonAll = new StringSink();
            expectedHorizonAll.put("c\ts\n").put(4_000L * offsetsSec.length).put('\t').put((double) totalHorizonPx).put('\n');

            long winTotalPx = 0;
            for (long x = 1; x <= 4_000; x++) {
                final long tl = (x - 1) * 60L;
                final long loT = tl - 60L;
                final long k = x % 10;
                final long yLo = loT <= 0 ? 1L : loT / 10L + 1L;
                final long yHi = Math.min(25_000L, tl / 10L + 1L);
                boolean hasAtLo = false;
                for (long y = yLo; y <= yHi; y++) {
                    if (y % 10 == k) {
                        winTotalPx += y % 100;
                        if ((y - 1) * 10L == loT) {
                            hasAtLo = true;
                        }
                    }
                }
                if (!hasAtLo && loT > 0) {
                    final long maxPrevY = Math.min(25_000L, (loT - 1L) / 10L + 1L);
                    final long rem = ((maxPrevY % 10) - k + 10) % 10;
                    final long py = maxPrevY - rem;
                    if (py >= 1) {
                        winTotalPx += py % 100;
                    }
                }
            }
            final StringSink expectedWinAll = new StringSink();
            expectedWinAll.put("c\ts\n4000\t").put((double) winTotalPx).put('\n');

            long oneRowHorizonPx = 0;
            for (int off = -3_600; off <= 3_600; off++) {
                final long t = 300L + off;
                if (t >= 0) {
                    final long maxY = Math.min(t / 10L + 1L, 25_000L);
                    final long rem = ((maxY % 10) - 1 + 10) % 10;
                    final long y = maxY - rem;
                    if (y >= 1) {
                        oneRowHorizonPx += y % 100;
                    }
                }
            }
            final StringSink expectedOneRowHorizon = new StringSink();
            expectedOneRowHorizon.put("c\ts\n7201\t").put((double) oneRowHorizonPx).put('\n');

            // Unset setSmallDataShared(true) from runParallel so real MIN_MORSEL_ROWS scaling is tested!
            engine.getBatchTestHooks().setSmallDataShared(false);
            try {
                final String[][] parallelCases = {
                        {"SELECT count() c, sum(q.px) s FROM few HORIZON JOIN q ON (s10) LIST (-10s, 0s, 10s, 20s, 30s, 60s) AS h", expectedHorizonAll.toString()},
                        {"SELECT h.offset, count() c, sum(q.px) s FROM few HORIZON JOIN q ON (s10) LIST (-10s, 0s, 10s, 20s, 30s, 60s) AS h GROUP BY h.offset ORDER BY h.offset", expectedHorizonByOff.toString()},
                        {"SELECT count() c, sum(v) s FROM (SELECT few.id, sum(q.px) v FROM few WINDOW JOIN q ON (s10) RANGE BETWEEN 60 SECOND PRECEDING AND CURRENT ROW)", expectedWinAll.toString()}
                };
                for (String[] tc : parallelCases) {
                    final String sql = tc[0];
                    final String expected = tc[1];
                    final QueryEngine prev = context.getQueryEngine();
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        final PlanAnalysis metrics;
                        final StringSink actual = new StringSink();
                        try (BatchMetrics m = BatchMetrics.open();
                             RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
                             RecordCursor cursor = f.getCursor(context)) {
                            CursorPrinter.println(cursor, f.getMetadata(), actual);
                            metrics = m.metrics();
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                        final long activeDrivers = metrics.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS);
                        Assert.assertTrue(sql + " expected ACTIVE_DRIVERS > 1, got " + activeDrivers, activeDrivers > 1);
                    } finally {
                        context.setQueryEngine(prev);
                    }
                }

                // 1-row left table stays valid even with huge horizon offset count (L2 guard)
                TestUtils.assertEquals(expectedOneRowHorizon, printRows(compiler, context,
                        "SELECT count() c, sum(q.px) s FROM one_row HORIZON JOIN q ON (s10) RANGE FROM -1h TO 1h STEP 1s AS h", QueryEngine.BATCH));
                TestUtils.assertEquals("id\ts\n1\t52.0\n", printRows(compiler, context,
                        "SELECT one_row.id, sum(q.px) s FROM one_row WINDOW JOIN q ON (s10) RANGE BETWEEN 60 SECOND PRECEDING AND CURRENT ROW", QueryEngine.BATCH));
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(true);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSampleByFromToFillMixedOffsetExceedingRange() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x * 1_000_000)::TIMESTAMP ts, x::DOUBLE v FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            // Closed-form bucket sums/lasts over x in [7_200, 17_999] (02:00:00..04:59:59):
            final String expectedOffset10m = formatSampleByBuckets(new Object[][]{
                    {"1970-01-01T02:10:00.000000Z", 39_057_900.0, 11_399.0},
                    {"1970-01-01T03:10:00.000000Z", 47_518_200.0, 14_999.0},
                    {"1970-01-01T04:10:00.000000Z", 49_498_500.0, 17_999.0}
            });
            final String expectedOffset0 = formatSampleByBuckets(new Object[][]{
                    {"1970-01-01T02:00:00.000000Z", 32_398_200.0, 10_799.0},
                    {"1970-01-01T03:00:00.000000Z", 45_358_200.0, 14_399.0},
                    {"1970-01-01T04:00:00.000000Z", 58_318_200.0, 17_999.0}
            });
            final String expectedOffset7h10m = formatSampleByBuckets(new Object[][]{
                    {"1970-01-01T09:10:00.000000Z", 136_074_600.0, 17_999.0}
            });
            final String expectedOffset3h = formatSampleByBuckets(new Object[][]{
                    {"1970-01-01T05:00:00.000000Z", 136_074_600.0, 17_999.0}
            });
            final String[][] cases = {
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(NULL, LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:10'", expectedOffset10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(NULL, NULL) ALIGN TO CALENDAR WITH OFFSET '00:10'", expectedOffset10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(LINEAR, LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:10'", expectedOffset10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' ALIGN TO CALENDAR WITH OFFSET '00:10'", expectedOffset10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(NULL, LINEAR)", expectedOffset0},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(NULL, LINEAR) ALIGN TO CALENDAR WITH OFFSET '07:10'", expectedOffset7h10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(LINEAR, LINEAR) ALIGN TO CALENDAR WITH OFFSET '07:10'", expectedOffset7h10m},
                    {"SELECT ts, sum(v) a, last(v) b FROM t SAMPLE BY 1h FROM '1970-01-01T02:00:00Z' TO '1970-01-01T05:00:00Z' FILL(NULL, LINEAR) ALIGN TO CALENDAR WITH OFFSET '03:00'", expectedOffset3h}
            };
            for (String[] tc : cases) {
                TestUtils.assertEquals(tc[0], tc[1], printRows(compiler, context, tc[0], QueryEngine.BATCH));
                final String serialSql = tc[0].replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
                TestUtils.assertEquals(serialSql, tc[1], printRows(compiler, context, serialSql, QueryEngine.BATCH));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSchedulerUnitFixesErrorCopyViewOomParallelFreeAndWorkerSpin() throws Exception {
        // 1. AsyncQueryErrorState.copyFrom: all error kinds, self-copy validation, unset rejection, concurrent cross-copy
        final AsyncQueryErrorState src = new AsyncQueryErrorState();
        final AsyncQueryErrorState dst = new AsyncQueryErrorState();
        Assert.assertThrows(IllegalStateException.class, () -> dst.copyFrom(src));
        Assert.assertThrows(IllegalStateException.class, () -> src.copyFrom(src));

        // CairoException with position, OOM, and interruption reason
        final CairoException oom = CairoException.nonCritical().position(17).setOutOfMemory(true).put("oom test");
        src.setError(oom);
        src.copyFrom(src);
        dst.copyFrom(src);
        Assert.assertTrue(dst.hasError());
        try {
            dst.throwError();
            Assert.fail("expected CairoException");
        } catch (CairoException e) {
            Assert.assertTrue(e.isOutOfMemory());
            Assert.assertEquals(17, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "oom test");
        }

        // Cancelled CairoException
        src.clear();
        src.setError(CairoException.queryCancelled().position(9));
        dst.copyFrom(src);
        try {
            dst.throwError();
            Assert.fail("expected cancelled CairoException");
        } catch (CairoException e) {
            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
            Assert.assertEquals(9, e.getPosition());
        }

        // Retained TableReferenceOutOfDateException and RuntimeException
        final TableReferenceOutOfDateException stale = TableReferenceOutOfDateException.of("tbl");
        src.clear();
        src.setError(stale);
        dst.copyFrom(src);
        try {
            dst.throwError();
            Assert.fail("expected TableReferenceOutOfDateException");
        } catch (TableReferenceOutOfDateException e) {
            Assert.assertSame(stale, e);
        }

        final IllegalArgumentException iae = new IllegalArgumentException("bad arg");
        src.clear();
        src.setError(iae);
        dst.copyFrom(src);
        try {
            dst.throwError();
            Assert.fail("expected IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            Assert.assertSame(iae, e);
        }

        // Concurrent opposing copyFrom must never deadlock
        final AsyncQueryErrorState a = new AsyncQueryErrorState();
        final AsyncQueryErrorState b = new AsyncQueryErrorState();
        a.setError(CairoException.nonCritical().put("errA"));
        b.setError(CairoException.nonCritical().put("errB"));
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicReference<Throwable> threadErr = new AtomicReference<>();
        final Thread t1 = new Thread(() -> {
            try {
                start.await();
                for (int i = 0; i < 2_000; i++) {
                    a.copyFrom(b);
                }
            } catch (Throwable th) {
                threadErr.compareAndSet(null, th);
            }
        });
        final Thread t2 = new Thread(() -> {
            try {
                start.await();
                for (int i = 0; i < 2_000; i++) {
                    b.copyFrom(a);
                }
            } catch (Throwable th) {
                threadErr.compareAndSet(null, th);
            }
        });
        t1.start();
        t2.start();
        start.countDown();
        t1.join(10_000);
        t2.join(10_000);
        Assert.assertFalse("copyFrom deadlock t1", t1.isAlive());
        Assert.assertFalse("copyFrom deadlock t2", t2.isAlive());
        Assert.assertNull(threadErr.get());

        // 2. BatchView safety when replacing a shared buffer or int-list mapping fails (no double-release on close)
        assertMemoryLeak(() -> {
            // 2a) getIntList OOM on spent mapping reopen after releasing the old shared mapping
            final BufferPool mapPool = new BufferPool();
            final BatchView mapView = new BatchView(2, 2_048, mapPool);
            mapPool.open((MemoryTracker) null);
            mapView.open(null);
            mapView.getIntList(0, 128).add(0);
            mapView.getIntList(1, 128).add(0);
            mapView.close();
            CairoException.rethrowCleanupFailure(mapPool.release(null));

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 10);
            MemoryTracker tightTracker = null;
            try {
                tightTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 101L, MemoryTrackerWorkload.QUERY
                );
                mapPool.open(tightTracker);
                mapView.open(tightTracker);

                final BatchMapping list = mapView.getIntList(0, 128);
                list.add(0);
                final LongList mappingKeys = new LongList();
                mapView.getColumn(0).selectMapping(list, mapView, mappingKeys, 0);
                final BufferOwner listOwner = mapView.getColumn(0).getMappingOwner();
                Assert.assertNotNull(listOwner);
                try (QuietCloseable pin = listOwner.pin()) {
                    Assert.assertNotNull(pin);
                    // Request 2,048 INT slots (8 KiB > 6 KiB limit) to force OOM on spent setCapacity after releasing old shared mapping
                    try {
                        mapView.getIntList(0, 2_048);
                        Assert.fail("expected OOM replacing shared mapping");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                }
            } finally {
                mapView.close();
                CairoException.rethrowCleanupFailure(mapPool.release(null));
                if (tightTracker != null) {
                    tightTracker.close();
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 2b) getBuffer shared-buffer replacement under a tight 6 KiB MemoryTracker:
            // MemoryCARWImpl allocates lazily on first write, so pin buf1, replace slot 0 with a 2,048-row
            // LONG buffer (16 KiB > 6 KiB), trigger OOM on write, and verify close/release has zero double-release or leak.
            final BufferPool colPool = new BufferPool();
            final BatchView colView = new BatchView(2, 2_048, colPool);
            colPool.open((MemoryTracker) null);
            colView.open(null);
            colView.getBuffer(0, ColumnType.LONG, 128).appendLong(1L);
            colView.getBuffer(1, ColumnType.LONG, 128).appendLong(2L);
            colView.close();
            CairoException.rethrowCleanupFailure(colPool.release(null));

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 10);
            MemoryTracker colTightTracker = null;
            try {
                colTightTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 102L, MemoryTrackerWorkload.QUERY
                );
                colPool.open(colTightTracker);
                colView.open(colTightTracker);
                final ColumnBuffer buf1 = colView.getBuffer(0, ColumnType.LONG, 128);
                buf1.appendLong(42L);
                buf1.publish(colView.getColumn(0), null);
                final BufferOwner bufOwner = colView.getColumn(0).getDataOwner();
                Assert.assertNotNull(bufOwner);
                try (QuietCloseable pin = bufOwner.pin()) {
                    Assert.assertNotNull(pin);
                    try {
                        final ColumnBuffer buf2 = colView.getBuffer(0, ColumnType.LONG, 2_048);
                        Assert.assertNotSame(buf1, buf2);
                        buf2.appendLong(99L);
                        Assert.fail("expected OOM writing replaced 16 KiB shared column buffer under 6 KiB limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                }
            } finally {
                colView.close();
                CairoException.rethrowCleanupFailure(colPool.release(null));
                if (colTightTracker != null) {
                    colTightTracker.close();
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });

        // 3. ParallelFree respects maxDrivers=1 cap on a multi-worker pool and fans out when maxDrivers > 1
        runParallel(4, (engine, compiler, context) -> {
            final Thread caller = Thread.currentThread();
            final AtomicInteger count = new AtomicInteger();
            final AtomicBoolean wrongThread = new AtomicBoolean();
            final Throwable failure = ParallelFree.runBestEffort(context, 1, 8, idx -> {
                count.incrementAndGet();
                if (Thread.currentThread() != caller) {
                    wrongThread.set(true);
                }
            }, null);
            Assert.assertNull(failure);
            Assert.assertEquals(8, count.get());
            Assert.assertFalse("maxDrivers=1 must execute on caller thread", wrongThread.get());

            count.set(0);
            final Throwable parallelFailure = ParallelFree.runBestEffort(context, 4, 32, idx -> count.incrementAndGet(), null);
            Assert.assertNull(parallelFailure);
            Assert.assertEquals(32, count.get());
        });

        // 4. Worker timed idle spin works even when jobs are assigned to a FIBER_HOST worker
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(new WorkerPoolConfiguration() {
                @Override
                public long getNapThreshold() {
                    return WorkerPoolConfiguration.FIBER_QUERY_DEFAULT_NAP_THRESHOLD;
                }

                @Override
                public String getPoolName() {
                    return "fiber-timed-idle-spin-with-job-test";
                }

                @Override
                public int getWorkerCount() {
                    return 1;
                }

                @Override
                public WorkerPoolMode getWorkerPoolMode() {
                    return WorkerPoolMode.FIBER_HOST;
                }
            });
            pool.assign(workerContext -> false);
            final FiberRuntime runtime = pool.getFiberRuntime();
            pool.start();
            try {
                final CountDownLatch done = new CountDownLatch(1);
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        done.countDown();
                        return true;
                    }
                }));
                Assert.assertTrue(done.await(10, TimeUnit.SECONDS));
                TestUtils.assertEventually(() -> Assert.assertTrue(pool.getIdleTimedParkCountForTesting() >= 1));
                Assert.assertEquals(0L, pool.getIdleYieldCountForTesting());
            } finally {
                pool.halt();
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSharedCteNestedLeftJoinLimitUnionAllStressAndCancellation() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            runParallel(4, (engine, compiler, context) -> {
                engine.execute("DROP TABLE IF EXISTS t4", context);
                engine.execute("CREATE TABLE t4 AS (SELECT (x * 7 % 50_000)::INT a, (x % 5)::INT b, x c FROM long_sequence(180_000))", context);

                // Exact round-2 cl1.sql (P0-2 hang) and cl2.sql (P1-1 spurious "cancelled by user") shapes
                final String cl1 = """
                        WITH c AS (SELECT a, sum(c) c FROM (SELECT a, c FROM t4 WHERE c >= 0 LIMIT 100000000) GROUP BY a)
                        SELECT count() FROM (
                            SELECT e.a FROM (SELECT a FROM t4 WHERE c < 0 GROUP BY a) e LEFT JOIN c ON e.a = c.a
                            UNION ALL
                            SELECT a FROM c
                        )""";
                final String cl2 = """
                        WITH c1 AS (SELECT a, sum(c) c FROM t4 GROUP BY a)
                        SELECT count() FROM (
                            SELECT e.a FROM (SELECT a FROM t4 WHERE c < 0 GROUP BY a) e
                            LEFT JOIN (SELECT a, sum(c) c FROM (SELECT * FROM c1 LIMIT 100000000) GROUP BY a) x ON e.a = x.a
                            UNION ALL
                            SELECT a FROM c1
                        )""";
                // Early-stopping LIMIT 1 branch paired with full reader over the same shared CTE
                final String earlyLimitShared = """
                        WITH c1 AS (SELECT a, sum(c) c FROM t4 GROUP BY a)
                        SELECT count() FROM (
                            SELECT a FROM (SELECT a FROM c1 LIMIT 1)
                            UNION ALL
                            SELECT a FROM c1
                        )""";

                // gcd(7, 50_000) == 1 so c/c1 has all 50_000 distinct values of a; e is empty (c < 0).
                final String expectedCl1 = "count\n50000\n";
                final String expectedCl2 = "count\n50000\n";
                final String expectedEarly = "count\n50001\n";

                final QueryEngine prev = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory f1 = compiler.compile(cl1, context).getRecordCursorFactory();
                         RecordCursorFactory f2 = compiler.compile(cl2, context).getRecordCursorFactory();
                         RecordCursorFactory f3 = compiler.compile(earlyLimitShared, context).getRecordCursorFactory()) {
                        for (int i = 0; i < 20; i++) {
                            assertCursorMatches(f1, context, expectedCl1, "cl1 mode=" + readMode + " iter=" + i);
                            assertCursorMatches(f2, context, expectedCl2, "cl2 mode=" + readMode + " iter=" + i);
                            assertCursorMatches(f3, context, expectedEarly, "earlyLimit mode=" + readMode + " iter=" + i);
                        }

                        // Genuine user-level cancellation MUST still cancel the shared CTE query cleanly and leave the factory reusable
                        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                        cancelCtx.with(context.getSecurityContext(), null, null, -1, breaker);
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursor cursor = f2.getCursor(cancelCtx)) {
                            // Cancel after getCursor() so QueryRegistry has bound the query's cancellation flag
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                // consume
                            }
                            Assert.fail("expected query cancelled error");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected cancelled exception, got: " + e.getFlyweightMessage(), e.isInterruption());
                        }
                        breaker.reset();
                        assertCursorMatches(f2, cancelCtx, expectedCl2, "post-cancel reuse mode=" + readMode);

                        // Tight memory limit on shared CTE must fail with OOM cleanly and leave the factory reusable
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 10);
                        try {
                            try (RecordCursor cursor = f2.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    // consume
                                }
                                Assert.fail("expected OOM on shared CTE under 64 KiB limit");
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isOutOfMemory());
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        assertCursorMatches(f2, context, expectedCl2, "post-oom reuse mode=" + readMode);
                    }
                } finally {
                    context.setQueryEngine(prev);
                }
            });
        }
    }

    @Test(timeout = 120_000)
    public void testSmallUnfilteredTableJoinedToFilteredLargeTableBuildsSmall() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE sm AS (SELECT x::INT n FROM long_sequence(300))", context);
            engine.execute("CREATE TABLE f AS (SELECT (x % 300)::INT n, x v, (x % 100)::INT p, rpad('payload', 128, 'z') pad FROM long_sequence(120_000))", context);

            final String sql = "SELECT sum(sm.n + f.v) s FROM sm JOIN f ON sm.n = f.n WHERE f.p < 90";
            final String plan = explainBatch(compiler, context, sql);
            TestUtils.assertContains(plan, "builds the input that reports fewer rows");
            long expectedSum = 0;
            for (long x = 1; x <= 120_000; x++) {
                final long n = x % 300;
                if (n != 0 && x % 100 < 90) {
                    expectedSum += n + x;
                }
            }
            final String expected = "s\n" + expectedSum + "\n";

            // Under a 4 MiB memory limit, building filtered large 'f' (~108k wide rows) would OOM,
            // while building small unfiltered 'sm' (300 rows) succeeds cleanly.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Joining an ordered small table to an unordered GROUP BY slave must keep the GROUP BY as the build side
            // so window functions reading table order preserve exact master scan order.
            final String aggSlaveSql = """
                    SELECT sm.n, count() OVER (ROWS UNBOUNDED PRECEDING) rn
                    FROM sm
                    JOIN (SELECT n, count() c FROM f WHERE p < 50 GROUP BY n) g
                    ON sm.n = g.n + 1 AND g.c > 0""";
            final StringSink expectedAggSlave = new StringSink();
            expectedAggSlave.put("n\trn\n");
            int rn = 0;
            for (int n = 1; n <= 300; n++) {
                final int gn = n - 1;
                if (gn % 100 < 50) {
                    rn++;
                    expectedAggSlave.put(n).put('\t').put(rn).put('\n');
                }
            }
            TestUtils.assertEquals(aggSlaveSql, expectedAggSlave, printRows(compiler, context, aggSlaveSql, QueryEngine.BATCH));
        });
    }

    @Test(timeout = 120_000)
    public void testP1_16FiberHostWorkerParkReleasesBlockPoolTlsReserve() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean keepBusy = new AtomicBoolean(true);
            final TestWorkerPool pool = new TestWorkerPool(new WorkerPoolConfiguration() {
                @Override
                public long getNapThreshold() {
                    return WorkerPoolConfiguration.FIBER_QUERY_DEFAULT_NAP_THRESHOLD;
                }

                @Override
                public String getPoolName() {
                    return "fiber-block-pool-tls-release-test";
                }

                @Override
                public int getWorkerCount() {
                    return 1;
                }

                @Override
                public WorkerPoolMode getWorkerPoolMode() {
                    return WorkerPoolMode.FIBER_HOST;
                }
            });
            // Keep the single FIBER_HOST worker spinning until the test releases it to park.
            pool.assign(workerContext -> keepBusy.get());
            final FiberRuntime runtime = pool.getFiberRuntime();
            try {
                TestUtils.execute(pool, (db, compiler, ctx) -> {
                    db.execute("CREATE TABLE bp_tls AS (SELECT (x % 4_000)::INT k, x v FROM long_sequence(40_000))", ctx);
                    final String sql = "SELECT count() g, sum(s) total FROM (SELECT k, sum(v) s FROM bp_tls GROUP BY k)";
                    final String expected = "g\ttotal\n4000\t800020000\n";

                    // Drain before launching the fiber so the worker's TLS epoch matches POOL.drain_epoch
                    // and its freed blocks sit in TLS rather than flushing directly to the OS.
                    Os.drainBlockPool();
                    Assert.assertEquals(0L, Os.getBlockPoolCachedBytes());

                    final CountDownLatch fiberDone = new CountDownLatch(1);
                    final AtomicReference<Throwable> fiberErr = new AtomicReference<>();
                    final AtomicReference<String> fiberRows = new AtomicReference<>();
                    Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                        @Override
                        protected boolean runStep() {
                            try (io.questdb.griffin.SqlCompiler workerCompiler = db.getSqlCompiler();
                                 SqlExecutionContextImpl workerCtx = new SqlExecutionContextImpl(db, 0)) {
                                workerCtx.with(ctx.getSecurityContext());
                                fiberRows.set(printRows(workerCompiler, workerCtx, sql, QueryEngine.BATCH));
                            } catch (Throwable t) {
                                fiberErr.set(t);
                            } finally {
                                fiberDone.countDown();
                            }
                            return true;
                        }
                    }));

                    Assert.assertTrue("fiber did not finish in time", fiberDone.await(30, TimeUnit.SECONDS));
                    Assert.assertNull("unexpected fiber error: " + fiberErr.get(), fiberErr.get());
                    TestUtils.assertEquals(expected, fiberRows.get());

                    // While busy, the worker has not parked yet so its Rust block-pool TLS reserve stays local.
                    Assert.assertEquals("worker parked unexpectedly while busy", 0L, pool.getIdleTimedParkCountForTesting());
                    final long cachedBeforePark = Os.getBlockPoolCachedBytes();

                    // Allow the worker to enter parkFiberHost(), which calls Os.releaseBlockPoolTls().
                    keepBusy.set(false);
                    TestUtils.assertEventually(() -> {
                        Assert.assertTrue("worker did not park after going idle", pool.getIdleTimedParkCountForTesting() >= 1);
                        Assert.assertTrue(
                                "expected worker park to flush TLS reserve into global block pool (before="
                                        + cachedBeforePark + ", now=" + Os.getBlockPoolCachedBytes() + ")",
                                Os.getBlockPoolCachedBytes() > cachedBeforePark
                        );
                    });

                    Os.drainBlockPool();
                    Assert.assertEquals(0L, Os.getBlockPoolCachedBytes());
                }, configuration, LOG);
            } finally {
                keepBusy.set(false);
            }
        });
    }

    private static void assertCursorMatches(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            String expected,
            String label
    ) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        TestUtils.assertEquals(label, expected, sink);
    }

    private static String expectedAsofLtSweep(long rightLimit, boolean isLt, boolean includeRn) {
        long sumPx = 0;
        long sumRn = 0;
        for (long x = 1; x <= 6_000; x++) {
            final long k = x % 8;
            final long maxY = Math.min(isLt ? 2 * x - 1 : 2 * x, rightLimit);
            final long rem = ((maxY % 8) - k + 8) % 8;
            final long y = maxY - rem;
            if (y >= 1) {
                sumPx += y * 10L;
                sumRn += y;
            }
        }
        return includeRn
                ? "c\ts\trn\n6000\t" + sumPx + "\t" + sumRn + "\n"
                : "c\ts\n6000\t" + sumPx + "\n";
    }

    private static String formatSampleByBuckets(Object[][] rows) {
        final StringSink sink = new StringSink();
        sink.put("ts\ta\tb\n");
        for (Object[] row : rows) {
            sink.put((String) row[0]).put('\t').put((Double) row[1]).put('\t').put((Double) row[2]).put('\n');
        }
        return sink.toString();
    }
}
