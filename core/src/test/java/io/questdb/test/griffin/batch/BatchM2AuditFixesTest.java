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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Deterministic regression suite for Module M2 (PhysicalPlan architecture, lowering, 1T fast paths,
 * set-operation planning, and resource-cleanup fixes).
 */
public class BatchM2AuditFixesTest extends AbstractCairoTest {

    private static final long DAY0_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

    @Test
    public void testAdaptiveOrderedBuildWithReadModeHint() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE lhs AS (SELECT (x % 5)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("CREATE TABLE rhs AS (SELECT (x % 5)::INT k, (x * 10)::LONG w, timestamp_sequence('2024-01-01', 2_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink expected = new StringSink();
            expected.put("ts\tk\tv\tw\n");
            for (int x = 1; x <= 200; x++) {
                final long lhsTs = (x - 1L) * 1_000_000L;
                final int k = x % 5;
                long matchedW = Numbers.LONG_NULL;
                for (int y = 100; y >= 1; y--) {
                    if (y % 5 == k && (y - 1L) * 2_000_000L <= lhsTs) {
                        matchedW = y * 10L;
                        break;
                    }
                }
                MicrosFormatUtils.appendDateTimeUSec(expected, DAY0_TS + lhsTs);
                expected.put('\t').put(k).put('\t').put(x).put('\t').put(matchedW).put('\n');
            }
            final String ioSql = "SELECT /*+ read_mode(io) */ lhs.ts, lhs.k, lhs.v, rhs.w FROM lhs ASOF JOIN rhs ON (k)";
            final String mmapSql = "SELECT /*+ read_mode(mmap) */ lhs.ts, lhs.k, lhs.v, rhs.w FROM lhs ASOF JOIN rhs ON (k)";
            TestUtils.assertEquals("adaptive ordered ASOF with read_mode(io)", expected.toString(), runBatchSql(compiler, context, ioSql));
            TestUtils.assertEquals("adaptive ordered ASOF with read_mode(mmap)", expected.toString(), runBatchSql(compiler, context, mmapSql));
        });
    }

    @Test
    public void testAsofJoinProjectedConstantAndBindCastErrorNotSwallowedOnZeroMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lhs (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rhs (ts TIMESTAMP, k INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            // lhs timestamp is earlier than rhs -> 0 ASOF matches for every lhs row, while rhs is non-empty!
            execute("INSERT INTO lhs VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            execute("INSERT INTO rhs VALUES ('2024-01-02T00:00:00.000000Z', 1, 'ok')");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. Constant overflowing TIMESTAMP -> TIMESTAMP_NS cast in RHS projection must NOT be swallowed on 0 matches.
                final String constSql = "SELECT lhs.ts, r.x FROM lhs ASOF JOIN (SELECT ts, k, CAST(to_timestamp('2999-01-01', 'yyyy-MM-dd') AS TIMESTAMP_NS) x FROM rhs) r ON (k)";
                assertThrowsCastError(constSql);

                // 2. Bind variable overflowing TIMESTAMP_NS cast in RHS projection must NOT be exempted by canProjectedExprFail
                //    (must NOT fold into BatchMatchedProjection -> EXPLAIN keeps Projection over rhs; matching row throws).
                final BindVariableService binds = sqlExecutionContext.getBindVariableService();
                binds.clear();
                binds.setTimestamp(0, 9999L * 365 * 86_400 * 1_000_000L);
                final String bindSql = "SELECT lhs.ts, r.x FROM lhs ASOF JOIN (SELECT ts, k, CAST($1 AS TIMESTAMP_NS) x FROM rhs) r ON (k)";
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final String bindPlan = runBatchSql(compiler, sqlExecutionContext, "EXPLAIN " + bindSql);
                    Assert.assertTrue("fallible bind cast must keep Projection instead of folding into BatchMatchedProjection:\n" + bindPlan,
                            bindPlan.contains("Projection"));
                }

                // Matching row must raise the bind cast overflow error.
                execute("INSERT INTO lhs VALUES ('2024-01-03T00:00:00.000000Z', 1)");
                assertThrowsCastError(bindSql);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCheckBatchRoutesOnUpdateFillAndScanIndex() throws Exception {
        assertMemoryLeak(BatchPlannerWhiteBoxVerifiers::verifyCheckBatchRoutesOnUpdateFillAndScanIndex);
    }

    @Test
    public void testCompactDecimalInSerialPipelineAndAcrossDemandedBoundary() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t1 (k INT, a DECIMAL(38, 4), b DECIMAL(38, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("CREATE TABLE t2 (k INT, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("""
                    INSERT INTO t1
                    SELECT (x % 10)::INT, (x * 1.25)::DECIMAL(38, 4), (x * 0.5)::DECIMAL(38, 4), timestamp_sequence('2024-01-01', 1_000_000)
                    FROM long_sequence(500)""", context);
            local.execute("""
                    INSERT INTO t2
                    SELECT x::INT, (x * 2)::INT, timestamp_sequence('2024-01-01', 1_000_000)
                    FROM long_sequence(10)""", context);

            // Wide-decimal projection above a join feeding a serial single-group aggregate & serial projection on 4 workers.
            final String aggSql = """
                    SELECT sum(d) s, avg(d) av
                    FROM (
                        SELECT t1.a + t1.b AS d
                        FROM t1 JOIN t2 ON t1.k = t2.k
                    )""";
            final String projSql = """
                    SELECT d + 1.0::DECIMAL(38, 4) AS d2
                    FROM (
                        SELECT t1.a + t1.b AS d
                        FROM t1 JOIN t2 ON t1.k = t2.k
                    ) ORDER BY d2 LIMIT 20""";
            final String expectedAgg = """
                    s\tav
                    196875.0000\t437.5000
                    """;
            final String expectedProj = """
                    d2
                    2.7500
                    4.5000
                    6.2500
                    8.0000
                    9.7500
                    11.5000
                    13.2500
                    15.0000
                    16.7500
                    20.2500
                    22.0000
                    23.7500
                    25.5000
                    27.2500
                    29.0000
                    30.7500
                    32.5000
                    34.2500
                    37.7500
                    39.5000
                    """;
            TestUtils.assertEquals(aggSql, expectedAgg, runBatchSql(compiler, context, aggSql));
            TestUtils.assertEquals(projSql, expectedProj, runBatchSql(compiler, context, projSql));
        });
    }

    @Test
    public void testDeepNestedOrderedUnionAllNoQuadraticBlowup() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE u_sym (ts TIMESTAMP, s SYMBOL, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("""
                    INSERT INTO u_sym
                    SELECT timestamp_sequence('2024-01-01', 1_000_000), ('k' || (x % 5))::SYMBOL, x::INT, (x + 1)::INT
                    FROM long_sequence(20)""", context);
            local.execute("CREATE TABLE u_long (ts TIMESTAMP, s SYMBOL, a LONG, b INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("""
                    INSERT INTO u_long
                    SELECT timestamp_sequence('2024-01-01T00:00:00.500000Z', 1_000_000), ('k' || (x % 5))::SYMBOL, x::LONG, (x + 1)::INT
                    FROM long_sequence(20)""", context);

            // 1. 40-branch left-nested ordered UNION ALL where the bottom leaf has a fallible expression (a / b)
            //    so tryParallelMerge declines once and memoizes all ancestors in O(N).
            final StringBuilder declinedSql = new StringBuilder();
            declinedSql.append("SELECT ts, s, a / b AS v FROM u_sym");
            for (int i = 1; i < 40; i++) {
                declinedSql.append(" UNION ALL SELECT ts, s, a AS v FROM u_sym");
            }
            declinedSql.append(" ORDER BY ts LIMIT 15");
            final String qDeclined = declinedSql.toString();
            final StringSink expectedDeclined = new StringSink();
            expectedDeclined.put("ts\ts\tv\n");
            expectedDeclined.put("2024-01-01T00:00:00.000000Z\tk1\t0\n");
            for (int i = 1; i < 15; i++) {
                expectedDeclined.put("2024-01-01T00:00:00.000000Z\tk1\t1\n");
            }
            TestUtils.assertEquals("deep declined ordered UNION ALL",
                    expectedDeclined.toString(),
                    runBatchSql(compiler, context, qDeclined));

            // 2. 40-branch left-nested ordered UNION ALL with shared SYMBOL dictionary and INT->LONG cast widening.
            final StringBuilder castSql = new StringBuilder();
            castSql.append("SELECT ts, s, a FROM u_sym");
            for (int i = 1; i < 40; i++) {
                castSql.append(i == 1 ? " UNION ALL SELECT ts, s, a FROM u_long" : " UNION ALL SELECT ts, s, a FROM u_sym");
            }
            castSql.append(" ORDER BY ts");
            final String qCast = castSql.toString();
            final StringSink expectedCast = new StringSink();
            expectedCast.put("ts\ts\ta\n");
            for (int x = 1; x <= 20; x++) {
                final long tsSym = DAY0_TS + (x - 1L) * 1_000_000L;
                final String sym = "k" + (x % 5);
                for (int copy = 0; copy < 39; copy++) {
                    MicrosFormatUtils.appendDateTimeUSec(expectedCast, tsSym);
                    expectedCast.put('\t').put(sym).put('\t').put(x).put('\n');
                }
                MicrosFormatUtils.appendDateTimeUSec(expectedCast, tsSym + 500_000L);
                expectedCast.put('\t').put(sym).put('\t').put(x).put('\n');
            }
            TestUtils.assertEquals("deep cast+symbol ordered UNION ALL",
                    expectedCast.toString(),
                    runBatchSql(compiler, context, qCast));
        });
    }

    @Test
    public void testDeliveryPlanningBoundedSortIsolationAcrossSharedTarget() throws Exception {
        assertMemoryLeak(BatchPlannerWhiteBoxVerifiers::verifyDeliveryPlanningBoundedSortIsolation);

        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = """
                    WITH base AS (SELECT k, v FROM t ORDER BY v DESC)
                    SELECT k, v FROM (SELECT k, v FROM base LIMIT 5)
                    UNION ALL
                    SELECT k, v FROM (SELECT k, v FROM base ORDER BY v ASC LIMIT 5)""";
            TestUtils.assertEquals("shared CTE under bounded and unbounded sort",
                    """
                            k\tv
                            0\t100
                            9\t99
                            8\t98
                            7\t97
                            6\t96
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            5\t5
                            """,
                    runBatchSql(compiler, context, sql));
        });
    }

    @Test
    public void testDoubleExplainNoteCombinationsUnderEa() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE a AS (SELECT (x % 20)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("CREATE TABLE b AS (SELECT (x % 20)::INT k, (x * 2)::LONG w, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // Path 1: BuildSide.SMALLER join under WAL-application context (adds both "builds the smaller input" AND serial WAL choice note!).
            // Path 2: Keyed SEMI/ANTI join with KeySummary residual filter under LIMIT / WAL context (adds both summaryNote AND serial choice note!).
            final String[] queries = {
                    "SELECT a.k, b.w FROM a JOIN b ON a.k = b.k",
                    "SELECT a.k, a.v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.w > a.v) LIMIT 5",
                    "SELECT a.k, a.v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.w < a.v) LIMIT 5",
            };
            final SqlExecutionContextImpl walCtx = new SqlExecutionContextImpl(local, 4) {
                @Override
                public boolean isWalApplication() {
                    return true;
                }
            };
            walCtx.with(context.getSecurityContext(), context.getBindVariableService(), context.getRandom(), -1, null);
            for (String sql : queries) {
                final String plan = runBatchSql(compiler, walCtx, "EXPLAIN " + sql);
                Assert.assertTrue("expected non-empty explain under -ea for: " + sql, plan.contains("QUERY PLAN"));
            }
            for (String sql : queries) {
                final String plan = runBatchSql(compiler, context, "EXPLAIN " + sql);
                Assert.assertTrue("expected non-empty explain under -ea for: " + sql, plan.contains("QUERY PLAN"));
            }
        });
    }

    @Test
    public void testDriverRowsTakeRowsAndGatherExceptionSafety() throws Exception {
        assertMemoryLeak(() -> BatchPlannerWhiteBoxVerifiers.verifyDriverRowsTakeRowsAndGatherExceptionSafety(engine, sqlExecutionContext));
    }

    @Test
    public void testExplainLatestByWithoutTimestampNoNpe() throws Exception {
        assertMemoryLeak(() -> BatchPlannerWhiteBoxVerifiers.verifyExplainLatestByWithoutTimestampNoNpe(engine));
    }

    @Test
    public void testLiveViewStagesCompileAndCleanupParity() throws Exception {
        assertMemoryLeak(() -> BatchPlannerWhiteBoxVerifiers.verifyLiveViewStagesCompileAndCleanup(engine, sqlExecutionContext));
    }

    @Test
    public void testNoOpSortBeforeAggregateSampleByDistinctNoOrderedGather() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t AS (SELECT (x % 15)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // 1. No-op ORDER BY ts before GROUP BY: Partial Group By runs directly on the scan's 4 workers (zero Ordered Gather!).
            final String aggPlanSql = "SELECT k, sum(v) s FROM (SELECT ts, k, v FROM t ORDER BY ts) GROUP BY k";
            final String aggPlan = runBatchSql(compiler, context, "EXPLAIN " + aggPlanSql);
            Assert.assertFalse("unexpected Ordered Gather before GROUP BY:\n" + aggPlan, aggPlan.contains("Ordered Gather"));
            Assert.assertTrue("expected Partial Group By on 4 workers:\n" + aggPlan,
                    aggPlan.lines().anyMatch(line -> line.contains("Partial Group By") && line.endsWith(" 4 |")));

            // 2. No-op ORDER BY ts before SAMPLE BY: Sample By runs directly in the scan's segment (S1),
            //    with no extra Ordered Gather between Table Scan and Sample By (only S0 + S1, no S2).
            final String samplePlanSql = "SELECT ts, sum(v) s FROM (SELECT ts, k, v FROM t ORDER BY ts) SAMPLE BY 10m";
            final String samplePlan = runBatchSql(compiler, context, "EXPLAIN " + samplePlanSql);
            Assert.assertFalse("unexpected extra segment S2 between scan and Sample By:\n" + samplePlan,
                    samplePlan.contains("| S2 "));
            Assert.assertTrue("expected Sample By on 4 workers:\n" + samplePlan,
                    samplePlan.lines().anyMatch(line -> line.contains("Sample By") && line.endsWith(" 4 |")));

            // 3. No-op ORDER BY ts before DISTINCT: runs directly on the scan's 4 workers without an intermediate Ordered Gather.
            final String distinctPlanSql = "SELECT DISTINCT k FROM (SELECT ts, k, v FROM t ORDER BY ts)";
            final String distinctPlan = runBatchSql(compiler, context, "EXPLAIN " + distinctPlanSql);
            Assert.assertFalse("unexpected Ordered Gather before DISTINCT:\n" + distinctPlan, distinctPlan.contains("Ordered Gather"));

            // Exact independently derived results (with outer ORDER BY for deterministic output comparison).
            final long[] groupSums = new long[15];
            final long[] bucketSums = new long[9];
            for (int x = 1; x <= 5_000; x++) {
                groupSums[x % 15] += x;
                bucketSums[(x - 1) / 600] += x;
            }
            final StringSink expectedGroup = new StringSink();
            expectedGroup.put("k\ts\n");
            for (int k = 0; k < 15; k++) {
                expectedGroup.put(k).put('\t').put(groupSums[k]).put('\n');
            }
            final StringSink expectedSample = new StringSink();
            expectedSample.put("ts\ts\n");
            for (int b = 0; b < 9; b++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedSample, DAY0_TS + b * 600_000_000L);
                expectedSample.put('\t').put(bucketSums[b]).put('\n');
            }
            final StringSink expectedDistinct = new StringSink();
            expectedDistinct.put("k\n");
            for (int k = 0; k < 15; k++) {
                expectedDistinct.put(k).put('\n');
            }
            TestUtils.assertEquals("GROUP BY after no-op sort", expectedGroup.toString(),
                    runBatchSql(compiler, context, "SELECT k, sum(v) s FROM (SELECT ts, k, v FROM t ORDER BY ts) GROUP BY k ORDER BY k"));
            TestUtils.assertEquals("SAMPLE BY after no-op sort", expectedSample.toString(),
                    runBatchSql(compiler, context, "SELECT ts, sum(v) s FROM (SELECT ts, k, v FROM t ORDER BY ts) SAMPLE BY 10m ORDER BY ts"));
            TestUtils.assertEquals("DISTINCT after no-op sort", expectedDistinct.toString(),
                    runBatchSql(compiler, context, "SELECT DISTINCT k FROM (SELECT ts, k, v FROM t ORDER BY ts) ORDER BY k"));
        });
    }

    @Test
    public void testPhysicalNodeImmutabilityAndOnBuildCleanup() throws Exception {
        assertMemoryLeak(() -> BatchPlannerWhiteBoxVerifiers.verifyPhysicalNodeImmutabilityAndOnBuildCleanup(engine, sqlExecutionContext));
    }

    @Test
    public void testPhysicalPlanUpdateAssignmentsReleaseNoLeak() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE upd (k INT, v LONG, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO upd SELECT (x % 5)::INT, x, 'v' || x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(200)");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("UPDATE upd SET v = v * 2 + 1, s = concat(s, '_updated') WHERE k = 2");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            assertQuery("SELECT count(), sum(v) FROM upd WHERE k = 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tsum
                            40\t8000
                            """);
        });
    }

    @Test
    public void testReferencingProjectionStaysInParallelDriversAboveJoinAndUnion() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t AS (SELECT (x % 15)::INT k, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("CREATE TABLE d AS (SELECT x::INT k, (x * 3)::LONG w FROM long_sequence(15))", context);
            final String joinRefSql = """
                    SELECT a + 1 AS x, x + 2 AS y
                    FROM (SELECT t.v AS a FROM t JOIN d ON t.k = d.k)
                    ORDER BY x LIMIT 20""";
            final String plan = runBatchSql(compiler, context, "EXPLAIN " + joinRefSql);
            Assert.assertTrue("expected referencing Projection above join on 4 workers:\n" + plan,
                    plan.lines().anyMatch(line -> line.contains("Projection") && line.endsWith(" 4 |")));
            final StringSink expectedJoinRef = new StringSink();
            expectedJoinRef.put("x\ty\n");
            for (int v = 1, emitted = 0; emitted < 20; v++) {
                if (v % 15 != 0) {
                    expectedJoinRef.put(v + 1).put('\t').put(v + 3).put('\n');
                    emitted++;
                }
            }
            TestUtils.assertEquals("referencing projection above join",
                    expectedJoinRef.toString(),
                    runBatchSql(compiler, context, joinRefSql));

            final String unionRefSql = """
                    SELECT a + 1 AS x, x + 2 AS y
                    FROM (SELECT v AS a FROM t UNION ALL SELECT w AS a FROM d)
                    ORDER BY x LIMIT 20""";
            final StringSink expectedUnionRef = new StringSink();
            expectedUnionRef.put("x\ty\n");
            for (int a : new int[]{1, 2, 3, 3, 4, 5, 6, 6, 7, 8, 9, 9, 10, 11, 12, 12, 13, 14, 15, 15}) {
                expectedUnionRef.put(a + 1).put('\t').put(a + 3).put('\n');
            }
            TestUtils.assertEquals("referencing projection above union",
                    expectedUnionRef.toString(),
                    runBatchSql(compiler, context, unionRefSql));
        });
    }

    @Test
    public void testUpdateOutputOpenQueryPendingAndFailure() throws Exception {
        assertMemoryLeak(() -> BatchPlannerWhiteBoxVerifiers.verifyUpdateOutputOpenSuspendAndFailure(sqlExecutionContext));
    }

    private void assertThrowsCastError(String sql) {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getLong(1);
            }
            Assert.fail("expected cast error for: " + sql);
        } catch (ImplicitCastException | SqlException expected) {
            // expected
        }
    }

    private static void assertOnWorkers(int workers, WorkerAction action) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("m2-audit-workers", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, action::run, configuration, LOG);
        });
    }

    private static String runBatchSql(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        } finally {
            context.setQueryEngine(prev);
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerAction {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
