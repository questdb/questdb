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

package io.questdb.test.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.optimiser.DecorrelationCarriers;
import io.questdb.griffin.optimiser.PlanVerifier;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.MatchFilterScope;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanFactRecorder;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.jit.JitUtil;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class PlanVerifierTest extends AbstractCairoTest {
    private static final String BINDING = "SqlBinder.bind";
    private static final String LATERAL_OVER_GROUP_BY = "SELECT t.k, l.v FROM (SELECT k, count() n FROM x GROUP BY k) t CROSS JOIN LATERAL (SELECT c + t.k v FROM y LIMIT 1) l";
    private static final String LATERAL_OVER_SCAN = "SELECT t.k, l.v FROM (SELECT k, a FROM x) t CROSS JOIN LATERAL (SELECT c + t.a v FROM y LIMIT 1) l";
    private static final String LATERAL_OVER_UNION = "SELECT t.k, l.v FROM (SELECT k, count() n FROM x GROUP BY k UNION ALL SELECT k, count() n FROM x GROUP BY k) t"
            + " CROSS JOIN LATERAL (SELECT c + t.k v FROM y LIMIT 1) l";
    private static final String PASS = "TestPass.rewrite";
    private final DecorrelationCarriers carriers = new DecorrelationCarriers();
    private final PlanVerifier verifier = PlanVerifier.newStandalone();
    private QueryEngine previousQueryEngine;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        // PlanVerifierTest checks LEGACY PlanVerifier invariants by default; testSharedRead explicitly switches
        // both sqlExecutionContext and verifier.setBatchEngine(true) to BATCH.
        previousQueryEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
    }

    @After
    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            if (previousQueryEngine != null) {
                sqlExecutionContext.setQueryEngine(previousQueryEngine);
                previousQueryEngine = null;
            }
        }
    }

    @Test
    public void testAccessPathUnplanned() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unplanned (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM unplanned WHERE ts > '2024-01-01'", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                LogicalPlan node = plan;
                while (!(node instanceof ScanPlan)) {
                    node = node.inputAt(0);
                }
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                ((ScanPlan) node).clearAccessPath();
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                try {
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                    Assert.fail("expected " + PlanVerifier.ACCESS_PATH_UNPLANNED);
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), PlanVerifier.ACCESS_PATH_UNPLANNED);
                    TestUtils.assertContains(e.getMessage(), " at ScanPlan position ");
                }
            }
        });
    }

    @Test
    public void testAggregateFactoryContradictsShape() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (sym SYMBOL INDEX TYPE POSTING, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT sym, sum(x) FROM grouped", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(PlanToFactoryRules.AggregateFactory.GROUP_BY, aggregate.getFactory());
                aggregate.setFactory(PlanToFactoryRules.AggregateFactory.COUNT);
            }, PlanVerifier.AGGREGATE_ALGORITHM);
            assertAlgorithmContradicts("SELECT count(*) FROM grouped", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(PlanToFactoryRules.AggregateFactory.COUNT, aggregate.getFactory());
                aggregate.setFactory(PlanToFactoryRules.AggregateFactory.GROUP_BY);
            }, PlanVerifier.AGGREGATE_ALGORITHM);
            assertAlgorithmContradicts("SELECT DISTINCT sym FROM grouped", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(PlanToFactoryRules.AggregateFactory.POSTING_DISTINCT, aggregate.getFactory());
                aggregate.setFactory(PlanToFactoryRules.AggregateFactory.GROUP_BY);
            }, PlanVerifier.AGGREGATE_ALGORITHM);
            assertAlgorithmUnplanned("SELECT count(*) FROM grouped", AggregatePlan.class, aggregate -> aggregate.setFactory(null));
            assertAlgorithmUnplanned("SELECT sym, sum(x) FROM grouped", AggregatePlan.class, aggregate -> aggregate.setFactory(null));
        });
    }

    @Test
    public void testAggregateHashJoinContradictsItsInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ha (k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE hb (k INT, w DOUBLE)");
            // The fused GROUP BY steals the parallel filter of ha, whose factory then serves no page frames whole.
            assertAlgorithmContradicts("SELECT count(*), sum(hb.w) FROM ha JOIN hb ON ha.k = hb.k WHERE ha.v > 0", AggregatePlan.class, aggregate -> {
                final HashJoinAggregation hashJoin = aggregate.getHashJoin();
                Assert.assertNotNull(hashJoin);
                Assert.assertEquals(HashJoinAggregation.InputRead.STOLEN_FILTER, hashJoin.getProbeRead());
                hashJoin.of(hashJoin.getAggregate(), hashJoin.getJoinType(), hashJoin.getBuildSide(),
                        hashJoin.getProbeInput(), HashJoinAggregation.InputRead.PAGE_FRAMES, hashJoin.getProbeAlias(),
                        hashJoin.getBuildInput(), hashJoin.getBuildRead(), hashJoin.getBuildAlias());
            }, PlanVerifier.AGGREGATE_ALGORITHM);
            // A LEFT join builds the input it NULL-extends, its slave.
            assertAlgorithmContradicts("SELECT count(*), sum(hb.w) FROM ha LEFT JOIN hb ON ha.k = hb.k", AggregatePlan.class, aggregate -> {
                final HashJoinAggregation hashJoin = aggregate.getHashJoin();
                Assert.assertNotNull(hashJoin);
                Assert.assertEquals(BuildSide.SLAVE, hashJoin.getBuildSide());
                hashJoin.of(hashJoin.getAggregate(), hashJoin.getJoinType(), BuildSide.MASTER,
                        hashJoin.getProbeInput(), hashJoin.getProbeRead(), hashJoin.getProbeAlias(),
                        hashJoin.getBuildInput(), hashJoin.getBuildRead(), hashJoin.getBuildAlias());
            }, PlanVerifier.AGGREGATE_ALGORITHM);
            // The other build is recorded only when an interval scan can change which input holds fewer rows.
            assertAlgorithmContradicts("SELECT count(*), sum(hb.w) FROM ha JOIN hb ON ha.k = hb.k", AggregatePlan.class, aggregate -> {
                final HashJoinAggregation hashJoin = aggregate.getHashJoin();
                Assert.assertNotNull(hashJoin);
                Assert.assertNull(hashJoin.getAlternate());
                hashJoin.setAlternate(hashJoin);
            }, PlanVerifier.AGGREGATE_ALGORITHM);
        });
    }

    @Test
    public void testAggregateParallelWithoutParallelFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, x INT)");
            assertAlgorithmContradicts("SELECT string_agg(s, ',') FROM grouped", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(AggregatePlan.Algorithm.SERIAL, aggregate.getAlgorithm());
                aggregate.setAlgorithm(AggregatePlan.Algorithm.PARALLEL);
            }, PlanVerifier.AGGREGATE_ALGORITHM);
        });
    }

    @Test
    public void testAggregateParallelWithoutPageFrames() throws Exception {
        assertMemoryLeak(() -> assertAlgorithmContradicts("SELECT x, sum(x) FROM long_sequence(3)", AggregatePlan.class, aggregate -> {
            Assert.assertEquals(AggregatePlan.Algorithm.SERIAL, aggregate.getAlgorithm());
            aggregate.setAlgorithm(AggregatePlan.Algorithm.PARALLEL);
        }, PlanVerifier.AGGREGATE_ALGORITHM));
    }

    @Test
    public void testAggregateShape() {
        final FunctionSourcePlan source = source();
        final AggregatePlan aggregate = AggregatePlan.FACTORY.newInstance().of(source, 7);
        aggregate.getGroupingExpressions().add(column(1, ColumnType.INT));
        assertFails(aggregate, PlanVerifier.AGGREGATE_SHAPE, "AggregatePlan");
    }

    @Test
    public void testFunctionSymbolTableMismatchFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_t (ts TIMESTAMP, a SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT first(a) g FROM sym_t", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final AggregatePlan agg = find(plan, AggregatePlan.class);
                Assert.assertNotNull(agg);
                Assert.assertTrue(agg.getOutput().isSymbolTableStatic(0));
                agg.getOutput().setSymbolTableStatic(0, false);
                assertFails(plan, PlanVerifier.FUNCTION_SYMBOL_TABLE, "AggregatePlan");
            }
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT lag(a) OVER (ORDER BY x) g FROM sym_t", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final WindowPlan win = find(plan, WindowPlan.class);
                Assert.assertNotNull(win);
                final int colIndex = win.getOutput().getColumnCount() - 1;
                Assert.assertTrue(win.getOutput().isSymbolTableStatic(colIndex));
                win.getOutput().setSymbolTableStatic(colIndex, false);
                assertFails(plan, PlanVerifier.FUNCTION_SYMBOL_TABLE, "WindowPlan");
            }
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT m.ts, first(s.a) g FROM sym_t m WINDOW JOIN sym_t s RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final WindowJoinPlan wj = find(plan, WindowJoinPlan.class);
                Assert.assertNotNull(wj);
                final int colIndex = wj.getOutput().getColumnCount() - 1;
                Assert.assertTrue(wj.getOutput().isSymbolTableStatic(colIndex));
                wj.getOutput().setSymbolTableStatic(colIndex, false);
                assertFails(plan, PlanVerifier.FUNCTION_SYMBOL_TABLE, "WindowJoinPlan");
            }
        });
    }

    @Test
    public void testFunctionSourceShapeMismatchFails() {
        final FunctionSourcePlan source = new FunctionSourcePlan().of(0);
        source.getOutput().add(1, "x", ColumnType.LONG, true);
        assertFails(source, PlanVerifier.SCAN_SHAPE, "FunctionSourcePlan");
    }

    @Test
    public void testSetOperationEncodedSortChoice() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u1 (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u2 (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, k FROM (SELECT ts, k FROM u1 UNION ALL (SELECT max(ts) ts, k FROM u2 GROUP BY k) TIMESTAMP(ts)) ORDER BY ts";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SetOperationPlan op = find(plan, SetOperationPlan.class);
                Assert.assertNotNull(op);
                Assert.assertTrue(op.isMerged());
                Assert.assertNotNull(op.getRightBranchSort());
                Assert.assertEquals(configuration.isSqlOrderBySortEnabled(), op.isEncoded());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT ts, k FROM u1 UNION ALL SELECT ts, k FROM u2",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SetOperationPlan op = find(plan, SetOperationPlan.class);
                Assert.assertNotNull(op);
                Assert.assertFalse(op.isMerged());
                Assert.assertNull(op.getRightBranchSort());
                Assert.assertFalse(op.isEncoded());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testWindowJoinVectorizationAndConstantTrueFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wjm (ts TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE wjs (ts TIMESTAMP, sym SYMBOL, x INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            // Constant-true filters fold to null residual and vectorize slave-only batch aggregates.
            final String[] vectorizedQueries = {
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s ON 1 = 1 RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s ON m.sym = s.sym AND 1 = 1 RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s ON (m.sym = s.sym AND true) AND true RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING"
            };
            for (String sql : vectorizedQueries) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan plan = compiler.getPlanForTesting();
                    final WindowJoinPlan wj = find(plan, WindowJoinPlan.class);
                    Assert.assertNotNull(sql, wj);
                    final WindowJoinStep step = wj.getSteps().getQuick(0);
                    Assert.assertNull(sql, step.getResidualFilter());
                    Assert.assertTrue(sql, step.isVectorized());
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                    step.setAlgorithm(step.getAlgorithm(), false);
                    assertAccessPathsFail(plan, PlanVerifier.WINDOW_JOIN_ALGORITHM, "WindowJoinPlan");
                }
            }
            // Master column in non-decomposable aggregate, non-batch aggregate, non-constant filter, and runtime-constant filter stay non-vectorized.
            final String[] nonVectorizedQueries = {
                    "SELECT m.ts, sum(m.x % s.x) total FROM wjm m WINDOW JOIN wjs s RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, string_agg(s.s, ',') agg FROM wjm m WINDOW JOIN wjs s RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s ON m.x = s.x RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING",
                    "SELECT m.ts, sum(s.x) total FROM wjm m WINDOW JOIN wjs s ON now() > 0 RANGE BETWEEN 1 SECOND PRECEDING AND 0 FOLLOWING"
            };
            for (String sql : nonVectorizedQueries) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan plan = compiler.getPlanForTesting();
                    final WindowJoinPlan wj = find(plan, WindowJoinPlan.class);
                    Assert.assertNotNull(sql, wj);
                    final WindowJoinStep step = wj.getSteps().getQuick(0);
                    Assert.assertFalse(sql, step.isVectorized());
                    if (sql.contains("now()")) {
                        Assert.assertNotNull(sql, step.getResidualFilter());
                    }
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                    step.setAlgorithm(step.getAlgorithm(), true);
                    assertAccessPathsFail(plan, PlanVerifier.WINDOW_JOIN_ALGORITHM, "WindowJoinPlan");
                }
            }
        });
    }

    @Test
    public void testAggregateVectorisedWithoutVectorShape() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT s, max(x) FROM grouped", AggregatePlan.class,
                    aggregate -> aggregate.setAlgorithm(AggregatePlan.Algorithm.VECTORISED), PlanVerifier.AGGREGATE_ALGORITHM);
        });
    }

    @Test
    public void testAlgorithmContradictsNode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (sym SYMBOL INDEX, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, x, sum(x) OVER (ORDER BY x) s FROM sampled", WindowPlan.class,
                    window -> window.setAlgorithm(WindowPlan.Algorithm.STREAMING), PlanVerifier.WINDOW_ALGORITHM);
            assertAlgorithmContradicts("SELECT ts, sym, first(x) f FROM sampled SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    SampleByPlan.class, sample -> sample.setAlgorithm(SampleByPlan.Algorithm.INTERPOLATE), PlanVerifier.SAMPLE_BY_ALGORITHM);
            assertAlgorithmContradicts("SELECT ts, sym, first(x) f FROM sampled SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR", FillPlan.class,
                    fill -> fill.setAlgorithm(FillPlan.Algorithm.SAMPLE_BY_ROWS), PlanVerifier.FILL_ALGORITHM);
        });
    }

    @Test
    public void testAlgorithmUnplanned() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (sym SYMBOL INDEX, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmUnplanned("SELECT ts, x, sum(x) OVER (ORDER BY x) s FROM sampled", WindowPlan.class,
                    window -> window.setAlgorithm(null));
            assertAlgorithmUnplanned("SELECT ts, sym, first(x) f FROM sampled WHERE sym = 'S' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    SampleByPlan.class, sample -> sample.setAlgorithm(null));
            assertAlgorithmUnplanned("SELECT ts, sym, first(x) f FROM sampled SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR", FillPlan.class,
                    fill -> fill.setAlgorithm(null));
        });
    }

    @Test
    public void testBoundedSortPresortedWithoutProvenTimestampOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertPresortedContradicts("SELECT x FROM grouped ORDER BY x LIMIT 5, 10", SortPlan.Algorithm.LIMITED, SortPlan.Algorithm.PRESORTED_LIMITED);
            assertPresortedContradicts("SELECT * FROM generate_series(1.0, 5.0, 1.0) ORDER BY generate_series DESC LIMIT 2",
                    SortPlan.Algorithm.COPIED_LIMITED, SortPlan.Algorithm.PRESORTED_COPIED_LIMITED);
        });
    }

    @Test
    public void testBoundedSortRecordsScanAgainstOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertScanAgainstOrderContradicts("SELECT a.ts, a.id FROM pc a ASOF JOIN pc b ORDER BY a.ts DESC LIMIT 3", true);
            assertScanAgainstOrderContradicts("SELECT a.ts, a.id FROM pc a ASOF JOIN pc b ORDER BY a.ts, a.id LIMIT 3", false);
        });
    }

    @Test
    public void testBoundedSortTopKWithLimitHi() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT x FROM grouped ORDER BY x LIMIT 5, 10", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SortPlan sort = find(plan, SortPlan.class);
                Assert.assertEquals(LimitPlan.Application.SORT, find(plan, LimitPlan.class).getApplication());
                Assert.assertEquals(SortPlan.Algorithm.LIMITED, sort.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                sort.setAlgorithm(SortPlan.Algorithm.LONG_TOP_K);
                assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
            }
        });
    }

    @Test
    public void testBroadSqlSamplePasses() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (sym SYMBOL, bid DOUBLE, ask DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tags (sym SYMBOL, tag STRING, ids DOUBLE[])");
            execute("""
                    INSERT INTO trades VALUES ('a', 1.0, 10, '2024-01-01T00:00:00.000000Z'), ('b', 2.0, 20, '2024-01-01T00:00:01.000000Z'),
                    ('a', 3.0, 30, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("INSERT INTO quotes VALUES ('a', 0.9, 1.1, '2024-01-01T00:00:00.500000Z'), ('b', 1.9, 2.1, '2024-01-01T00:00:01.500000Z')");
            execute("INSERT INTO tags VALUES ('a', 'x', ARRAY[1.0, 2.0]), ('b', 'y', ARRAY[3.0])");
            final String[] queries = {
                    "SELECT * FROM trades",
                    "SELECT sym, price * qty AS notional FROM trades WHERE price > 1 ORDER BY notional DESC LIMIT 2",
                    "SELECT sym, sum(price), count() FROM trades GROUP BY sym ORDER BY sym",
                    "SELECT sym, avg(price), last(ts) FROM trades SAMPLE BY 1s FILL(PREV)",
                    "SELECT sym, max(ts) FROM trades",
                    "SELECT DISTINCT sym FROM trades ORDER BY sym",
                    "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY ts) rn, sum(qty) OVER (ORDER BY ts) running FROM trades",
                    "SELECT t.sym, t.price, q.bid FROM trades t ASOF JOIN quotes q ON sym",
                    "SELECT t.sym, q.ask FROM trades t JOIN quotes q ON t.sym = q.sym WHERE q.ask > 1 AND t.qty > 5",
                    "SELECT t.sym, q.ask FROM trades t LEFT JOIN quotes q ON t.sym = q.sym AND q.bid > 1",
                    "SELECT t.sym, g.tag FROM trades t CROSS JOIN tags g WHERE t.sym = g.sym",
                    "SELECT sym FROM trades UNION SELECT sym FROM quotes ORDER BY 1",
                    "SELECT sym, price FROM trades UNION ALL SELECT sym, bid FROM quotes",
                    "SELECT sym FROM trades WHERE sym IN (SELECT sym FROM quotes WHERE bid > 1)",
                    "SELECT * FROM trades LATEST ON ts PARTITION BY sym",
                    "SELECT sym, price FROM trades ORDER BY ts DESC LIMIT -2",
                    "SELECT t.sym, l.total FROM trades t JOIN LATERAL (SELECT sum(bid) total FROM quotes q WHERE q.sym = t.sym) l ON true",
                    "SELECT t.sym, l.n FROM trades t LEFT JOIN LATERAL (SELECT count() n FROM quotes q WHERE q.sym = t.sym AND q.ask > t.price) l ON true",
                    "SELECT g.sym, u.v FROM tags g, UNNEST(g.ids) AS u(v)",
                    "SELECT * FROM (SELECT sym, sum(price) s FROM trades) WHERE s > 1",
                    "SELECT sym, s + 1 FROM (SELECT sym, sum(qty * 2) s FROM trades GROUP BY sym) ORDER BY sym",
                    "SELECT * FROM trades PIVOT (sum(price) FOR sym IN ('a', 'b'))",
                    "SELECT t.sym, count(q.bid) FROM trades t WINDOW JOIN quotes q RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW",
                    "SELECT sym, first(price), last(price) FROM trades SAMPLE BY 1s ALIGN TO CALENDAR WITH OFFSET '00:30'",
                    "SELECT ts, price FROM trades WHERE ts IN '2024-01-01' AND sym = 'a' ORDER BY ts",
                    "SELECT * FROM (SELECT sym, max(price) - min(price) spread, max(price) top FROM trades WHERE qty > 5 GROUP BY sym) WHERE top > 1",
            };
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String query : queries) {
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(query, factory);
                        verifier.verify(compiler.getPlanForTesting(), PlanStage.REWRITTEN, PASS);
                    }
                }
            }
        });
    }

    @Test
    public void testChoiceUnplanned() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE chosen (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM chosen WHERE a > 1 ORDER BY a", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SortPlan sort = (SortPlan) find(plan, SortPlan.class);
                final ScanPlan scan = (ScanPlan) find(plan, ScanPlan.class);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                final SortPlan.Algorithm algorithm = sort.getAlgorithm();
                sort.setAlgorithm(null);
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                assertAccessPathsFail(plan, PlanVerifier.CHOICE_UNPLANNED, "SortPlan");
                sort.setAlgorithm(algorithm);
                final FilterPlan.Algorithm residualAlgorithm = scan.getResidualAlgorithm();
                Assert.assertNotNull(residualAlgorithm);
                scan.setResidualAlgorithm(null);
                assertAccessPathsFail(plan, PlanVerifier.CHOICE_UNPLANNED, "ScanPlan");
                scan.setResidualAlgorithm(residualAlgorithm);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testColumnType() {
        final FunctionSourcePlan source = source();
        assertFails(filter(source, column(1, ColumnType.BOOLEAN)), PlanVerifier.COLUMN_TYPE, "FilterPlan");
    }

    @Test
    public void testCopyFact() {
        final FunctionSourcePlan source = source();
        final FilterPlan original = filter(source, OuterColumnExpression.FACTORY.newInstance().of(9, ColumnType.BOOLEAN, 0));
        final FilterPlan copy = filter(source, column(5, ColumnType.BOOLEAN));
        final IntIntHashMap renamedIds = new IntIntHashMap();
        renamedIds.put(9, 5);
        final PlanFactRecorder sourceFacts = new PlanFactRecorder();
        final PlanFactRecorder copiedFacts = new PlanFactRecorder();
        sourceFacts.rename(renamedIds);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);
        original.setAlgorithm(FilterPlan.Algorithm.SERIAL);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "algorithm", "FilterPlan");
        copy.setAlgorithm(FilterPlan.Algorithm.SERIAL);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

        final AggregatePlan producer = AggregatePlan.FACTORY.newInstance().of(source, 0);
        final AggregatePlan producerCopy = AggregatePlan.FACTORY.newInstance().of(source, 0);
        sourceFacts.pair(producer, producerCopy);
        final DomainReadPlan read = DomainReadPlan.FACTORY.newInstance().of(producer, 0);
        final DomainReadPlan readCopy = DomainReadPlan.FACTORY.newInstance().of(producerCopy, 0);
        PlanVerifier.verifyCopy(read, readCopy, sourceFacts, copiedFacts);
        readCopy.setProducer(producer);
        assertCopyFails(read, readCopy, sourceFacts, copiedFacts, "producer", "DomainReadPlan");
    }

    @Test
    public void testCopyJoinStepFact() {
        // A copy of a join step that loses its decorrelation mark or a physical choice fails, and so does one whose
        // choice names a step other than the copy of the step the source's choice names
        final JoinPlan original = join(source(), source());
        final JoinPlan copy = join(source(), source());
        final JoinInput master = original.getInputs().getQuick(0);
        final JoinInput masterCopy = copy.getInputs().getQuick(0);
        final JoinInput step = original.getInputs().getQuick(1);
        final JoinInput stepCopy = copy.getInputs().getQuick(1);
        final PlanFactRecorder sourceFacts = new PlanFactRecorder();
        final PlanFactRecorder copiedFacts = new PlanFactRecorder();
        sourceFacts.pair(master, masterCopy);
        sourceFacts.pair(step, stepCopy);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

        step.setDecorrelated(true);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "isDecorrelated", "JoinPlan");
        stepCopy.setDecorrelated(true);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

        final int reads = PlanToFactoryRules.KEY_TABLE_PER_MASTER_ROW | PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW;
        step.setKeyTable(master, reads);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "keyTableReads", "JoinPlan");
        stepCopy.setKeyTable(master, reads);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "keyTableStep", "JoinPlan");
        stepCopy.setKeyTable(masterCopy, PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "keyTableReads", "JoinPlan");
        stepCopy.setKeyTable(masterCopy, reads);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

        step.setNullKeyMatch(NullKeyMatch.PER_SLAVE_ROW);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "nullKeyMatch", "JoinPlan");
        stepCopy.setNullKeyMatch(NullKeyMatch.PER_MASTER_ROW);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "nullKeyMatch", "JoinPlan");
        stepCopy.setNullKeyMatch(NullKeyMatch.PER_SLAVE_ROW);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

        final BoundExpression gate = column(1, ColumnType.BOOLEAN);
        step.setNullKeyGate(master, gate, FilterPlan.Algorithm.PARALLEL, true);
        stepCopy.setNullKeyGate(masterCopy, gate, FilterPlan.Algorithm.PARALLEL, false);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "isNullKeyGateJitEligible", "JoinPlan");
        stepCopy.setNullKeyGate(masterCopy, gate, FilterPlan.Algorithm.SERIAL, true);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "nullKeyGateAlgorithm", "JoinPlan");
        stepCopy.setNullKeyGate(master, gate, FilterPlan.Algorithm.PARALLEL, true);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "nullKeyGateStep", "JoinPlan");
        stepCopy.setNullKeyGate(masterCopy, gate, FilterPlan.Algorithm.PARALLEL, true);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);
    }

    @Test
    public void testCopyPushdownFact() {
        final FunctionSourcePlan original = source();
        final FunctionSourcePlan copy = source();
        final PlanFactRecorder sourceFacts = new PlanFactRecorder();
        final PlanFactRecorder copiedFacts = new PlanFactRecorder();
        original.getPushdown().addCondition(1, PushdownFilterCondition.OP_GE, TemporalReading.CEIL, false, 0);
        copy.getPushdown().addCondition(1, PushdownFilterCondition.OP_GE, TemporalReading.CEIL, true, 0);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "isPushdownNullMatching", "FunctionSourcePlan");
        copy.getPushdown().clear();
        copy.getPushdown().addCondition(1, PushdownFilterCondition.OP_GE, TemporalReading.FLOOR, false, 0);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "pushdownReadings", "FunctionSourcePlan");
        copy.getPushdown().clear();
        copy.getPushdown().addCondition(1, PushdownFilterCondition.OP_GE, TemporalReading.CEIL, false, 0);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);
    }

    @Test
    public void testCopyReadsInput() {
        // A source read of an input of the join stands in the copy for the input's subtree, but not a read of another
        // input; the join still compares fact by fact
        final JoinPlan original = join(source(), source(3, 4));
        final JoinPlan copy = join(source(), sourceRead(original.getInputs().getQuick(1)));
        final IntIntHashMap renamedIds = new IntIntHashMap();
        renamedIds.put(3, 5);
        renamedIds.put(4, 6);
        final PlanFactRecorder sourceFacts = new PlanFactRecorder();
        final PlanFactRecorder copiedFacts = new PlanFactRecorder();
        sourceFacts.rename(renamedIds);
        PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);
        copy.setLeadingCrossJoinFixed(true);
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "isLeadingCrossJoinFixed", "JoinPlan");
        copy.setLeadingCrossJoinFixed(false);
        copy.getInputs().getQuick(1).setInput(sourceRead(original.getInputs().getQuick(0)));
        assertCopyFails(original, copy, sourceFacts, copiedFacts, "recordSchema", "FunctionSourcePlan");
    }

    @Test
    public void testCopyRequirementFact() throws Exception {
        // A copy of a source or a call that drops or alters a requirement fact fails; one whose fact is equal passes.
        assertMemoryLeak(() -> {
            final PlanFactRecorder sourceFacts = new PlanFactRecorder();
            final PlanFactRecorder copiedFacts = new PlanFactRecorder();
            final FunctionSourcePlan original = source();
            final FunctionSourcePlan copy = source();
            original.setAdministrativeFact(RequirementFact.administrative("admin_cursor", 7, false));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "administrativeFact", "FunctionSourcePlan");
            copy.setAdministrativeFact(RequirementFact.administrative("admin_cursor", 7, true));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "administrativeFact", "FunctionSourcePlan");
            copy.setAdministrativeFact(RequirementFact.administrative("admin_cursor", 8, false));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "administrativeFact", "FunctionSourcePlan");
            copy.setAdministrativeFact(RequirementFact.administrative("admin_other", 7, false));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "administrativeFact", "FunctionSourcePlan");
            copy.setAdministrativeFact(RequirementFact.nonDeterministic("admin_cursor", 7));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "administrativeFact", "FunctionSourcePlan");
            copy.setAdministrativeFact(RequirementFact.administrative("admin_cursor", 7, false));
            PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

            original.setNonDeterministicFact(RequirementFact.nonDeterministic("now", 3));
            assertCopyFails(original, copy, sourceFacts, copiedFacts, "nonDeterministicFact", "FunctionSourcePlan");
            copy.setNonDeterministicFact(original.getNonDeterministicFact());
            PlanVerifier.verifyCopy(original, copy, sourceFacts, copiedFacts);

            execute("CREATE TABLE fact_predicate (a INT, b INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM fact_predicate WHERE a = b", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final FunctionExpression comparison = (FunctionExpression) find(compiler.getPlanForTesting(), FilterPlan.class).getPredicate();
                final FunctionExpression call = FunctionExpression.FACTORY.newInstance().of(comparison, comparison.getPosition())
                        .setAdministrativeFact(RequirementFact.administrative("admin_scalar", 5, false));
                final FunctionExpression callCopy = FunctionExpression.FACTORY.newInstance().of(call, call.getPosition());
                Assert.assertSame(call.getAdministrativeFact(), callCopy.getAdministrativeFact());
                PlanVerifier.verifyCopy(filter(original, call), filter(copy, callCopy), sourceFacts, copiedFacts);
                callCopy.setAdministrativeFact(null);
                assertCopyFails(filter(original, call), filter(copy, callCopy), sourceFacts, copiedFacts, "read", "FilterPlan");

                final ConstantExpression folded = ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0)
                        .withAdministrativeFact(call.getAdministrativeFact());
                final ConstantExpression foldedCopy = ConstantExpression.FACTORY.newInstance().of(folded, null);
                Assert.assertSame(folded.getAdministrativeFact(), foldedCopy.getAdministrativeFact());
                Assert.assertNull(RequirementFact.firstAdministrative(ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0)));
                Assert.assertSame(folded.getAdministrativeFact(), RequirementFact.firstAdministrative(foldedCopy));
            }
        });
    }

    @Test
    public void testDecorrelationCarrier() {
        final JoinPlan inner = join(source(), source(5, 6));
        final JoinInput right = inner.getInputs().getQuick(1);
        right.setJoinType(JoinKind.RIGHT_OUTER);
        carriers.add(right, 5);
        final JoinPlan outer = join(source(10, 11), inner);
        final JoinInput step = outer.getInputs().getQuick(1);
        carriers.add(step, 5);
        verifier.recordBarrierJoins(outer);
        verifier.verifyDecorrelation(outer, PASS, carriers);
        carriers.add(step, 1);
        verifier.recordBarrierJoins(outer);
        try {
            verifier.verifyDecorrelation(outer, PASS, carriers);
            Assert.fail("expected " + PlanVerifier.DECORRELATION_CARRIER);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.DECORRELATION_CARRIER);
            TestUtils.assertContains(e.getMessage(), " at JoinPlan position ");
            TestUtils.assertContains(e.getMessage(), "after " + PASS);
        }
    }

    @Test
    public void testDecorrelationCarrierOfLeftStepKeyedOnPrefixCarrier() {
        // the LEFT step matches per outer row through carrier 1 of its master and null-extends its own columns: only
        // its own carrier 5 stops holding the outer value, its column 6 holds the value the step joins or NULL
        final JoinPlan inner = join(source(), source(5, 6));
        final JoinInput left = inner.getInputs().getQuick(1);
        left.setJoinType(JoinKind.LEFT_OUTER);
        carriers.add(left, 1);
        carriers.add(left, 5);
        final JoinPlan outer = join(source(10, 11), inner);
        final JoinInput step = outer.getInputs().getQuick(1);
        carriers.add(step, 6);
        verifier.recordBarrierJoins(outer);
        verifier.verifyDecorrelation(outer, PASS, carriers);
        carriers.add(step, 5);
        verifier.recordBarrierJoins(outer);
        try {
            verifier.verifyDecorrelation(outer, PASS, carriers);
            Assert.fail("expected " + PlanVerifier.DECORRELATION_CARRIER);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.DECORRELATION_CARRIER);
        }
    }

    @Test
    public void testDecorrelationCarrierUnresolved() {
        final JoinPlan join = join(source(), source(5, 6));
        carriers.add(join.getInputs().getQuick(1), 9);
        verifier.recordBarrierJoins(join);
        assertDecorrelationFails(join, PlanVerifier.DECORRELATION_CARRIER_UNRESOLVED + " [column id 9]", "JoinPlan");
    }

    @Test
    public void testDecorrelationStepLost() {
        final JoinPlan join = join(source(), source(5, 6));
        final JoinInput step = join.getInputs().getQuick(1);
        step.setJoinType(JoinKind.LEFT_OUTER);
        verifier.recordBarrierJoins(join);
        verifier.verifyDecorrelation(join, PASS, carriers);
        verifier.recordBarrierJoins(join);
        join.getInputs().setQuick(1, JoinInput.FACTORY.newInstance().of(step.getInput(), JoinKind.LEFT_OUTER, "s", 0));
        assertDecorrelationFails(join, PlanVerifier.DECORRELATION_STEP_LOST, "JoinPlan");
    }

    @Test
    public void testDependentStepSurvivesDecorrelation() {
        final JoinPlan join = join(source(), source(5, 6));
        join.getInputs().getQuick(1).setDependent(true);
        verifier.verify(join, PlanStage.BOUND, BINDING);
        assertFails(join, PlanVerifier.DEPENDENT_STEP, "JoinPlan");
    }

    @Test
    public void testDistinctAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dt (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT DISTINCT ts, v, max(v) OVER () m FROM dt", DistinctPlan.class, distinct -> {
                Assert.assertEquals(DistinctPlan.Algorithm.TIME_SERIES, distinct.getAlgorithm());
                distinct.setAlgorithm(DistinctPlan.Algorithm.HASH);
            }, PlanVerifier.DISTINCT_ALGORITHM);
            assertAlgorithmContradicts("SELECT DISTINCT v, max(v) OVER () m FROM dt", DistinctPlan.class, distinct -> {
                Assert.assertEquals(DistinctPlan.Algorithm.HASH, distinct.getAlgorithm());
                distinct.setAlgorithm(DistinctPlan.Algorithm.TIME_SERIES);
            }, PlanVerifier.DISTINCT_ALGORITHM);
            assertAlgorithmUnplanned("SELECT DISTINCT v, max(v) OVER () m FROM dt", DistinctPlan.class, distinct -> distinct.setAlgorithm(null));
            assertAlgorithmContradicts("SELECT DISTINCT ts, v, max(v) OVER () m FROM ((SELECT ts, v FROM dt UNION ALL SELECT ts, v FROM dt) TIMESTAMP(ts))",
                    DistinctPlan.class, distinct -> {
                        Assert.assertEquals(DistinctPlan.Algorithm.HASH, distinct.getAlgorithm());
                        distinct.setAlgorithm(DistinctPlan.Algorithm.TIME_SERIES);
                    }, PlanVerifier.DISTINCT_ALGORITHM);
        });
    }

    @Test
    public void testDomainRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("""
                            SELECT o.id, l.v FROM o JOIN LATERAL (
                                SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                                UNION ALL
                                SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                            ) l
                            """, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final DomainReadPlan read = find(plan, DomainReadPlan.class);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                final AggregatePlan producer = read.getProducer();
                final AggregatePlan.Algorithm algorithm = producer.getAlgorithm();
                read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
                assertFails(plan, PlanVerifier.DOMAIN_READ_ALGORITHM, "DomainReadPlan");
                producer.setAlgorithm(null);
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                read.setAlgorithm(ReadPlan.Algorithm.SHARED);
                assertFails(plan, PlanVerifier.DOMAIN_READ_ALGORITHM, "DomainReadPlan");
                producer.setAlgorithm(algorithm);

                final IntList producerIds = read.getTargetColumnIds();
                final int producerId = producerIds.getQuick(1);
                producerIds.setQuick(1, producerIds.getQuick(0));
                assertFails(plan, PlanVerifier.DOMAIN_READ_COLUMNS, "DomainReadPlan");
                producerIds.setQuick(1, producerId);

                final AggregatePlan outside = AggregatePlan.FACTORY.newInstance().of(producer.getChild(), producer.getPosition());
                outside.getGroupingExpressions().addAll(producer.getGroupingExpressions());
                outside.getOutput().copyFrom(producer.getOutput());
                outside.setFactory(producer.getFactory());
                outside.setAlgorithm(producer.getAlgorithm());
                outside.setSharedConsumerCount(producer.getSharedConsumerCount());
                outside.addReader();
                forgetStage(plan);
                read.setProducer(outside);
                assertFails(plan, PlanVerifier.DOMAIN_READ_PRODUCER, "DomainReadPlan");
                read.setProducer(producer);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testDomainReadRegeneratedSharedReader() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE items (sym SYMBOL, id INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("""
                            SELECT g.s, l.id FROM (SELECT sym s, count() c FROM trades GROUP BY sym) g
                            CROSS JOIN LATERAL (
                                SELECT i.id FROM items i WHERE i.sym = g.s AND i.id > g.c
                                UNION ALL
                                SELECT k.id FROM items k WHERE k.sym = g.s AND k.id > g.c
                            ) l
                            """, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final DomainReadPlan read = find(plan, DomainReadPlan.class);
                Assert.assertNotNull(read);
                final AggregatePlan producer = read.getProducer();
                final SourceReadPlan sourceRead = find(producer, SourceReadPlan.class);
                Assert.assertNotNull(sourceRead);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, sourceRead.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                final AggregatePlan.Algorithm algorithm = producer.getAlgorithm();
                producer.setAlgorithm(null);
                read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
                assertFails(plan, PlanVerifier.DOMAIN_READ_ALGORITHM, "DomainReadPlan");
                producer.setAlgorithm(algorithm);
                read.setAlgorithm(ReadPlan.Algorithm.SHARED);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testDomainReadReleasedBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("CREATE TABLE c (id INT, x INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("""
                            SELECT o.id, l.v FROM o JOIN LATERAL (
                                SELECT t.v FROM (
                                    SELECT a.id v FROM a WHERE a.x <= o.x
                                    UNION ALL
                                    SELECT b.id v FROM b WHERE b.id <= o.id
                                ) t
                                JOIN (SELECT c.id w FROM c WHERE c.x <= o.id) u ON u.w = t.v
                            ) l
                            """, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SetOperationPlan operation = find(plan, SetOperationPlan.class);
                Assert.assertNotNull(operation);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                operation.of(operation.getLeft(), operation.getRight(), SetOperationKind.EXCEPT_ALL, operation.getPosition(),
                        operation.getRightPosition(), operation.isSymbolRestorationRequired());
                assertFails(plan, PlanVerifier.DOMAIN_READ_RELEASED, "DomainReadPlan");
                operation.of(operation.getLeft(), operation.getRight(), SetOperationKind.UNION_ALL, operation.getPosition(),
                        operation.getRightPosition(), operation.isSymbolRestorationRequired());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testDuplicateColumnId() {
        final FunctionSourcePlan source = source();
        source.getOutput().add(1, "again", ColumnType.LONG, true);
        assertFails(source, PlanVerifier.DUPLICATE_COLUMN_ID, "FunctionSourcePlan");
    }

    @Test
    public void testExpressionShared() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE shared_node (a INT, b INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM shared_node WHERE a = b", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                LogicalPlan node = plan;
                while (!(node instanceof FilterPlan)) {
                    node = node.inputAt(0);
                }
                final FunctionExpression predicate = (FunctionExpression) ((FilterPlan) node).getPredicate();
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                predicate.getArguments().setQuick(1, predicate.argumentAt(0));
                assertFails(plan, PlanVerifier.EXPRESSION_SHARED, "ScanPlan");
            }
        });
    }

    @Test
    public void testExpressionSharedCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE shared_cursor (a INT, ts TIMESTAMP) TIMESTAMP(ts)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT a FROM shared_cursor WHERE a > 0 AND ts > (SELECT min(ts) FROM shared_cursor)",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                LogicalPlan node = plan;
                while (!(node instanceof FilterPlan)) {
                    node = node.inputAt(0);
                }
                final FunctionExpression predicate = (FunctionExpression) ((FilterPlan) node).getPredicate();
                final FunctionExpression comparison = (FunctionExpression) predicate.argumentAt(1);
                Assert.assertTrue(comparison.argumentAt(1) instanceof CursorExpression);
                comparison.getArguments().setQuick(0, comparison.argumentAt(1));
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
            }
        });
    }

    @Test
    public void testFillAlgorithmOverSampleByRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, sym, first(x) f FROM grouped SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    FillPlan.class, fill -> {
                        Assert.assertEquals(FillPlan.Algorithm.SAMPLE_BY_ROWS, fill.getAlgorithm());
                        fill.setAlgorithm(FillPlan.Algorithm.SORTED);
                    }, PlanVerifier.FILL_ALGORITHM);
        });
    }

    @Test
    public void testFillInputOrderWithoutProvenBucketOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sorted = "SELECT g1.ts, g1.sym, first(g1.x) f FROM grouped g1 ASOF JOIN grouped g2 SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR";
            assertAlgorithmContradicts(sorted, FillPlan.class, fill -> {
                Assert.assertEquals(FillPlan.Algorithm.SORTED, fill.getAlgorithm());
                fill.setAlgorithm(FillPlan.Algorithm.INPUT_ORDER);
            }, PlanVerifier.FILL_ALGORITHM);
            assertAlgorithmContradicts("SELECT ts, sym, first(x) f FROM grouped SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR", FillPlan.class, fill -> {
                Assert.assertEquals(FillPlan.Algorithm.INPUT_ORDER, fill.getAlgorithm());
                Assert.assertNull(fill.getSortAlgorithm());
                fill.setAlgorithm(FillPlan.Algorithm.INPUT_ORDER, SortPlan.Algorithm.LIGHT);
            }, PlanVerifier.FILL_ALGORITHM);
            assertAlgorithmContradicts(sorted, FillPlan.class, fill -> fill.setAlgorithm(FillPlan.Algorithm.SORTED, null), PlanVerifier.FILL_ALGORITHM);
            assertAlgorithmContradicts(sorted, FillPlan.class,
                    fill -> fill.setAlgorithm(FillPlan.Algorithm.SORTED, SortPlan.Algorithm.LIMITED), PlanVerifier.FILL_ALGORITHM);
        });
    }

    @Test
    public void testFillTimestamp() {
        final FunctionSourcePlan source = source();
        source.getOutput().add(3, "ts", ColumnType.TIMESTAMP, true);
        source.getSourceColumnIndexes().add(2);
        final FillPlan fill = FillPlan.FACTORY.newInstance().of(source, 5);
        fill.setTimestampColumnId(3);
        fill.getOutput().copyFrom(source.getOutput());
        assertFails(fill, PlanVerifier.FILL_TIMESTAMP, "FillPlan");
        fill.deriveOutput();
        Assert.assertEquals(2, fill.getOutput().getTimestampIndex());
        verifier.verify(fill, PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testFilterAlgorithmWithoutChoice() {
        final FunctionSourcePlan source = source();
        final FilterPlan filter = filter(source, ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0));
        verifier.verify(filter, PlanStage.REWRITTEN, PASS);
        filter.setAlgorithm(FilterPlan.Algorithm.SERIAL);
        assertFails(filter, PlanVerifier.FILTER_ALGORITHM, "FilterPlan");
    }

    @Test
    public void testFilterShapeContradictsPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fs (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM (SELECT x, count() c FROM fs GROUP BY x ORDER BY x LIMIT 3) WHERE abs(-1) = 2",
                    FilterPlan.class, filter -> {
                        Assert.assertEquals(FilterPlan.Algorithm.FOLDED_FALSE, filter.getAlgorithm());
                        filter.setAlgorithm(FilterPlan.Algorithm.SERIAL);
                    }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmContradicts("SELECT * FROM (SELECT x, count() c FROM fs GROUP BY x ORDER BY x LIMIT 3) WHERE c > 0",
                    FilterPlan.class, filter -> {
                        Assert.assertEquals(FilterPlan.Algorithm.SERIAL, filter.getAlgorithm());
                        filter.setAlgorithm(FilterPlan.Algorithm.GATE);
                    }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmContradicts("SELECT ts, x FROM fs WHERE now() > '2000-01-01'", ScanPlan.class, scan -> {
                Assert.assertEquals(FilterPlan.Algorithm.GATE, scan.getResidualAlgorithm());
                scan.setResidualAlgorithm(FilterPlan.Algorithm.PARALLEL);
            }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmContradicts("SELECT * FROM fs a JOIN fs b ON a.x = b.x AND a.ts < b.ts", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(FilterPlan.Algorithm.SERIAL, step.getFilterAlgorithm());
                step.setFilterAlgorithm(FilterPlan.Algorithm.FOLDED_TRUE);
            }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmUnplanned("SELECT * FROM (SELECT x, count() c FROM fs GROUP BY x ORDER BY x LIMIT 3) WHERE c > 0", FilterPlan.class,
                    filter -> filter.setAlgorithm(null));
        });
    }

    @Test
    public void testFilterWindowKeepFlagWithoutKeepFlag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM (SELECT ts, x, sum(x) OVER (ORDER BY x) s FROM grouped) WHERE s > 1", FilterPlan.class,
                    filter -> {
                        Assert.assertNotNull(filter.getAlgorithm());
                        filter.setAlgorithm(FilterPlan.Algorithm.WINDOW_KEEP_FLAG);
                    }, PlanVerifier.FILTER_ALGORITHM);
        });
    }

    @Test
    public void testJitEligibilityContradictsFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fj (ts TIMESTAMP, x LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            assertAlgorithmContradicts("SELECT * FROM (SELECT x, count() c FROM fj GROUP BY x ORDER BY x LIMIT 3) WHERE c > 0",
                    FilterPlan.class, filter -> {
                        Assert.assertEquals(FilterPlan.Algorithm.SERIAL, filter.getAlgorithm());
                        Assert.assertFalse(filter.isJitEligible());
                        filter.setJitEligible(true);
                    }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmContradicts("SELECT ts, x FROM fj WHERE now() > '2000-01-01'", ScanPlan.class, scan -> {
                Assert.assertEquals(FilterPlan.Algorithm.GATE, scan.getResidualAlgorithm());
                Assert.assertFalse(scan.isResidualJitEligible());
                scan.setResidualJitEligible(true);
            }, PlanVerifier.FILTER_ALGORITHM);
            assertAlgorithmContradicts("SELECT * FROM fj WHERE x > rnd_long() LATEST ON ts PARTITION BY s", ScanPlan.class, scan -> {
                Assert.assertNotNull(scan.getResidual());
                Assert.assertFalse(scan.isResidualJitEligible());
                scan.setResidualJitEligible(true);
            }, PlanVerifier.FILTER_ALGORITHM);
            sqlExecutionContext.setParallelFilterEnabled(false);
            assertAlgorithmContradicts("SELECT ts, x FROM fj WHERE x > 1", ScanPlan.class, scan -> {
                Assert.assertEquals(FilterPlan.Algorithm.SERIAL, scan.getResidualAlgorithm());
                Assert.assertFalse(scan.isResidualJitEligible());
                scan.setResidualJitEligible(true);
            }, PlanVerifier.FILTER_ALGORITHM);
        });
    }

    @Test
    public void testJitEligibilityFollowsExecutionContext() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fj (ts TIMESTAMP, x LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO fj VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 'ab'),
                        ('2024-01-01T00:00:01.000000Z', 2, 'b'),
                        ('2024-01-01T00:00:02.000000Z', 3, 'ab')""");
            final String greater = """
                    ts\tx\ts
                    2024-01-01T00:00:01.000000Z\t2\tb
                    2024-01-01T00:00:02.000000Z\t3\tab
                    """;
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED}) {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    final boolean isJitEnabled = jitMode != SqlJitMode.JIT_MODE_DISABLED && JitUtil.isJitSupported();
                    final boolean isJitEligible = isParallel && isJitEnabled;
                    final String javaFilter = isParallel ? "Async Filter workers: 1" : "Filter filter: ";
                    assertResidualJit("SELECT * FROM fj WHERE x > 1", isJitEligible,
                            isJitEligible ? "Async JIT Filter workers: 1" : javaFilter, greater);
                    // the JIT declines length(), so the generator falls back to the Java filter the plan shows
                    assertResidualJit("SELECT * FROM fj WHERE length(s) > 1", isJitEligible, javaFilter, """
                            ts\tx\ts
                            2024-01-01T00:00:00.000000Z\t1\tab
                            2024-01-01T00:00:02.000000Z\t3\tab
                            """);
                    assertResidualJit("SELECT * FROM fj WHERE x > 1 LATEST ON ts PARTITION BY s", isJitEnabled, null, greater);
                }
            }
        });
    }

    @Test
    public void testJoinAlgorithmUnplanned() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a.ts, b.v FROM a ASOF JOIN b", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final JoinInput step = find(plan, JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, step.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                step.setAlgorithm(null);
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                assertAccessPathsFail(plan, PlanVerifier.CHOICE_UNPLANNED, "JoinPlan");
            }
        });
    }

    @Test
    public void testJoinBuildSide() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bs_a (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE bs_b (k INT, x INT)");
            execute("CREATE TABLE bs_c (k INT)");
            // A consumer reads the order of the master, which then drives the join.
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a.ts, b.x FROM bs_a a JOIN bs_b b ON a.k = b.k ORDER BY a.ts",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final JoinInput step = find(compiler.getPlanForTesting(), JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertEquals(BuildSide.FIXED_MASTER, step.getBuildSide());
                Assert.assertFalse(step.isMasterOrderLost());
            }
            // A FULL join hashes the smaller input at execution, as its master supports random access; a master fixed by
            // a consumer is for INNER joins only.
            assertAlgorithmContradicts("SELECT a.x, b.x FROM bs_a a FULL JOIN bs_b b ON a.k = b.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                step.setBuildSide(BuildSide.FIXED_MASTER);
            }, PlanVerifier.JOIN_BUILD_SIDE);
            // So does a FULL join keyed by the equality a later INNER join implies.
            assertAlgorithmContradicts("SELECT a.x, b.x FROM bs_a a FULL JOIN bs_b b ON b.x > 1 JOIN bs_c c ON a.k = c.k AND b.k = c.k",
                    JoinPlan.class, join -> {
                        final JoinInput step = join.getOrderedInputs().getQuick(1);
                        Assert.assertEquals(JoinNullExtension.BY_ON_RESIDUAL, step.getNullExtension());
                        Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                        step.setBuildSide(BuildSide.SLAVE);
                        step.setSlaveNullKeyCheck(null);
                    }, PlanVerifier.JOIN_BUILD_SIDE);
            // A FULL join over a master without random access hashes its slave.
            assertAlgorithmContradicts("SELECT a.x, b.x FROM (SELECT * FROM bs_a UNION ALL SELECT * FROM bs_a) a FULL JOIN bs_b b ON a.k = b.k",
                    JoinPlan.class, join -> {
                        final JoinInput step = join.getOrderedInputs().getQuick(1);
                        Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                        Assert.assertEquals(BuildSide.SLAVE, step.getBuildSide());
                        step.setBuildSide(BuildSide.SMALLER);
                    }, PlanVerifier.JOIN_BUILD_SIDE);
            // Both tables bound their inputs, and the master supports random access, so the plan picks the input to hash.
            assertAlgorithmContradicts("SELECT a.x, b.x FROM bs_a a JOIN bs_b b ON a.k = b.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertTrue(step.isMasterOrderLost());
                Assert.assertEquals(BuildSide.SLAVE, step.getBuildSide());
                step.setBuildSide(BuildSide.SMALLER);
            }, PlanVerifier.JOIN_BUILD_SIDE);
            // No table bounds the rows of long_sequence(), so execution picks the input to hash.
            assertAlgorithmContradicts("SELECT a.x, l.x FROM bs_a a JOIN (SELECT x::INT k, x::INT x FROM long_sequence(3)) l ON a.k = l.k",
                    JoinPlan.class, join -> {
                        final JoinInput step = join.getOrderedInputs().getQuick(1);
                        Assert.assertTrue(step.isMasterOrderLost());
                        Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                        step.setBuildSide(BuildSide.SLAVE);
                    }, PlanVerifier.JOIN_BUILD_SIDE);
            bindVariableService.setLong("n", 2);
            bindVariableService.setLong("m", 2);
            // The LIMIT never holds more rows than bs_b, which holds no more rows than bs_a, so the plan hashes it.
            assertAlgorithmContradicts("SELECT a.x, l.x FROM bs_a a JOIN (SELECT k, x FROM bs_b LIMIT :n) l ON a.k = l.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(BuildSide.SLAVE, step.getBuildSide());
                step.setBuildSide(BuildSide.MASTER);
            }, PlanVerifier.JOIN_BUILD_SIDE);
            // LIMITs of two bind variables bound the inputs, so execution picks the input to hash.
            assertAlgorithmContradicts("SELECT a.x, l.x FROM (SELECT k, x FROM bs_a LIMIT :m) a JOIN (SELECT k, x FROM bs_b LIMIT :n) l ON a.k = l.k",
                    JoinPlan.class, join -> {
                        final JoinInput step = join.getOrderedInputs().getQuick(1);
                        Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                        step.setBuildSide(BuildSide.SLAVE);
                    }, PlanVerifier.JOIN_BUILD_SIDE);
            final String union = "(SELECT k, x FROM bs_b UNION ALL SELECT k, x FROM bs_b)";
            // A full-fat hash join of a slave without random access always hashes its slave.
            assertAlgorithmContradicts("SELECT b.x, u.x FROM bs_b b JOIN " + union + " u ON b.k = u.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.HASH, step.getAlgorithm());
                step.setBuildSide(BuildSide.SLAVE);
            }, PlanVerifier.JOIN_BUILD_SIDE);
            // A LIMIT bounds the rows of the union, which cannot be read back by row id to be hashed.
            assertAlgorithmContradicts("SELECT u.x, b.x FROM (SELECT * FROM " + union + " LIMIT 3) u JOIN bs_b b ON u.k = b.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                Assert.assertEquals(BuildSide.FIXED_MASTER, step.getBuildSide());
                step.setBuildSide(BuildSide.MASTER);
            }, PlanVerifier.JOIN_BUILD_SIDE);
            // The parallel filter of the master returns the last master rows that the negative LIMIT reads in master
            // order.
            execute("CREATE TABLE bs_m (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT m.i, b.x FROM bs_m m JOIN bs_b b ON m.i = b.k WHERE m.i > 0 LIMIT -1",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                Assert.assertEquals(LimitPlan.Application.MASTER_SUFFIX, find(plan, LimitPlan.class).getApplication());
                final JoinInput step = find(plan, JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertEquals(BuildSide.FIXED_MASTER, step.getBuildSide());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                step.setBuildSide(BuildSide.SLAVE);
                assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
            }
            // The parallel filter of the master counts the rows of UNNEST for the LIMIT that reads its last rows.
            execute("CREATE TABLE bs_u (i INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT u.i, e.v FROM bs_u u, UNNEST(u.arr) e(v) WHERE u.i > 0 LIMIT -1",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final LimitPlan limit = find(plan, LimitPlan.class);
                final ScanPlan scan = find(plan, ScanPlan.class);
                Assert.assertEquals(LimitPlan.Application.MASTER_SUFFIX, limit.getApplication());
                Assert.assertSame(find(plan, JoinPlan.class).getOrderedInputs().getQuick(1).getUnnest(), scan.getCountedUnnest());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                scan.readMasterSuffix(limit, null);
                assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
                scan.readMasterSuffix(null, null);
                assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
                limit.setApplication(LimitPlan.Application.OPERATOR);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
            execute("INSERT INTO bs_a VALUES (1, 1, '2024-01-01'), (2, 2, '2024-01-01')");
            execute("INSERT INTO bs_b VALUES (1, 1), (2, 2), (3, 3)");
            // The filter may leave fewer rows of bs_b than bs_a holds, so execution picks the input to hash.
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a.x, l.x FROM bs_a a JOIN (SELECT k, x FROM bs_b WHERE x > 1) l ON a.k = l.k",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final JoinInput step = find(plan, JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertTrue(step.isMasterOrderLost());
                Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testJoinFullFatTemporalOverVarSizeSlaveColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (ts TIMESTAMP, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT a.ts, b.s FROM a ASOF JOIN b", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.FULL_FAT_TEMPORAL);
            }, PlanVerifier.JOIN_SLAVE_VALUE_TYPE);
        });
    }

    @Test
    public void testJoinMarkoutOverOtherMasterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP, other_ts TIMESTAMP) TIMESTAMP(order_ts)");
            assertAlgorithmContradicts("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, other_ts, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs
                    """, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.MARKOUT, step.getAlgorithm());
                final OutputSchema master = join.getOrderedInputs().getQuick(0).getOutput();
                step.setMarkout(master.getColumnId(master.getColumnIndexQuiet("other_ts")), step.getMarkoutSequenceColumnId());
            }, PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinMarkoutOverTemporalStep() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            assertAlgorithmContradicts("SELECT a.ts, b.v FROM a ASOF JOIN b", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.MARKOUT);
            }, PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinCacheOfFilteredSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE jc_b (k INT)");
            execute("CREATE TABLE jc_c (k INT)");
            // a FULL step reads its slave once per master row it cannot skip, and a scan reads its rows again cheaply
            assertAlgorithmContradicts("SELECT * FROM jc_b CROSS JOIN (SELECT * FROM jc_c WHERE k > 1)", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(RowCopy.JOIN_CACHE, step.getInput().getOutputCopy());
                Assert.assertTrue(PlanToFactoryRules.isRewindRecomputingRows(step.getInput()));
                step.setJoinType(JoinKind.FULL_OUTER);
            }, PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts("SELECT * FROM jc_b CROSS JOIN jc_c", ScanPlan.class, scan -> {
                Assert.assertNull(scan.getOutputCopy());
                Assert.assertFalse(PlanToFactoryRules.isRewindRecomputingRows(scan));
                scan.setOutputCopy(RowCopy.JOIN_CACHE);
            }, PlanVerifier.OUTPUT_COPY);
            // a LEFT join that empties its slave passes on the rows of its scanned master, and a join of an input
            // that holds no row returns none
            for (String slave : new String[]{
                    "(SELECT c.k, d.k dk FROM jc_c c LEFT JOIN jc_b d ON c.k = d.k AND 1 = 0)",
                    "(SELECT c.k, d.k dk FROM (SELECT * FROM jc_c WHERE 1 = 2) c JOIN jc_b d ON c.k = d.k WHERE d.k > 1)"
            }) {
                assertAlgorithmContradicts("SELECT * FROM jc_b CROSS JOIN " + slave, JoinPlan.class, join -> {
                    final LogicalPlan input = join.getOrderedInputs().getQuick(1).getInput();
                    Assert.assertNull(input.getOutputCopy());
                    Assert.assertFalse(PlanToFactoryRules.isRewindRecomputingRows(input));
                    input.setOutputCopy(RowCopy.JOIN_CACHE);
                }, PlanVerifier.OUTPUT_COPY, (plan, invariant, node) -> assertFails(plan, invariant, "ProjectPlan"));
            }
        });
    }

    @Test
    public void testJoinMaterializedNestedLoopFullOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            assertAlgorithmContradicts("SELECT * FROM (SELECT m.ts, b.k FROM m CROSS JOIN b JOIN c ON b.k = c.k) TIMESTAMP(ts)",
                    JoinPlan.class, join -> {
                        final JoinInput step = join.getOrderedInputs().getQuick(1);
                        Assert.assertEquals(JoinInput.Algorithm.NESTED_LOOP, step.getAlgorithm());
                        Assert.assertEquals(RowCopy.JOIN_CACHE, step.getInput().getOutputCopy());
                        step.setJoinType(JoinKind.FULL_OUTER);
                        join.getOutput().setTimestampIndex(-1);
                    }, PlanVerifier.OUTPUT_COPY);
        });
    }

    @Test
    public void testJoinSlaveEmptiedWithoutCopy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE es_m (x LONG)");
            execute("CREATE TABLE es_s (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT m.x, b.c FROM es_m m LEFT JOIN (SELECT ts, count() c FROM es_s SAMPLE BY 1h) b ON m.x = b.c AND 1 = 0",
                    JoinPlan.class, join -> {
                        final LogicalPlan slave = join.getOrderedInputs().getQuick(1).getInput();
                        Assert.assertTrue(PlanToFactoryRules.isSlaveEmptied(join.getOrderedInputs().getQuick(1)));
                        Assert.assertNull(slave.getOutputCopy());
                        slave.setOutputCopy(RowCopy.RANDOM_ACCESS_IN_BATCHES);
                    }, PlanVerifier.OUTPUT_COPY);
        });
    }

    @Test
    public void testJoinSlaveRecomputedUnderNestedLoop() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nl_m (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE nl_s (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT m.k, b.total FROM nl_m m CROSS JOIN (SELECT ts, sum(v) total FROM nl_s SAMPLE BY 1h) b",
                    JoinPlan.class, join -> {
                        final LogicalPlan slave = join.getOrderedInputs().getQuick(1).getInput();
                        Assert.assertEquals(RowCopy.RANDOM_ACCESS, slave.getOutputCopy());
                        slave.setOutputCopy(null);
                    }, PlanVerifier.INPUT_RECOMPUTED);
        });
    }

    @Test
    public void testJoinFilterOrigin() {
        final JoinPlan join = join(source(), source(5, 6));
        join.getFilterConjuncts().add(column(2, ColumnType.BOOLEAN));
        join.getFilterConjunctOrigins().add(-1);
        join.getFilterConjuncts().add(column(6, ColumnType.BOOLEAN));
        join.getFilterConjunctOrigins().add(1);
        verifier.verify(join, PlanStage.REWRITTEN, PASS);
        join.getFilterConjunctOrigins().setQuick(1, 2);
        assertFails(join, PlanVerifier.JOIN_FILTER_ORIGIN, "JoinPlan");
        join.getFilterConjunctOrigins().setQuick(1, -2);
        assertFails(join, PlanVerifier.JOIN_FILTER_ORIGIN, "JoinPlan");
    }

    @Test
    public void testJoinKeyCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kc_m (s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP, b BOOLEAN) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE kc_s (s SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // The join looks up s1 and checks s2 on the master row, so it must hold the key check.
            assertAlgorithmContradicts("SELECT m.ts, s.v FROM kc_m m ASOF JOIN kc_s s ON m.s1 = s.s AND m.s2 = s.s", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertNotNull(step.getKeyCheck());
                step.setKeyCheck(null);
            }, PlanVerifier.JOIN_KEY_LOOKUP);
            // A join that looks up every key holds none.
            assertAlgorithmContradicts("SELECT m.ts, m.b, s.v FROM kc_m m LT JOIN kc_s s ON m.s1 = s.s", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertNull(step.getKeyCheck());
                final OutputSchema master = join.getOrderedInputs().getQuick(0).getOutput();
                step.setKeyCheck(column(master.getColumnId(master.getColumnIndexQuiet("b")), ColumnType.BOOLEAN));
            }, PlanVerifier.JOIN_KEY_LOOKUP);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT count(s.v) FROM kc_m m HORIZON JOIN kc_s s ON (m.s1 = s.s AND m.s2 = s.s) LIST (0s) AS h",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final HorizonJoinPlan horizon = find(plan, HorizonJoinPlan.class);
                Assert.assertNotNull(horizon.getSlaves().getQuick(0).getKeyCheck());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                horizon.getSlaves().getQuick(0).setKeyCheck(null);
                assertAccessPathsFail(plan, PlanVerifier.JOIN_KEY_LOOKUP, "HorizonJoinPlan");
            }
        });
    }

    @Test
    public void testJoinKeyFilterSurvivesPushdown() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kf_a (a INT, x BOOLEAN)");
            assertAlgorithmContradicts("SELECT * FROM kf_a l JOIN kf_a r ON l.a = r.a", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                final OutputSchema slave = step.getInput().getOutput();
                step.setKeyFilter(new ColumnExpression().of(slave.getColumnId(slave.getColumnIndexQuiet("x")), ColumnType.BOOLEAN, 0));
            }, PlanVerifier.JOIN_KEY_FILTER, this::assertAccessPathsFail);
        });
    }

    @Test
    public void testJoinKeyTranslationContradictsKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kt_a (ts TIMESTAMP, s SYMBOL, s2 SYMBOL, str STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE kt_b (ts TIMESTAMP, s SYMBOL, s2 SYMBOL, str STRING) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM kt_a a JOIN kt_b b ON a.s = b.str", JoinPlan.class, join -> {
                final JoinKey key = join.getOrderedInputs().getQuick(1).getKeys().getQuick(0);
                Assert.assertFalse(key.isSymbolKeyTranslated());
                key.setSymbolKeyTranslated(true);
            }, PlanVerifier.JOIN_KEY_TRANSLATION, this::assertAccessPathsFail);
            assertAlgorithmContradicts("SELECT * FROM kt_a a JOIN kt_b b ON a.s = b.s", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                final JoinKey key = step.getKeys().getQuick(0);
                Assert.assertTrue(key.isSymbolKeyTranslated());
                final OutputSchema slave = step.getInput().getOutput();
                step.addKey(key.getMasterColumnId(), slave.getColumnId(slave.getColumnIndexQuiet("s2")), null, null, 0);
            }, PlanVerifier.JOIN_KEY_TRANSLATION, this::assertAccessPathsFail);
            assertAlgorithmContradicts("SELECT * FROM kt_a a JOIN kt_b b ON a.s = b.s", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                final JoinKey key = step.getKeys().getQuick(0);
                final OutputSchema slave = step.getInput().getOutput();
                step.addKey(key.getMasterColumnId(), slave.getColumnId(slave.getColumnIndexQuiet("s2")), null, null, 0);
                step.getKeys().getQuick(1).setSymbolKeyTranslated(true);
            }, PlanVerifier.JOIN_KEY_TRANSLATION, this::assertAccessPathsFail);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT count() FROM kt_a a HORIZON JOIN kt_b b ON (a.s = b.s AND a.s2 = b.s) LIST (0s) AS h",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final ObjList<JoinKey> keys = find(plan, HorizonJoinPlan.class).getSlaves().getQuick(0).getKeys();
                Assert.assertTrue(keys.getQuick(0).isSymbolKeyTranslated());
                Assert.assertEquals(0, keys.getQuick(1).getLookupKeyIndex());
                Assert.assertFalse(keys.getQuick(1).isSymbolKeyTranslated());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                keys.getQuick(1).setSymbolKeyTranslated(true);
                assertAccessPathsFail(plan, PlanVerifier.JOIN_KEY_TRANSLATION, "HorizonJoinPlan");
            }
        });
    }

    @Test
    public void testJoinKeyTranslationDeclined() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kt_a (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE kt_b (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT * FROM kt_a a JOIN kt_b b ON a.s = b.s",
                    "SELECT count() FROM kt_a a HORIZON JOIN kt_b b ON (a.s = b.s) LIST (0s) AS h"
            }) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan plan = compiler.getPlanForTesting();
                    final JoinPlan join = find(plan, JoinPlan.class);
                    final JoinKey key = join != null ? join.getOrderedInputs().getQuick(1).getKeys().getQuick(0)
                            : find(plan, HorizonJoinPlan.class).getSlaves().getQuick(0).getKeys().getQuick(0);
                    Assert.assertTrue(sql, key.isSymbolKeyTranslated());
                    key.setSymbolKeyTranslated(false);
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                }
            }
        });
    }

    @Test
    public void testJoinKeyTranslationFollowsKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kt_a (ts TIMESTAMP, s SYMBOL, s2 SYMBOL, v VARCHAR, str STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE kt_b (ts TIMESTAMP, s SYMBOL, s2 SYMBOL, v VARCHAR, str STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO kt_a VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x', 'p', 'x', 'p'),
                        ('2024-01-01T00:00:01.000000Z', 'y', 'q', 'q', 'y')""");
            execute("""
                    INSERT INTO kt_b VALUES
                        ('2024-01-01T00:00:00.500000Z', 'y', 'q', 'y', 'x'),
                        ('2024-01-01T00:00:01.500000Z', 'x', 'x', 'x', 'q')""");
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_b b ON a.s = b.s ORDER BY a.ts", "true", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:01.500000Z
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_b b ON a.s = b.s AND a.s2 = b.s2 ORDER BY a.ts", "true,true", """
                    ts\tts1
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_b b ON a.s = b.v ORDER BY a.ts", "false", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:01.500000Z
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_b b ON a.s = b.s AND a.s2 = b.str ORDER BY a.ts", "true,false", """
                    ts\tts1
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_b b ON a.s = b.str ORDER BY a.ts", "false", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a JOIN kt_a b ON a.s = b.s ORDER BY a.ts", "false", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:01.000000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a FULL JOIN kt_b b ON a.s = b.s AND a.s = b.s2 ORDER BY a.ts, b.ts", "false,false", """
                    ts\tts1
                    \t2024-01-01T00:00:00.500000Z
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:01.500000Z
                    2024-01-01T00:00:01.000000Z\t
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a LEFT JOIN kt_b b ON a.s = b.s AND a.s2 = b.s ORDER BY a.ts", "false,false", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t
                    2024-01-01T00:00:01.000000Z\t
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a FULL JOIN kt_b b ON a.s = b.s AND a.s = b.str ORDER BY a.ts, b.ts", "false,false", """
                    ts\tts1
                    \t2024-01-01T00:00:00.500000Z
                    \t2024-01-01T00:00:01.500000Z
                    2024-01-01T00:00:00.000000Z\t
                    2024-01-01T00:00:01.000000Z\t
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a FULL JOIN kt_b b ON a.s = b.s AND a.s = b.v ORDER BY a.ts", "false,false", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:01.500000Z
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
            assertKeyTranslations("SELECT a.ts, b.ts FROM kt_a a LT JOIN kt_b b ON (s) ORDER BY a.ts", "true", """
                    ts\tts1
                    2024-01-01T00:00:00.000000Z\t
                    2024-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.500000Z
                    """);
        });
    }

    @Test
    public void testJoinMatchFilterScope() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mf_a (id INT, w INT)");
            execute("CREATE TABLE mf_b (id INT, x INT)");
            // A RIGHT or FULL step keeps the verdict of a row of the one input its ON residual reads.
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a RIGHT JOIN mf_b b ON a.id = b.id AND b.x > 0",
                    MatchFilterScope.PER_SLAVE_ROW, MatchFilterScope.PER_PAIR);
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a FULL JOIN mf_b b ON a.id = b.id AND a.w > 0",
                    MatchFilterScope.PER_MASTER_ROW, MatchFilterScope.PER_SLAVE_ROW);
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a LEFT JOIN mf_b b ON a.id = b.id AND a.w > 0",
                    MatchFilterScope.PER_MASTER_ROW, MatchFilterScope.PER_SLAVE_ROW);
            // A residual over both inputs, or one whose value varies between evaluations, is evaluated per pair.
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a FULL JOIN mf_b b ON a.id = b.id AND a.w > b.x",
                    MatchFilterScope.PER_PAIR, MatchFilterScope.PER_MASTER_ROW);
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a RIGHT JOIN mf_b b ON a.id = b.id AND b.x > rnd_int()",
                    MatchFilterScope.PER_PAIR, MatchFilterScope.PER_SLAVE_ROW);
            // Only a hash step looks up the rows of a key, and only an outer step NULL-extends the rows its residual fails.
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a RIGHT JOIN mf_b b ON a.w > 0 AND b.x > 0",
                    MatchFilterScope.PER_PAIR, MatchFilterScope.PER_SLAVE_ROW);
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a JOIN mf_b b ON a.id = b.id AND a.w > b.x",
                    MatchFilterScope.PER_PAIR, MatchFilterScope.PER_MASTER_ROW);
            // A full-fat step hashes copies of the rows of a slave without random access, which keep one value of an unstable
            // projection.
            assertMatchFilterScopeContradicts("SELECT a.id, b.id, b.st FROM mf_a a RIGHT JOIN (SELECT id, x, systimestamp() st FROM mf_b UNION ALL SELECT id, x, systimestamp() FROM mf_b) b ON a.id = b.id AND b.x > 0",
                    MatchFilterScope.PER_SLAVE_ROW, MatchFilterScope.PER_PAIR);
            // A light step reads a hashed row again by its row id, which computes an unstable projection again; column
            // pruning drops one the query does not read.
            assertMatchFilterScopeContradicts("SELECT a.id, b.id, b.st FROM mf_a a RIGHT JOIN (SELECT id, x, systimestamp() st FROM mf_b) b ON a.id = b.id AND b.x > 0",
                    MatchFilterScope.PER_PAIR, MatchFilterScope.PER_SLAVE_ROW);
            assertMatchFilterScopeContradicts("SELECT a.id, b.id FROM mf_a a RIGHT JOIN (SELECT id, x, systimestamp() st FROM mf_b) b ON a.id = b.id AND b.x > 0",
                    MatchFilterScope.PER_SLAVE_ROW, MatchFilterScope.PER_PAIR);
        });
    }

    @Test
    public void testJoinMatchFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mf_a (id INT, w INT)");
            execute("CREATE TABLE mf_b (id INT, x INT)");
            final String query = "SELECT a.id, b.id FROM mf_a a LEFT JOIN mf_b b ON a.id = b.id AND a.w > b.x";
            // The LEFT step applies its ON residual while it matches rows, before it NULL-extends a master row that
            // passes it with no slave row.
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertNotNull(step.getOnResidual());
                Assert.assertSame(step.getOnResidual(), step.getMatchFilter());
                step.setMatchFilter(null);
            }, PlanVerifier.JOIN_MATCH_FILTER);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                step.setMatchFilter(ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0));
            }, PlanVerifier.JOIN_MATCH_FILTER);
            // An INNER step filters the rows it joins instead, and applies no filter while it matches them.
            assertAlgorithmContradicts(query.replace("LEFT JOIN", "JOIN"), JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertEquals(JoinKind.INNER, step.getJoinType());
                Assert.assertNull(step.getMatchFilter());
                step.setMatchFilter(ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0));
            }, PlanVerifier.JOIN_MATCH_FILTER);
        });
    }

    @Test
    public void testJoinMemoKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mk_a (id INT, w INT, y INT)");
            execute("CREATE TABLE mk_b (id INT)");
            execute("CREATE TABLE mk_c (x INT)");
            final String query = "SELECT a.id, c.x FROM mk_a a JOIN mk_b b ON a.id = b.id LEFT JOIN mk_c c ON a.w > c.x AND a.y < c.x";
            // The LEFT step memoizes its filter by the master columns it reads, in the order it reads them.
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final IntList keys = join.getOrderedInputs().getLast().getMemoKeyColumnIds();
                Assert.assertEquals(2, keys.size());
                keys.clear();
            }, PlanVerifier.JOIN_MEMO_KEYS);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final IntList keys = join.getOrderedInputs().getLast().getMemoKeyColumnIds();
                final int first = keys.getQuick(0);
                keys.setQuick(0, keys.getQuick(1));
                keys.setQuick(1, first);
            }, PlanVerifier.JOIN_MEMO_KEYS);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final IntList keys = join.getOrderedInputs().getLast().getMemoKeyColumnIds();
                keys.add(keys.getQuick(0));
            }, PlanVerifier.JOIN_MEMO_KEYS);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final IntList keys = join.getOrderedInputs().getLast().getMemoKeyColumnIds();
                keys.setPos(1);
            }, PlanVerifier.JOIN_MEMO_KEYS);
            // A master column the filter does not read.
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final IntList keys = join.getOrderedInputs().getLast().getMemoKeyColumnIds();
                final OutputSchema master = join.getOrderedInputs().getQuick(join.getOrderedInputs().size() - 2).getOutput();
                for (int i = 0, n = master.getColumnCount(); i < n; i++) {
                    if (keys.indexOf(master.getColumnId(i), 0, keys.size()) < 0) {
                        keys.setQuick(0, master.getColumnId(i));
                        return;
                    }
                }
                Assert.fail("the master holds no column the filter does not read");
            }, PlanVerifier.JOIN_MEMO_KEYS);
            // A master of one input gives each value of the filter's master columns once for each row of that input.
            assertAlgorithmContradicts("SELECT a.id, c.x FROM mk_a a LEFT JOIN mk_c c ON a.w > c.x", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertEquals(0, step.getMemoKeyColumnIds().size());
                step.getMemoKeyColumnIds().add(join.getOrderedInputs().getQuick(0).getOutput().getColumnId(1));
            }, PlanVerifier.JOIN_MEMO_KEYS);
        });
    }

    @Test
    public void testJoinNullExtensionByOnResidual() {
        final JoinPlan join = join(source(), source(5, 6));
        final JoinInput step = join.getInputs().getQuick(1);
        step.setJoinType(JoinKind.LEFT_OUTER);
        step.addKey(1, 5, "m.a", "s.a", 0);
        step.setNullExtension(JoinNullExtension.BY_ON_RESIDUAL);
        assertFails(join, PlanVerifier.JOIN_NULL_EXTENSION, "JoinPlan");
        step.setOnResidual(column(6, ColumnType.BOOLEAN));
        verifier.verify(join, PlanStage.REWRITTEN, PASS);
        step.setJoinType(JoinKind.INNER);
        assertFails(join, PlanVerifier.JOIN_NULL_EXTENSION, "JoinPlan");
    }

    @Test
    public void testJoinNullKeyDeferral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nd_a (id INT, k INT, v INT)");
            execute("CREATE TABLE nd_b (id INT, k INT, v INT)");
            final String sql = "SELECT a.id, b.id FROM nd_a a FULL JOIN nd_b b ON a.v >= b.v WHERE a.k = b.k";
            // The FULL step under a LIMIT that reads 3 rows defers matching its NULL key chain by batches of 3 rows.
            assertAlgorithmContradicts(sql + " LIMIT 3", LimitPlan.class, limit -> {
                final JoinInput step = nullExtendedStep((JoinPlan) LogicalPlans.skipProjects(limit.getChild()));
                Assert.assertEquals(3, step.getDeferredNullKeyBatchRows());
                step.setDeferredNullKeyBatchRows(4);
            }, PlanVerifier.JOIN_NULL_KEY_DEFERRAL);
            // A LIMIT that reads the last rows reads every row.
            assertAlgorithmContradicts(sql + " LIMIT -3", LimitPlan.class, limit -> {
                final JoinInput step = nullExtendedStep((JoinPlan) LogicalPlans.skipProjects(limit.getChild()));
                Assert.assertEquals(0, step.getDeferredNullKeyBatchRows());
                step.setDeferredNullKeyBatchRows(3);
            }, PlanVerifier.JOIN_NULL_KEY_DEFERRAL);
            assertAlgorithmContradicts(sql + " LIMIT 3", JoinPlan.class, join -> nullExtendedStep(join).setDeferredNullKeyBatchRows(-1),
                    PlanVerifier.JOIN_NULL_KEY_DEFERRAL);
            // A LEFT step hashes no row it NULL-extends.
            assertAlgorithmContradicts(sql.replace("FULL JOIN", "LEFT JOIN") + " LIMIT 3", JoinPlan.class,
                    join -> nullExtendedStep(join).setDeferredNullKeyBatchRows(3), PlanVerifier.JOIN_NULL_KEY_DEFERRAL);
            // Only the second of two ordered inputs defers.
            execute("CREATE TABLE nd_c (id INT)");
            assertAlgorithmContradicts(sql.replace("FROM nd_a a", "FROM nd_a a JOIN nd_c c ON c.id = a.id") + " LIMIT 3", JoinPlan.class,
                    join -> {
                        Assert.assertEquals(3, join.getOrderedInputs().size());
                        join.getOrderedInputs().getLast().setDeferredNullKeyBatchRows(3);
                    }, PlanVerifier.JOIN_NULL_KEY_DEFERRAL);
        });
    }

    @Test
    public void testJoinNullKeyCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nk_a (id INT, w INT)");
            execute("CREATE TABLE nk_b (id INT, x INT, k INT)");
            execute("CREATE TABLE nk_c (id INT, k INT)");
            final String query = "SELECT a.id, b.id, c.id FROM nk_a a LEFT JOIN nk_b b ON b.x > 1 JOIN nk_c c ON a.w = c.k AND b.k = c.k";
            // The later INNER join implies the key of the LEFT step, whose ON residual NULL-extends it.
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertNotNull(step.getNullKeyCheck());
                step.setNullKeyCheck(null);
            }, PlanVerifier.JOIN_NULL_KEY_CHECK);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final BoundExpression nullKeyCheck = nullExtendedStep(join).getNullKeyCheck();
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertEquals(JoinNullExtension.BY_KEYS, step.getNullExtension());
                Assert.assertNull(step.getNullKeyCheck());
                step.setNullKeyCheck(nullKeyCheck);
            }, PlanVerifier.JOIN_NULL_KEY_CHECK);
            assertAlgorithmContradicts(query.replace("LEFT JOIN", "RIGHT JOIN"), JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertEquals(JoinKind.RIGHT_OUTER, step.getJoinType());
                Assert.assertNull(step.getNullKeyCheck());
                step.setNullKeyCheck(ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0));
            }, PlanVerifier.JOIN_NULL_KEY_CHECK);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertNull(step.getSlaveNullKeyCheck());
                step.setSlaveNullKeyCheck(ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0));
            }, PlanVerifier.JOIN_NULL_KEY_CHECK);
            // The FULL step may hash its master and probe it with the slave rows, whose keys the slave NULL key check reads.
            final String full = query.replace("LEFT JOIN", "FULL JOIN");
            assertAlgorithmContradicts(full, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                Assert.assertNotNull(step.getSlaveNullKeyCheck());
                step.setSlaveNullKeyCheck(null);
            }, PlanVerifier.JOIN_NULL_KEY_CHECK);
            assertAlgorithmContradicts(full, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setSlaveNullKeyCheck(column(step.getKeys().getQuick(0).getMasterColumnId(), ColumnType.BOOLEAN));
            }, PlanVerifier.UNRESOLVED_COLUMN);
        });
    }

    @Test
    public void testJoinKeyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kt_a (id INT, w INT)");
            execute("CREATE TABLE kt_b (id INT, x INT, k INT)");
            execute("CREATE TABLE kt_c (id INT, k INT)");
            final String query = "SELECT a.id, b.id, c.id FROM kt_a a LEFT JOIN kt_b b ON b.x > 1 JOIN kt_c c ON a.w = c.k AND b.k = c.k";
            // c keys on a.w and b.k, the two INT key columns of the LEFT step, which hold one value per key chain
            final int keyColumnReads = PlanToFactoryRules.KEY_TABLE_PER_MASTER_ROW | PlanToFactoryRules.KEY_TABLE_PER_SLAVE_ROW
                    | PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW;
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertSame(join.getOrderedInputs().getLast(), step.getKeyTableStep());
                Assert.assertEquals(keyColumnReads, step.getKeyTableReads());
                Assert.assertNull(step.getNullKeyGateStep());
                step.setKeyTable(null, 0);
            }, PlanVerifier.JOIN_KEY_TABLE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setKeyTable(join.getOrderedInputs().getQuick(0), step.getKeyTableReads());
            }, PlanVerifier.JOIN_KEY_TABLE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setKeyTable(step.getKeyTableStep(), PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW);
            }, PlanVerifier.JOIN_KEY_TABLE_READS);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setKeyTable(step.getKeyTableStep(), PlanToFactoryRules.KEY_TABLE_PER_MASTER_ROW | PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW);
            }, PlanVerifier.JOIN_KEY_TABLE_READS);
            // c also keys on a.id, a column of the master of the LEFT step alone, which holds one value per master row
            final String masterRead = query.replace("b.k = c.k", "b.k = c.k AND a.id = c.id");
            assertAlgorithmContradicts(masterRead, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertSame(join.getOrderedInputs().getLast(), step.getKeyTableStep());
                Assert.assertEquals(PlanToFactoryRules.KEY_TABLE_PER_MASTER_ROW | PlanToFactoryRules.KEY_TABLE_PER_NULL_EXTENDED_ROW,
                        step.getKeyTableReads());
                step.setKeyTable(step.getKeyTableStep(), keyColumnReads);
            }, PlanVerifier.JOIN_KEY_TABLE_READS);
        });
    }

    @Test
    public void testJoinNullKeyGate() throws Exception {
        assertMemoryLeak(() -> {
            // a TIMESTAMP_NS master key pairs with no exact type, so the LEFT join reads no key table and keeps its gate
            execute("CREATE TABLE ng_a (id INT, w TIMESTAMP_NS)");
            execute("CREATE TABLE ng_b (id INT, x INT, k TIMESTAMP)");
            execute("CREATE TABLE ng_c (id INT, k TIMESTAMP)");
            final String query = "SELECT a.id, b.id, c.id FROM ng_a a LEFT JOIN ng_b b ON b.x > 1 JOIN ng_c c ON a.w = c.k AND b.k = c.k";
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertSame(join.getOrderedInputs().getLast(), step.getNullKeyGateStep());
                Assert.assertEquals(FilterPlan.Algorithm.PARALLEL, step.getNullKeyGateAlgorithm());
                Assert.assertTrue(step.isNullKeyGateJitEligible());
                step.setNullKeyGate(null, null, null, false);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setNullKeyGate(join.getOrderedInputs().getQuick(0), ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0),
                        FilterPlan.Algorithm.SERIAL, false);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setNullKeyGate(step.getNullKeyGateStep(), step.getNullKeyGate(), FilterPlan.Algorithm.SERIAL, true);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setNullKeyGate(step.getNullKeyGateStep(), step.getNullKeyGate(), FilterPlan.Algorithm.WINDOW_KEEP_FLAG, false);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query.replace("JOIN ng_c c", "JOIN (SELECT k, min(id) id FROM ng_c GROUP BY k) c"), JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertNull(step.getNullKeyGateStep());
                step.setNullKeyGate(join.getOrderedInputs().getLast(), ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0),
                        FilterPlan.Algorithm.SERIAL, false);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput gated = nullExtendedStep(join);
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertEquals(JoinNullExtension.BY_KEYS, step.getNullExtension());
                Assert.assertNull(step.getNullKeyGateStep());
                step.setNullKeyGate(gated.getNullKeyGateStep(), gated.getNullKeyGate(), FilterPlan.Algorithm.SERIAL, false);
            }, PlanVerifier.JOIN_NULL_KEY_GATE);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setNullKeyGate(step.getNullKeyGateStep(), column(step.getKeys().getQuick(0).getMasterColumnId(), ColumnType.BOOLEAN),
                        FilterPlan.Algorithm.SERIAL, false);
            }, PlanVerifier.UNRESOLVED_COLUMN);
        });
    }

    @Test
    public void testJoinNullKeyMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nm_a (id INT, x INT, w INT)");
            execute("CREATE TABLE nm_b (id INT, x INT, k INT)");
            execute("CREATE TABLE nm_c (id INT, k INT)");
            final String query = "SELECT a.id, b.id, c.id FROM nm_a a %s JOIN nm_b b ON %s JOIN nm_c c ON a.w = c.k AND b.k = c.k";
            assertNullKeyMatch(query.formatted("LEFT", "b.x > 1"), NullKeyMatch.PER_SLAVE_ROW);
            assertNullKeyMatch(query.formatted("LEFT", "a.x > 1"), NullKeyMatch.PER_MASTER_ROW);
            assertNullKeyMatch(query.formatted("FULL", "a.x > 1 OR a.id = 2"), NullKeyMatch.PER_MASTER_ROW);
            assertNullKeyMatch(query.formatted("LEFT", "a.x > rnd_int()"), NullKeyMatch.PER_PAIR);
            assertNullKeyMatch(query.formatted("LEFT", "a.x > 1 AND b.x > 1"), NullKeyMatch.PER_PAIR);
            assertNullKeyMatch(query.formatted("RIGHT", "b.x > a.x"), NullKeyMatch.PER_PAIR);
            assertNullKeyMatch(query.formatted("FULL", "b.x > rnd_int()"), NullKeyMatch.PER_PAIR);
            assertAlgorithmContradicts(query.formatted("LEFT", "b.x > 1"), JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                Assert.assertEquals(NullKeyMatch.PER_SLAVE_ROW, step.getNullKeyMatch());
                step.setNullKeyMatch(NullKeyMatch.PER_PAIR);
            }, PlanVerifier.JOIN_NULL_KEY_MATCH);
            assertAlgorithmContradicts(query.formatted("LEFT", "b.x > 1"), JoinPlan.class, join -> {
                final JoinInput step = nullExtendedStep(join);
                step.setNullKeyMatch(null);
            }, PlanVerifier.JOIN_NULL_KEY_MATCH);
            assertAlgorithmContradicts(query.formatted("LEFT", "b.x > 1"), JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertEquals(JoinNullExtension.BY_KEYS, step.getNullExtension());
                Assert.assertNull(step.getNullKeyMatch());
                step.setNullKeyMatch(NullKeyMatch.PER_MASTER_ROW);
            }, PlanVerifier.JOIN_NULL_KEY_MATCH);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(query.formatted("LEFT", "b.x > 1"), sqlExecutionContext).getRecordCursorFactory()
            ) {
                final JoinInput step = find(compiler.getPlanForTesting(), JoinPlan.class).getOrderedInputs().getLast();
                Assert.assertEquals(JoinNullExtension.BY_KEYS, step.getNullExtension());
                Assert.assertNull(PlanToFactoryRules.nullKeyMatch(step));
                Assert.assertNull(step.getNullKeyMatch());
            }
        });
    }

    @Test
    public void testJoinOnKept() {
        final JoinPlan join = join(source(), source(5, 6));
        final JoinInput step = join.getInputs().getQuick(1);
        step.setJoinType(JoinKind.LEFT_OUTER);
        step.addKey(1, 5, "m.a", "s.a", 0);
        step.addKey(2, 6, "m.b", "s.b", 0);
        step.visitReads(new PlanExpressionVisitor() {
            @Override
            public int visitColumnId(int columnId, int position) {
                return switch (columnId) {
                    case 2 -> 1;
                    case 6 -> 5;
                    default -> columnId;
                };
            }

            @Override
            public BoundExpression visitExpression(BoundExpression expression) {
                return expression;
            }
        });
        step.addKey(1, 5, "m.a", "s.a", 0);
        Assert.assertEquals(2, step.getKeys().size());
        verifier.recordBarrierJoins(join);
        step.removeKey(1);
        step.addKey(1, 5, "m.a", "s.a", 0);
        Assert.assertEquals(1, step.getKeys().size());
        verifier.verifyDecorrelation(join, PASS, carriers);
        verifier.recordBarrierJoins(join);
        step.removeKey(0);
        try {
            verifier.verifyDecorrelation(join, PASS, carriers);
            Assert.fail("expected " + PlanVerifier.JOIN_ON_KEPT);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.JOIN_ON_KEPT);
            TestUtils.assertContains(e.getMessage(), "after " + PASS);
        }
    }

    @Test
    public void testJoinCopiesEmptyCursorColumnSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT a.x, b.x bx, b.r FROM t a ASOF JOIN (SELECT ts, x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t) b",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final JoinInput step = find(plan, JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
                Assert.assertEquals(RowCopy.JOIN_RANDOM_ACCESS, step.getInput().getOutputCopy());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                final FunctionSourcePlan source = find(plan, FunctionSourcePlan.class);
                source.setEmpty(false);
                assertFails(plan, PlanVerifier.OUTPUT_COPY, "ProjectPlan");
            }
        });
    }

    @Test
    public void testJoinHashCopiesCursorColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT a.x, s.x sx, s.r FROM t a JOIN (SELECT x, pg_catalog.pg_class() r FROM t) s ON a.x = s.x";
            assertAlgorithmContradicts(sql, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.HASH);
                step.setBuildSide(null);
            }, PlanVerifier.INPUT_COPY);
            assertAlgorithmContradicts(sql, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(BuildSide.MASTER, step.getBuildSide());
                step.setJoinType(JoinKind.ASOF);
                step.setAlgorithm(JoinInput.Algorithm.FULL_FAT_TEMPORAL);
                step.setBuildSide(null);
            }, PlanVerifier.INPUT_COPY);
        });
    }

    @Test
    public void testJoinOrder() {
        final JoinPlan join = join(source(), source(5, 6));
        join.getOrderedInputs().add(join.getInputs().getQuick(0));
        assertFails(join, PlanVerifier.JOIN_ORDER, "JoinPlan");
    }

    @Test
    public void testJoinOuterCross() throws Exception {
        final JoinPlan unordered = join(source(), source(5, 6));
        unordered.getInputs().getQuick(1).setJoinType(JoinKind.OUTER_CROSS);
        assertFails(unordered, PlanVerifier.JOIN_OUTER_CROSS, "JoinPlan");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE oc_a (k INT, x INT)");
            execute("CREATE TABLE oc_m (k INT)");
            execute("CREATE TABLE oc_b (k INT, x INT)");
            assertAlgorithmContradicts("SELECT a.k, m.k, b.k FROM oc_a a CROSS JOIN oc_m m RIGHT JOIN oc_b b ON b.k = a.k AND b.x > a.x",
                    JoinPlan.class, join -> {
                        final ObjList<JoinInput> ordered = join.getOrderedInputs();
                        final JoinInput outer = ordered.getQuick(1);
                        final JoinInput step = ordered.getQuick(2);
                        Assert.assertEquals(JoinKind.RIGHT_OUTER, outer.getJoinType());
                        Assert.assertEquals(JoinKind.OUTER_CROSS, step.getJoinType());
                        Assert.assertNotNull(outer.getOnResidual());
                        step.setOnResidual(outer.getOnResidual());
                        outer.setOnResidual(null);
                    }, PlanVerifier.JOIN_OUTER_CROSS);
        });
    }

    @Test
    public void testJoinOuterLeft() throws Exception {
        final JoinPlan unordered = join(source(), source(5, 6));
        unordered.getInputs().getQuick(1).setJoinType(JoinKind.OUTER_LEFT);
        assertFails(unordered, PlanVerifier.JOIN_OUTER_LEFT, "JoinPlan");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ol_a (k INT, x INT)");
            execute("CREATE TABLE ol_m (k INT)");
            execute("CREATE TABLE ol_b (k INT, x INT)");
            final String query = "SELECT a.k, m.k, b.k FROM ol_a a LEFT JOIN ol_m m ON a.x > m.k RIGHT JOIN ol_b b ON b.k = a.k";
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                final JoinInput outer = ordered.getQuick(1);
                final JoinInput step = ordered.getQuick(2);
                Assert.assertEquals(JoinKind.RIGHT_OUTER, outer.getJoinType());
                Assert.assertEquals(JoinKind.OUTER_LEFT, step.getJoinType());
                Assert.assertNotNull(step.getOnResidual());
                step.addKey(outer.getKeys().getQuick(0).getMasterColumnId(), step.getSourceOutput().getColumnId(0), "a.k", "m.k", 0);
            }, PlanVerifier.JOIN_OUTER_LEFT);
            assertAlgorithmContradicts(query, JoinPlan.class, join -> {
                final JoinInput outer = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinKind.RIGHT_OUTER, outer.getJoinType());
                outer.setJoinType(JoinKind.LEFT_OUTER);
            }, PlanVerifier.JOIN_OUTER_LEFT);
            // the step follows the RIGHT join past an INNER step, which may not be any other kind
            execute("CREATE TABLE ol_c (k INT)");
            assertAlgorithmContradicts(query + " JOIN ol_c c ON c.k = b.x", JoinPlan.class, join -> {
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                Assert.assertEquals(JoinKind.RIGHT_OUTER, ordered.getQuick(1).getJoinType());
                Assert.assertEquals(JoinKind.INNER, ordered.getQuick(2).getJoinType());
                Assert.assertEquals(JoinKind.OUTER_LEFT, ordered.getQuick(3).getJoinType());
                ordered.getQuick(2).setJoinType(JoinKind.LEFT_OUTER);
            }, PlanVerifier.JOIN_OUTER_LEFT);
        });
    }

    @Test
    public void testJoinOutput() {
        final JoinPlan join = join(source(), source(5, 6));
        join.getOutput().remove(0);
        assertFails(join, PlanVerifier.JOIN_OUTPUT, "JoinPlan");
    }

    @Test
    public void testJoinSlaveFilterReadsMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sf_a (id INT, w INT)");
            execute("CREATE TABLE sf_b (id INT, x INT)");
            // a bind variable keeps the conjunct on the join, where the step reads a.id as b.id
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertAlgorithmContradicts("SELECT a.id, b.id FROM sf_a a JOIN sf_b b ON a.id = b.id AND a.id < b.x + $1", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getLast();
                Assert.assertNotNull(step.getSlaveFilter());
                Assert.assertNull(step.getJoinedRowFilter());
                step.setSlaveFilter(step.getPostJoinFilter());
            }, PlanVerifier.UNRESOLVED_COLUMN);
        });
    }

    @Test
    public void testJoinStolenFilterUnderLinearHint() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            assertAlgorithmContradicts("SELECT /*+ asof_linear(a f) */ a.ts, f.v FROM a ASOF JOIN (b WHERE v > 1) f", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER);
            }, PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinTimeFrameOverKeyedLtJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lt_master (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lt_slave (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT m.ts, s.v FROM lt_master m LT JOIN lt_slave s ON (k)", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.TEMPORAL_TIME_FRAME);
            }, PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinTimeFrameScanContradictsKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tfk_m (k SYMBOL, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tfk_s (k SYMBOL, i INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // The slave's symbol column has no index, so the index hint leaves the fast scan.
            assertAlgorithmContradicts("SELECT /*+ asof_index(m s) */ m.i, s.v FROM tfk_m m ASOF JOIN tfk_s s ON k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.TimeFrameScan.FAST, step.getTimeFrameScan());
                Assert.assertEquals(JoinInput.SymbolKey.STATIC, step.getTimeFrameKey());
                step.setTimeFrameScan(JoinInput.TimeFrameScan.INDEXED, JoinInput.SymbolKey.STATIC);
            }, PlanVerifier.JOIN_ALGORITHM);
            // An INT key maps no symbol table, whatever the hint asks for.
            final String intKeyJoin = "SELECT /*+ asof_index(m s) */ m.i, s.v FROM tfk_m m ASOF JOIN tfk_s s ON (i)";
            assertAlgorithmContradicts(intKeyJoin, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.TimeFrameScan.FAST, step.getTimeFrameScan());
                Assert.assertEquals(JoinInput.SymbolKey.NONE, step.getTimeFrameKey());
                step.setTimeFrameScan(JoinInput.TimeFrameScan.INDEXED, JoinInput.SymbolKey.NONE);
            }, PlanVerifier.JOIN_ALGORITHM);
            assertAlgorithmContradicts(intKeyJoin, JoinPlan.class, join -> join.getOrderedInputs().getQuick(1)
                    .setTimeFrameScan(JoinInput.TimeFrameScan.INDEXED, JoinInput.SymbolKey.INDEXED_STATIC), PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinTimeFrameWithoutTimeFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT a.ts, b.x FROM a ASOF JOIN (SELECT * FROM a LIMIT 3) b", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.TEMPORAL_TIME_FRAME);
            }, PlanVerifier.JOIN_ALGORITHM);
        });
    }

    @Test
    public void testJoinTimeFrameUnderLinearHint() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT /*+ asof_linear(a b) */ a.ts, b.v FROM a LT JOIN b", sqlExecutionContext)
                            .getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final JoinInput step = find(plan, JoinPlan.class).getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                step.setAlgorithm(JoinInput.Algorithm.TEMPORAL_TIME_FRAME);
                assertFails(plan, PlanVerifier.JOIN_ALGORITHM, "JoinPlan");
            }
        });
    }

    @Test
    public void testJoinUnordered() {
        final JoinPlan join = join(source(), source(5, 6));
        join.setGraph(JoinGraph.FACTORY.newInstance());
        verifier.verify(join, PlanStage.BOUND, BINDING);
        try {
            verifier.verify(join, PlanStage.JOINS_ORDERED, PASS);
            Assert.fail("expected " + PlanVerifier.JOIN_UNORDERED);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.JOIN_UNORDERED);
            TestUtils.assertContains(e.getMessage(), " at JoinPlan position ");
        }
        join.setGraph(null);
        verifier.verify(join, PlanStage.JOINS_ORDERED, PASS);
    }

    @Test
    public void testLimitBound() {
        final FunctionSourcePlan source = source();
        final LimitPlan limit = LimitPlan.FACTORY.newInstance().of(source, column(1, ColumnType.INT), null, 3);
        limit.getOutput().copyFrom(source.getOutput());
        assertFails(limit, PlanVerifier.OPERAND_COLUMN, "LimitPlan");
    }

    @Test
    public void testLimitInputWithoutNativeFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT x FROM grouped LIMIT 3", LimitPlan.class, limit -> {
                Assert.assertEquals(LimitPlan.Application.OPERATOR, limit.getApplication());
                limit.setApplication(LimitPlan.Application.INPUT);
            }, PlanVerifier.LIMIT_APPLICATION);
        });
    }

    @Test
    public void testNodeShared() {
        final FunctionSourcePlan source = source();
        final SetOperationPlan union = SetOperationPlan.FACTORY.newInstance().of(source, source, SetOperationKind.UNION_ALL, 0, 0, false);
        union.getOutput().copyFrom(source.getOutput());
        assertFails(union, PlanVerifier.NODE_SHARED, "FunctionSourcePlan");
    }

    @Test
    public void testOuterColumnResolvesInPrecedingInput() {
        final FunctionSourcePlan master = source();
        final FunctionSourcePlan slave = source(5, 6);
        final JoinPlan join = join(master, filter(slave, OuterColumnExpression.FACTORY.newInstance().of(2, ColumnType.BOOLEAN, 0)));
        join.getInputs().getQuick(1).setDependent(true);
        verifier.verify(join, PlanStage.BOUND, BINDING);
        join.getInputs().getQuick(1).setDependent(false);
        assertFails(join, PlanVerifier.OUTER_COLUMN_SCOPE, "FilterPlan");
    }

    @Test
    public void testOuterColumnUnresolved() {
        final JoinPlan join = join(source(), filter(source(5, 6), OuterColumnExpression.FACTORY.newInstance().of(9, ColumnType.BOOLEAN, 0)));
        join.getInputs().getQuick(1).setDependent(true);
        try {
            verifier.verify(join, PlanStage.BOUND, BINDING);
            Assert.fail();
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.OUTER_COLUMN_UNRESOLVED);
            TestUtils.assertContains(e.getMessage(), "after SqlBinder.bind");
        }
    }

    @Test
    public void testJoinMasterCopyOnlyForSpliceOverJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mc_a (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mc_b (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String spliceOverJoin = "SELECT * FROM mc_a CROSS JOIN mc_b SPLICE JOIN mc_b c";
            assertAlgorithmContradicts(spliceOverJoin, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(2);
                Assert.assertEquals(RowCopy.JOIN_RANDOM_ACCESS, step.getMasterCopy());
                Assert.assertNull(join.getOrderedInputs().getQuick(1).getMasterCopy());
                step.setMasterCopy(RowCopy.REPLAY);
            }, PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts(spliceOverJoin, JoinPlan.class,
                    join -> join.getOrderedInputs().getQuick(1).setMasterCopy(RowCopy.JOIN_RANDOM_ACCESS), PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts("SELECT * FROM mc_a SPLICE JOIN mc_b", JoinPlan.class,
                    join -> join.getOrderedInputs().getQuick(1).setMasterCopy(RowCopy.JOIN_RANDOM_ACCESS), PlanVerifier.OUTPUT_COPY);
        });
    }

    @Test
    public void testOutputCopyGivesWhatTheNodeLacks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE oc_t (ts TIMESTAMP, s STRING, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM oc_t", ScanPlan.class, scan -> {
                Assert.assertNull(scan.getOutputCopy());
                scan.setOutputCopy(RowCopy.RANDOM_ACCESS);
            }, PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts("SELECT * FROM oc_t", ScanPlan.class, scan -> scan.setOutputCopy(RowCopy.JOIN_RANDOM_ACCESS),
                    PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts("SELECT * FROM oc_t", ScanPlan.class, scan -> scan.setOutputCopy(RowCopy.REPLAY),
                    PlanVerifier.OUTPUT_COPY);
            assertAlgorithmContradicts("SELECT * FROM oc_t", ScanPlan.class, scan -> scan.setOutputCopy(RowCopy.JOIN_CACHE),
                    PlanVerifier.OUTPUT_COPY);
        });
    }

    @Test
    public void testOutputCopyOfNodeBuiltIntoItsConsumer() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ic_t (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM (SELECT ts, sum(v) total FROM ic_t SAMPLE BY 1h) ORDER BY ts LIMIT 2", LimitPlan.class, limit -> {
                final SortPlan sort = (SortPlan) LogicalPlans.skipProjects(limit.getChild());
                Assert.assertEquals(SortPlan.Algorithm.INPUT_ORDER, sort.getAlgorithm());
                Assert.assertNull(sort.getOutputCopy());
                sort.setOutputCopy(RowCopy.RANDOM_ACCESS);
            }, PlanVerifier.OUTPUT_COPY);
        });
    }

    @Test
    public void testOutputForwarding() {
        final FunctionSourcePlan source = source();
        final FilterPlan filter = filter(source, column(2, ColumnType.BOOLEAN));
        filter.getOutput().remove(0);
        assertFails(filter, PlanVerifier.OUTPUT_FORWARDING, "FilterPlan");
    }

    @Test
    public void testOutputForwardingAttributes() {
        final FunctionSourcePlan source = source();
        final FilterPlan filter = filter(source, column(2, ColumnType.BOOLEAN));
        filter.getOutput().setColumnName(0, "renamed", null);
        assertFails(filter, PlanVerifier.OUTPUT_FORWARDING + " [column id 1]", "FilterPlan");
        filter.deriveOutput();
        filter.getOutput().setSymbolTableStatic(1, true);
        assertFails(filter, PlanVerifier.OUTPUT_FORWARDING + " [column id 2]", "FilterPlan");
        filter.deriveOutput();
        filter.getOutput().protectName(1);
        assertFails(filter, PlanVerifier.OUTPUT_FORWARDING + " [column id 2]", "FilterPlan");
        filter.deriveOutput();
        verifier.verify(filter, PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testParquetPushdownContradictsPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pp (ts TIMESTAMP, t2 TIMESTAMP, x LONG, d DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM pp WHERE x > 1", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                Assert.assertEquals(1, pushdown.getConditionCount());
                pushdown.addCondition(1_000, PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, pushdown.valueMark());
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE d > 1", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                Assert.assertEquals(1, pushdown.getConditionCount());
                final int columnId = pushdown.getColumnId(0);
                pushdown.clear();
                pushdown.setPushed(true);
                pushdown.addCondition(columnId, PushdownFilterCondition.OP_IS_NULL, TemporalReading.EXACT, false, pushdown.valueMark());
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE x > 1", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                pushdown.addValue(pushdown.getValue(0));
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE t2 IN '2024-01-01'", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                Assert.assertEquals(ParquetPushdown.RANGE, pushdown.getValueCount(0));
                final int columnId = pushdown.getColumnId(0);
                pushdown.clear();
                pushdown.setPushed(true);
                pushdown.addCondition(columnId, PushdownFilterCondition.OP_BETWEEN, TemporalReading.SYMMETRIC, false, pushdown.valueMark() + 1);
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE x > 1", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                final int columnId = pushdown.getColumnId(0);
                pushdown.clear();
                pushdown.setPushed(true);
                pushdown.addValue(column(columnId, ColumnType.LONG));
                pushdown.addCondition(columnId, PushdownFilterCondition.OP_GT, TemporalReading.EXACT, false, 0);
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE x > 1 AND s = 'a'", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                Assert.assertEquals(2, pushdown.getConditionCount());
                pushdown.addCondition(pushdown.getColumnId(0), PushdownFilterCondition.OP_IS_NULL, TemporalReading.EXACT, false, pushdown.valueMark());
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT * FROM pp", ScanPlan.class, scan -> {
                Assert.assertFalse(scan.getPushdown().isPushed());
                scan.getPushdown().setPushed(true);
            }, PlanVerifier.PARQUET_PUSHDOWN);
            assertAlgorithmContradicts("SELECT x FROM long_sequence(5) WHERE x > 3", FilterPlan.class, filter -> {
                final ParquetPushdown pushdown = ((FunctionSourcePlan) filter.getChild()).getPushdown();
                Assert.assertEquals(1, pushdown.getConditionCount());
                final int columnId = pushdown.getColumnId(0);
                pushdown.clear();
                pushdown.setPushed(true);
                pushdown.addValue(column(columnId, ColumnType.LONG));
                pushdown.addCondition(columnId, PushdownFilterCondition.OP_GT, TemporalReading.EXACT, false, 0);
            }, PlanVerifier.PARQUET_PUSHDOWN);
            sqlExecutionContext.setParquetRowGroupPruningEnabled(false);
            assertAlgorithmContradicts("SELECT * FROM pp WHERE x > 1", ScanPlan.class, scan -> {
                final ParquetPushdown pushdown = scan.getPushdown();
                Assert.assertFalse(pushdown.isPushed());
                final OutputSchema output = scan.getOutput();
                pushdown.addCondition(output.getColumnId(output.getColumnIndexQuiet("x")), PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, 0);
            }, PlanVerifier.PARQUET_PUSHDOWN);
        });
    }

    @Test
    public void testParquetPushdownLong256() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pp (ts TIMESTAMP, id INT, h LONG256) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pp VALUES (1, 1, NULL), (2, 2, 255::LONG256), (3, 3, 256::LONG256)");
            bindVariableService.setLong256(0, 256, 0, 0, 0);
            assertPushdown("SELECT * FROM pp WHERE h < 256::LONG256", "");
            assertPushdown("SELECT * FROM pp WHERE h = $1", "");
            assertPushdown("SELECT * FROM pp WHERE 255::LONG256 < h AND id > 1", "id > 1 values");
            assertPushdown("SELECT * FROM pp WHERE id > 1 AND NOT (h >= $1)", "id > 1 values");
            assertPushdown("SELECT * FROM pp WHERE h IS NULL", "h IS NULL 0 values");
            assertPushdown("SELECT * FROM pp WHERE h IS NOT NULL", "h IS NOT NULL 0 values");

            final String sql = "SELECT id FROM pp WHERE h < $1";
            assertQuery(sql).returns("id\n2\n");
            execute("ALTER TABLE pp CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            assertQuery(sql).returns("id\n2\n");
        });
    }

    @Test
    public void testParquetPushdownMayPushFewerConditions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pp (ts TIMESTAMP, x LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT * FROM pp WHERE x > 1 AND s = 'a'", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final ParquetPushdown pushdown = find(plan, ScanPlan.class).getPushdown();
                Assert.assertEquals(2, pushdown.getConditionCount());
                final int columnId = pushdown.getColumnId(1);
                final int operation = pushdown.getOperation(1);
                final TemporalReading reading = pushdown.getReading(1);
                final BoundExpression value = pushdown.getValue(1);
                pushdown.clear();
                pushdown.setPushed(true);
                pushdown.addValue(value);
                pushdown.addCondition(columnId, operation, reading, false, 0);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                pushdown.clear();
                pushdown.setPushed(true);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testParquetPushdownRecordsPredicateConditions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pp (ts TIMESTAMP, t2 TIMESTAMP, x LONG, d DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertPushdown("SELECT * FROM pp WHERE x > 1", "x > 1 values");
            assertPushdown("SELECT * FROM pp WHERE 5 > x", "x < 1 values");
            assertPushdown("SELECT * FROM pp WHERE NOT (x < 5)", "x >= 1 values or NULL");
            assertPushdown("SELECT * FROM pp WHERE NOT (x = 5)", "");
            assertPushdown("SELECT * FROM pp WHERE x = NULL", "x IS NULL 0 values");
            assertPushdown("SELECT * FROM pp WHERE x != NULL", "x IS NOT NULL 0 values");
            assertPushdown("SELECT * FROM pp WHERE d = NULL", "");
            assertPushdown("SELECT * FROM pp WHERE d != NULL", "d IS NOT NULL 0 values");
            assertPushdown("SELECT * FROM pp WHERE x IN (1, 2, 3)", "x = 3 values");
            assertPushdown("SELECT * FROM pp WHERE s IN (SELECT s FROM pp) AND x > 2", "x > 1 values");
            assertPushdown("SELECT * FROM pp WHERE x = 1 OR x = 2", "x = 2 values");
            assertPushdown("SELECT * FROM pp WHERE x = 1 OR d = 2", "");
            assertPushdown("SELECT * FROM pp WHERE x BETWEEN 1 AND 3", "x BETWEEN 2 values");
            assertPushdown("SELECT * FROM pp WHERE x > rnd_long()", "");
            assertPushdown("SELECT * FROM pp WHERE x > 1 AND s = 'a' AND x < d", "x > 1 values; s = 1 values");
            assertPushdown("SELECT * FROM pp WHERE t2 IN '2024-01-01'", "t2 BETWEEN 1704067200000000..1704153599999999");
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            assertPushdown("SELECT * FROM pp WHERE x > $1", "x > 1 values");
            sqlExecutionContext.setParquetRowGroupPruningEnabled(false);
            assertPushdown("SELECT * FROM pp WHERE x > 1", null);
        });
    }

    @Test
    public void testPredicateConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE constant_predicate (a INT, b INT)");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM constant_predicate WHERE a = b", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final FunctionExpression comparison = (FunctionExpression) find(compiler.getPlanForTesting(), FilterPlan.class).getPredicate();
                final ObjList<BoundExpression> arguments = new ObjList<>();
                arguments.add(ConstantExpression.FACTORY.newInstance().ofInt(1, 0));
                arguments.add(ConstantExpression.FACTORY.newInstance().ofInt(1, 0));
                final FunctionExpression unfolded = FunctionExpression.FACTORY.newInstance().of(comparison, arguments, BoundExpression.CONSTANT);
                verifier.verify(filter(source(), ConstantExpression.FACTORY.newInstance().ofBoolean(true, 0)), PlanStage.REWRITTEN, PASS);
                assertFails(filter(source(), unfolded), PlanVerifier.PREDICATE_CONSTANT, "FilterPlan");
            }
        });
    }

    @Test
    public void testPredicateType() {
        final FunctionSourcePlan source = source();
        assertFails(filter(source, column(1, ColumnType.INT)), PlanVerifier.PREDICATE_TYPE, "FilterPlan");
    }

    @Test
    public void testProjectAliasReadsLaterColumn() {
        final ProjectPlan project = ProjectPlan.FACTORY.newInstance().of(source(), 4);
        project.getExpressions().add(column(4, ColumnType.INT));
        project.getExpressions().add(column(1, ColumnType.INT));
        project.getOutput().add(3, "x", ColumnType.INT, true);
        project.getOutput().add(4, "y", ColumnType.INT, true);
        assertFails(project, PlanVerifier.UNRESOLVED_COLUMN + " [column id 4]", "ProjectPlan");
        project.getExpressions().setQuick(0, column(1, ColumnType.INT));
        project.getExpressions().setQuick(1, column(3, ColumnType.INT));
        verifier.verify(project, PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testProjectAliasUnderUpdateConversions() {
        final ProjectPlan project = ProjectPlan.FACTORY.newInstance().of(source(), 4);
        project.getExpressions().add(column(1, ColumnType.INT));
        project.getExpressions().add(column(3, ColumnType.INT));
        project.getOutput().add(3, "x", ColumnType.INT, true);
        project.getOutput().add(4, "y", ColumnType.INT, true);
        verifier.verify(project, PlanStage.REWRITTEN, PASS);
        project.getUpdateTargetTypes().add(ColumnType.INT);
        project.getUpdateTargetTypes().add(ColumnType.INT);
        assertFails(project, PlanVerifier.UNRESOLVED_COLUMN + " [column id 3]", "ProjectPlan");
    }

    @Test
    public void testProjectShape() {
        final FunctionSourcePlan source = source();
        final ProjectPlan project = ProjectPlan.FACTORY.newInstance().of(source, 4);
        project.getExpressions().add(column(1, ColumnType.INT));
        assertFails(project, PlanVerifier.PROJECT_SHAPE, "ProjectPlan");
    }

    @Test
    public void testProjectTimestampKept() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kept (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final PlanFailure atSort = (plan, invariant, nodeName) -> assertFails(plan, invariant, "SortPlan");
            assertAlgorithmContradicts("SELECT ts, sum(v) sv FROM kept SAMPLE BY 1d ORDER BY sv", ProjectPlan.class, project -> {
                Assert.assertTrue(project.isInputTimestampKept());
                project.setInputTimestampKept(false);
            }, PlanVerifier.PROJECT_TIMESTAMP_KEPT, atSort);
            assertAlgorithmContradicts("SELECT ts, sum(v) sv FROM kept SAMPLE BY 1d", ProjectPlan.class, project -> {
                Assert.assertFalse(project.isInputTimestampKept());
                project.setInputTimestampKept(true);
            }, PlanVerifier.PROJECT_TIMESTAMP_KEPT, atSort);
            assertAlgorithmContradicts("SELECT v + 1 w, ts FROM kept", ProjectPlan.class,
                    project -> project.setInputTimestampKept(true), PlanVerifier.PROJECT_TIMESTAMP_KEPT);
            assertAlgorithmContradicts("SELECT v + 1 w, ts FROM kept LIMIT 2", ProjectPlan.class,
                    project -> project.setInputTimestampKept(true), PlanVerifier.PROJECT_TIMESTAMP_KEPT,
                    (plan, invariant, nodeName) -> assertFails(plan, invariant, "LimitPlan"));
            execute("CREATE TABLE other (k SYMBOL, w INT, ts2 TIMESTAMP) TIMESTAMP(ts2) PARTITION BY DAY");
            for (String query : new String[]{
                    "SELECT sum(v) sv, ts FROM kept SAMPLE BY 1d ORDER BY sv",
                    "SELECT * FROM kept ASOF JOIN other ON kept.v = other.w ORDER BY w",
                    "SELECT * FROM (SELECT ts, sum(v) sv FROM kept SAMPLE BY 1d) TIMESTAMP(ts) ORDER BY sv"
            }) {
                assertAlgorithmContradicts(query, SortPlan.class, sort -> {
                    final ProjectPlan project = (ProjectPlan) sort.getChild();
                    Assert.assertFalse(query, project.isInputTimestampKept());
                    project.setInputTimestampKept(true);
                }, PlanVerifier.PROJECT_TIMESTAMP_KEPT);
            }
        });
    }

    @Test
    public void testProjectType() {
        final FunctionSourcePlan source = source();
        final ProjectPlan project = ProjectPlan.FACTORY.newInstance().of(source, 4);
        project.getExpressions().add(column(1, ColumnType.INT));
        project.getOutput().add(3, "a", ColumnType.LONG, true);
        assertFails(project, PlanVerifier.PROJECT_TYPE, "ProjectPlan");
    }

    @Test
    public void testReplaceInputDerivesOutput() {
        final FilterPlan filter = filter(source(), column(2, ColumnType.BOOLEAN));
        final FunctionSourcePlan replacement = source(5, 2);
        replacement.getOutput().add(3, "ts", ColumnType.TIMESTAMP, true);
        replacement.getSourceColumnIndexes().add(2);
        replacement.getOutput().setTimestampIndex(2);
        filter.replaceInput(0, replacement);
        Assert.assertEquals(3, filter.getOutput().getColumnCount());
        Assert.assertEquals(5, filter.getOutput().getColumnId(0));
        Assert.assertEquals(2, filter.getOutput().getTimestampIndex());
        verifier.verify(filter, PlanStage.REWRITTEN, PASS);
        final SortPlan sort = SortPlan.FACTORY.newInstance().of(source(), 4);
        sort.getColumnIds().add(3);
        sort.getDirections().add(SortDirection.DESCENDING);
        sort.replaceInput(0, filter);
        Assert.assertEquals(2, sort.getOutput().getTimestampIndex());
        verifier.verify(sort, PlanStage.REWRITTEN, PASS);
        sort.getColumnIds().setQuick(0, 5);
        sort.replaceInput(0, filter);
        Assert.assertEquals(-1, sort.getOutput().getTimestampIndex());
        verifier.verify(sort, PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testRowIdReadOfInputWithoutRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ra_a (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ra_b (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String union = "(SELECT k, x, ts FROM ra_a UNION ALL SELECT k, x, ts FROM ra_b)";
            assertAlgorithmContradicts("SELECT k, x FROM " + union + " ORDER BY x", SortPlan.class, sort -> {
                Assert.assertEquals(SortPlan.Algorithm.MATERIALIZED, sort.getAlgorithm());
                sort.setAlgorithm(SortPlan.Algorithm.LIGHT);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT a.x, u.x FROM ra_a a JOIN " + union + " u ON a.k = u.k", JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.HASH, step.getAlgorithm());
                step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT x, sum(x) OVER (ORDER BY k) s FROM " + union, WindowPlan.class, window -> {
                Assert.assertEquals(WindowPlan.Algorithm.CACHED, window.getAlgorithm());
                window.setAlgorithm(WindowPlan.Algorithm.CACHED_LIGHT);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT ts, k, x FROM (SELECT a.ts, a.k, b.x FROM ra_a a CROSS JOIN ra_b b) LATEST ON ts PARTITION BY k",
                    LatestByPlan.class, latest -> {
                        Assert.assertEquals(LatestByPlan.Algorithm.MATERIALIZED, latest.getAlgorithm());
                        latest.setAlgorithm(LatestByPlan.Algorithm.LIGHT);
                    }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT ts, k FROM (SELECT ts, k FROM ra_a UNION ALL SELECT a.ts, a.k FROM ra_a a CROSS JOIN ra_b b) ORDER BY ts",
                    SetOperationPlan.class, operation -> {
                        Assert.assertNull(operation.getRightBranchSort());
                        operation.setMerge(operation.isMerged(), SortPlan.Algorithm.LIGHT);
                    }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT DISTINCT ts, k, row_number() OVER () rn FROM ra_a", DistinctPlan.class, distinct -> {
                Assert.assertEquals(DistinctPlan.Algorithm.HASH, distinct.getAlgorithm());
                distinct.setAlgorithm(DistinctPlan.Algorithm.TIME_SERIES);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
        });
    }

    @Test
    public void testGroupingCallOutsideGroupingSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sets (a INT, v INT)");
            assertAlgorithmContradicts("SELECT a, GROUPING(a) g, sum(v) s FROM sets GROUP BY ROLLUP(a)", AggregatePlan.class,
                    aggregate -> aggregate.getGroupingSets().clear(), PlanVerifier.GROUPING_CALL);
        });
    }

    @Test
    public void testGroupingSetListsNoKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sets (a INT, v INT)");
            assertAlgorithmContradicts("SELECT a, sum(v) s FROM sets GROUP BY ROLLUP(a)", AggregatePlan.class,
                    aggregate -> aggregate.getGroupingSets().getQuick(0).add(1), PlanVerifier.GROUPING_SET_KEY);
        });
    }

    @Test
    public void testGroupingSetRollsUpComputedKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sets (a INT, b INT, v INT)");
            assertAlgorithmContradicts("SELECT a + 1 k, b, sum(v) s FROM sets GROUP BY k, ROLLUP(b)", AggregatePlan.class,
                    aggregate -> aggregate.getGroupingSets().getQuick(1).clear(), PlanVerifier.GROUPING_SET_ROLLUP);
        });
    }

    @Test
    public void testGroupingSetsServeNoSharedCursors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sets (a INT, v INT)");
            assertAlgorithmContradicts("SELECT a, sum(v) s FROM sets GROUP BY ROLLUP(a)", AggregatePlan.class,
                    aggregate -> aggregate.setSharedConsumerCount(1), PlanVerifier.GROUPING_SET_SHARED);
        });
    }

    @Test
    public void testSampleByBucketKeyStale() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT sym, ts, sum(x) s FROM sampled SAMPLE BY 1h", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(1, aggregate.getBucketKeyIndex());
                aggregate.setBucketKeyIndex(0);
            }, PlanVerifier.SAMPLE_BY_BUCKET);
        });
    }

    @Test
    public void testSampleByBucketUnfloored() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT sym, ts, sum(x) s FROM sampled SAMPLE BY 1h", AggregatePlan.class, aggregate -> {
                final int bucketKeyIndex = aggregate.getBucketKeyIndex();
                final FunctionExpression floor = (FunctionExpression) aggregate.getGroupingExpressions().getQuick(bucketKeyIndex);
                Assert.assertEquals("timestamp_floor_utc", floor.getName());
                aggregate.getGroupingExpressions().setQuick(bucketKeyIndex, floor.argumentAt(1));
            }, PlanVerifier.SAMPLE_BY_BUCKET_UNFLOORED);
        });
    }

    @Test
    public void testSampleByCursorContradictsFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, first(x) FROM sampled SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", SampleByPlan.class, sample -> {
                Assert.assertTrue(sample.isSampleByCursorRequired());
                Assert.assertTrue(sample.hasSampleByTableInput());
                sample.setSampleByCursorRequired(false);
            }, PlanVerifier.SAMPLE_BY_SHAPE);
        });
    }

    @Test
    public void testSampleByCursorContradictsInputFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String query = "SELECT ts, sum(x) s FROM (SELECT * FROM sampled) SAMPLE BY 1h FILL(NULL)";
            assertAlgorithmContradicts(query, SampleByPlan.class, sample -> {
                Assert.assertTrue(sample.hasSampleByDesignatedInput());
                sample.setSampleByDesignatedInput(false);
            }, PlanVerifier.SAMPLE_BY_SHAPE);
            assertAlgorithmContradicts(query, SampleByPlan.class, sample -> {
                Assert.assertTrue(sample.hasSampleBySteppableStride());
                sample.setSampleBySteppableStride(false);
            }, PlanVerifier.SAMPLE_BY_SHAPE);
        });
    }

    @Test
    public void testSampleByGroupingContradictsFacts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sampled (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, sum(x) s FROM sampled SAMPLE BY 1h FILL(NULL)", AggregatePlan.class, aggregate -> {
                Assert.assertFalse(aggregate.isSampleByCursorRequired());
                Assert.assertTrue(aggregate.hasSampleByTableInput());
                Assert.assertTrue(aggregate.hasSampleByFill());
                aggregate.setSampleByTableInput(false);
            }, PlanVerifier.SAMPLE_BY_SHAPE);
        });
    }

    @Test
    public void testSampleByFirstLastWithoutIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, first(x) FROM grouped SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", SampleByPlan.class, sample -> {
                Assert.assertEquals(SampleByPlan.Algorithm.FILL_NONE, sample.getAlgorithm());
                sample.setAlgorithm(SampleByPlan.Algorithm.FIRST_LAST_INDEX);
            }, PlanVerifier.SAMPLE_BY_ALGORITHM);
        });
    }

    @Test
    public void testSampleByFillValueWithoutFill() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, first(x) f FROM grouped SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", SampleByPlan.class, sample -> {
                Assert.assertEquals(SampleByPlan.Algorithm.FILL_NONE, sample.getAlgorithm());
                sample.setAlgorithm(SampleByPlan.Algorithm.FILL_VALUE);
            }, PlanVerifier.SAMPLE_BY_ALGORITHM);
        });
    }

    @Test
    public void testLatestByRereadsOnlyAStableInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lr (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String input : new String[]{
                    "SELECT ts, k, rnd_int() x FROM lr",
                    "SELECT a.ts, a.k FROM lr a CROSS JOIN (SELECT k FROM lr WHERE rnd_boolean()) b"
            }) {
                assertAlgorithmContradicts("SELECT * FROM (" + input + ") LATEST ON ts PARTITION BY k", LatestByPlan.class, latest -> {
                    Assert.assertEquals(LatestByPlan.Algorithm.COPY, latest.getAlgorithm());
                    latest.setAlgorithm(LatestByPlan.Algorithm.MATERIALIZED);
                }, PlanVerifier.LATEST_BY_REREAD);
            }
        });
    }

    @Test
    public void testLatestByAscendingOrderUnproved() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lt (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, k, x FROM ((SELECT ts, k, x FROM lt ORDER BY k LIMIT 100) TIMESTAMP(ts)) LATEST ON ts PARTITION BY k",
                    LatestByPlan.class, latest -> {
                        Assert.assertEquals(LatestByPlan.Algorithm.LIGHT, latest.getAlgorithm());
                        latest.setAlgorithm(LatestByPlan.Algorithm.ASCENDING_LIGHT);
                    }, PlanVerifier.LATEST_BY_ORDER);
        });
    }

    @Test
    public void testScanKeyPattern() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE kp (sym SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // The pattern access path reads the symbols one conjunct of the residual matches, and the rest of the
            // residual filters the rows they admit; an equal call that is not that conjunct leaves it in the rest.
            assertAlgorithmContradicts("SELECT * FROM kp WHERE sym LIKE 'a%' AND v = 1", ScanPlan.class, scan -> {
                final FunctionExpression pattern = scan.getKeyPattern();
                Assert.assertNotNull(pattern);
                scan.setKeyPattern(FunctionExpression.FACTORY.newInstance().of(pattern, pattern.getPosition()));
            }, PlanVerifier.SCAN_KEY_PATTERN);
        });
    }

    @Test
    public void testSetOperationMergeOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ma (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mb (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String concatenation = "SELECT ts, k FROM ma UNION ALL SELECT ts, k FROM mb";
            assertAlgorithmContradicts(concatenation, SetOperationPlan.class, operation -> {
                Assert.assertFalse(operation.isMerged());
                operation.setMerge(true, null);
            }, PlanVerifier.SET_OPERATION_MERGE_ORDER);
            assertAlgorithmContradicts(concatenation, SetOperationPlan.class, operation -> {
                Assert.assertNull(operation.getRightBranchSort());
                operation.setMerge(false, SortPlan.Algorithm.LIGHT);
            }, PlanVerifier.SET_OPERATION_MERGE_ORDER);
            assertAlgorithmContradicts("SELECT ts, k FROM (SELECT ts, k FROM ma UNION ALL (SELECT max(ts) ts, k FROM mb GROUP BY k) TIMESTAMP(ts)) ORDER BY ts",
                    SetOperationPlan.class, operation -> {
                        Assert.assertTrue(operation.isMerged());
                        Assert.assertNotNull(operation.getRightBranchSort());
                        operation.setMerge(true, null);
                    }, PlanVerifier.SET_OPERATION_MERGE_ORDER);
        });
    }

    @Test
    public void testSetOperationCastFactStale() throws Exception {
        assertMemoryLeak(() -> assertAlgorithmContradicts("SELECT 1::INT a UNION ALL SELECT 2::LONG a", SetOperationPlan.class, operation -> {
            Assert.assertTrue(operation.isCastRequired());
            operation.setCastRequired(false);
        }, PlanVerifier.SET_OPERATION_CAST));
    }

    @Test
    public void testSetOperationCastTypeStale() throws Exception {
        assertMemoryLeak(() -> assertAlgorithmContradicts("SELECT 1::INT a UNION ALL SELECT 2::LONG a", SetOperationPlan.class, operation -> {
            Assert.assertTrue(operation.isCastRequired());
            Assert.assertEquals(ColumnType.LONG, operation.getCastTypes().getQuick(0));
            operation.getCastTypes().setQuick(0, ColumnType.INT);
        }, PlanVerifier.SET_OPERATION_CAST));
    }

    @Test
    public void testSetOperationRightSortCopiesCursorColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("""
                    SELECT * FROM (
                        (SELECT ts, x, pg_catalog.pg_class() r FROM t) UNION ALL (SELECT ts, x, pg_catalog.pg_class() r FROM t)
                    ) ORDER BY ts
                    """, SetOperationPlan.class, operation -> {
                Assert.assertTrue(operation.isMerged());
                Assert.assertNull(operation.getRightBranchSort());
                operation.setMerge(true, SortPlan.Algorithm.MATERIALIZED);
            }, PlanVerifier.INPUT_COPY);
        });
    }

    @Test
    public void testSetOperationShape() {
        final FunctionSourcePlan left = source();
        final FunctionSourcePlan right = source(5, 6);
        right.getOutput().remove(1);
        right.getSourceColumnIndexes().setPos(1);
        final SetOperationPlan union = SetOperationPlan.FACTORY.newInstance().of(left, right, SetOperationKind.UNION_ALL, 0, 0, false);
        union.getOutput().copyFrom(left.getOutput());
        assertFails(union, PlanVerifier.SET_OPERATION_SHAPE, "SetOperationPlan");
    }

    @Test
    public void testSharedRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, i INT, v LONG, s SYMBOL)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            verifier.setBatchEngine(true);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("""
                            WITH g AS (SELECT k, i, s, sum(v) v FROM t GROUP BY k, i, s)
                            SELECT a.k, b.i, b.s, b.v FROM g a JOIN g b ON a.k = b.i
                            """, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SharedReadPlan read = find(plan, SharedReadPlan.class);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
                assertFails(plan, PlanVerifier.SHARED_READ_ALGORITHM, "SharedReadPlan");
                read.setAlgorithm(ReadPlan.Algorithm.SHARED);
                verifier.setBatchEngine(false);
                assertFails(plan, PlanVerifier.SHARED_READ_ALGORITHM, "SharedReadPlan");
                verifier.setBatchEngine(true);
                read.setAlgorithm(null);
                verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                read.setAlgorithm(ReadPlan.Algorithm.SHARED);

                final IntList targetIds = read.getTargetColumnIds();
                Assert.assertEquals(3, targetIds.size());
                final int targetId = targetIds.getQuick(2);
                targetIds.setQuick(2, targetIds.getQuick(0));
                assertFails(plan, PlanVerifier.SHARED_READ_COLUMNS, "SharedReadPlan");
                targetIds.setQuick(2, read.getOutput().getColumnId(2));
                assertFails(plan, PlanVerifier.SHARED_READ_COLUMNS, "SharedReadPlan");
                targetIds.setPos(2);
                assertFails(plan, PlanVerifier.SHARED_READ_COLUMNS, "SharedReadPlan");
                targetIds.add(targetId);
                final AggregatePlan producer = (AggregatePlan) read.getTarget();
                forgetStage(plan);
                final int symbolIndex = ColumnType.isSymbol(read.getOutput().getColumnType(0)) ? 0 : 1;
                Assert.assertEquals(ColumnType.SYMBOL, read.getOutput().getColumnType(symbolIndex));
                final SharedReadPlan changed = SharedReadPlan.FACTORY.newInstance().of(producer, 0);
                changed.setAlgorithm(ReadPlan.Algorithm.SHARED);
                changed.getTargetColumnIds().addAll(targetIds);
                changed.getOutput().copyFrom(read.getOutput());
                changed.getOutput().setSymbolTableStatic(symbolIndex, !read.getOutput().isSymbolTableStatic(symbolIndex));
                final ObjList<LogicalPlan> readers = new ObjList<>();
                plan.walkTopDown(node -> {
                    for (int i = 0, n = node.inputCount(); i < n; i++) {
                        if (node.inputAt(i) == read) {
                            readers.add(node);
                        }
                    }
                    return TreeWalk.CONTINUE;
                });
                Assert.assertEquals(1, readers.size());
                final LogicalPlan reader = readers.getQuick(0);
                final int inputIndex = reader.inputAt(0) == read ? 0 : 1;
                assertFails(plan, PlanVerifier.SHARED_READ_COLUMNS, "SharedReadPlan",
                        () -> reader.replaceInput(inputIndex, changed), () -> reader.replaceInput(inputIndex, read));

                final AggregatePlan outside = AggregatePlan.FACTORY.newInstance().of(producer.getChild(), producer.getPosition());
                outside.getGroupingExpressions().addAll(producer.getGroupingExpressions());
                outside.getOutput().copyFrom(producer.getOutput());
                assertFails(plan, PlanVerifier.SHARED_READ_PRODUCER, "SharedReadPlan", () -> read.of(outside, 0), () -> read.of(producer, 0));
                // only the groups of a GROUP BY and the rows of a join are worth it
                final ProjectPlan project = ProjectPlan.FACTORY.newInstance().of(producer, 0);
                project.getOutput().copyFrom(producer.getOutput());
                assertFails(plan, PlanVerifier.SHARED_READ_PRODUCER, "SharedReadPlan", () -> read.of(project, 0), () -> read.of(producer, 0));
            } finally {
                verifier.setBatchEngine(false);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testSharedSourceUnrecorded() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("""
                            SELECT o.x, r.y
                            FROM (SELECT x, string_agg(x::STRING, ',') s FROM t WHERE x <= 2 GROUP BY x) o
                            JOIN LATERAL (SELECT x y FROM t WHERE x <= o.x) r
                            """, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                verifier.verifySharedSources(plan, true);
                try {
                    verifier.verifySharedSources(plan, false);
                    Assert.fail("expected " + PlanVerifier.SHARED_SOURCE_UNRECORDED);
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), PlanVerifier.SHARED_SOURCE_UNRECORDED);
                    TestUtils.assertContains(e.getMessage(), " at SourceReadPlan position ");
                }
            }
        });
    }

    @Test
    public void testReadAgainRecomputesEmptyCursorColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT * FROM (SELECT s, r FROM (SELECT g.s, information_schema._pg_expandarray(ARRAY[1.0]) r FROM (SELECT ts, sum(x) s FROM t GROUP BY ts) g) LIMIT -1)",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final JoinPlan join = find(plan, JoinPlan.class);
                Assert.assertEquals(RowCopy.REPLAY, join.getOutputCopy());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                join.setOutputCopy(null);
                assertFails(plan, PlanVerifier.INPUT_RECOMPUTED, "LimitPlan");
                final FunctionSourcePlan source = find(plan, FunctionSourcePlan.class);
                source.setEmpty(false);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testSortCopiesEmptyCursorColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT * FROM (SELECT x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t) ORDER BY x",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                Assert.assertEquals(SortPlan.Algorithm.MATERIALIZED, find(plan, SortPlan.class).getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                final FunctionSourcePlan source = find(plan, FunctionSourcePlan.class);
                Assert.assertTrue(source.isEmpty());
                source.setEmpty(false);
                assertFails(plan, PlanVerifier.INPUT_COPY, "SortPlan");
            }
        });
    }

    @Test
    public void testSortCopiesCursorColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT * FROM (SELECT ts, x, pg_catalog.pg_class() r FROM t) ORDER BY ts", SortPlan.class, sort -> {
                Assert.assertEquals(SortPlan.Algorithm.INPUT_ORDER, sort.getAlgorithm());
                sort.setAlgorithm(SortPlan.Algorithm.MATERIALIZED);
            }, PlanVerifier.INPUT_COPY);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT * FROM (SELECT ts, x, pg_catalog.pg_class() r FROM t) ORDER BY ts DESC LIMIT 2",
                            sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final LimitPlan limit = find(plan, LimitPlan.class);
                final SortPlan sort = find(plan, SortPlan.class);
                Assert.assertNotEquals(SortPlan.Algorithm.COPIED_LIMITED, sort.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                limit.setApplication(LimitPlan.Application.SORT);
                sort.setAlgorithm(SortPlan.Algorithm.COPIED_LIMITED);
                assertFails(plan, PlanVerifier.INPUT_COPY, "SortPlan");
            }
        });
    }

    @Test
    public void testSortInputOrderOverNestedMarkoutHorizon() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("CREATE TABLE offs (usec_offs LONG)");
            assertAlgorithmContradicts("""
                    WITH h AS (
                        SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                        FROM orders CROSS JOIN (SELECT 1_000_000 * x AS usec_offs FROM long_sequence(3)) offsets
                        ORDER BY order_ts + usec_offs
                    )
                    SELECT /*+ markout_horizon(h offs) */ ts + usec_offs AS ts2
                    FROM h CROSS JOIN offs
                    ORDER BY ts + usec_offs
                    """, SortPlan.class, sort -> {
                Assert.assertTrue(sort.isMarkoutHorizon());
                Assert.assertFalse(sort.getAlgorithm().isInputOrder());
                sort.setAlgorithm(SortPlan.Algorithm.INPUT_ORDER);
            }, PlanVerifier.SORT_ALGORITHM);
        });
    }

    @Test
    public void testSortInputOrderWithoutProvenOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unordered (k TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            assertAlgorithmContradicts("SELECT * FROM unordered ORDER BY k", SortPlan.class, sort -> {
                Assert.assertFalse(sort.getAlgorithm().isInputOrder());
                sort.setAlgorithm(SortPlan.Algorithm.INPUT_ORDER);
            }, PlanVerifier.SORT_ALGORITHM);
            assertAlgorithmContradicts("SELECT * FROM ((SELECT * FROM unordered) TIMESTAMP(k)) ORDER BY k", SortPlan.class, sort -> {
                Assert.assertFalse(sort.getAlgorithm().isInputOrder());
                sort.setAlgorithm(SortPlan.Algorithm.INPUT_ORDER);
            }, PlanVerifier.SORT_ALGORITHM);
        });
    }

    @Test
    public void testSortKeys() {
        final FunctionSourcePlan source = source();
        final SortPlan sort = SortPlan.FACTORY.newInstance().of(source, 2);
        sort.getOutput().copyFrom(source.getOutput());
        assertFails(sort, PlanVerifier.SORT_KEYS, "SortPlan");
    }

    @Test
    public void testSortNullPlacementAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE placed (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT x FROM placed ORDER BY x NULLS LAST LIMIT 3", SortPlan.class, sort -> {
                Assert.assertTrue(sort.isEncoded());
                sort.setAlgorithm(SortPlan.Algorithm.LONG_TOP_K);
            }, PlanVerifier.SORT_ALGORITHM);
            assertAlgorithmContradicts("SELECT x FROM placed ORDER BY x NULLS LAST", SortPlan.class,
                    sort -> sort.setEncoded(false), PlanVerifier.SORT_ALGORITHM);
        });
    }

    @Test
    public void testSortNullPlacements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE placed (x INT, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String query = "SELECT x, b FROM placed ORDER BY x NULLS LAST";
            assertAlgorithmContradicts(query, SortPlan.class, sort -> {
                Assert.assertEquals(NullPlacement.LAST, sort.getNullPlacement(0));
                sort.setNullPlacement(1, NullPlacement.FIRST);
            }, PlanVerifier.SORT_NULL_PLACEMENTS);
            assertAlgorithmContradicts(query, SortPlan.class, sort -> sort.getKeyPositions().add(0), PlanVerifier.SORT_NULL_PLACEMENTS);
            assertAlgorithmContradicts(query, SortPlan.class, sort -> {
                final OutputSchema output = sort.getOutput();
                sort.getColumnIds().setQuick(0, output.getColumnId(output.getColumnIndexQuiet("b")));
            }, PlanVerifier.SORT_NULL_PLACEMENTS);
        });
    }

    @Test
    public void testSortTimestamp() {
        final FunctionSourcePlan source = source();
        source.getOutput().add(3, "ts", ColumnType.TIMESTAMP, true);
        source.getSourceColumnIndexes().add(2);
        final SortPlan sort = SortPlan.FACTORY.newInstance().of(source, 2);
        sort.getColumnIds().add(3);
        sort.getDirections().add(SortDirection.ASCENDING);
        sort.getOutput().copyFrom(source.getOutput());
        assertFails(sort, PlanVerifier.SORT_TIMESTAMP, "SortPlan");
        sort.deriveOutput();
        verifier.verify(sort, PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testSourceReadAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createLateralTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(LATERAL_OVER_UNION, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = find(plan, SourceReadPlan.class);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.REGENERATED, read.getAlgorithm());
                Assert.assertEquals(SourceReadPlan.Shape.REREADABLE, read.getShape());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                read.setAlgorithm(ReadPlan.Algorithm.SHARED);
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                read.setShape(SourceReadPlan.Shape.ROW_COPY);
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                read.setShape(SourceReadPlan.Shape.REBUILT);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                read.setShape(SourceReadPlan.Shape.REREADABLE);

                final LogicalPlan head = read.getSharedHead();
                final SetOperationPlan operation = (SetOperationPlan) LogicalPlans.unwrapColumnProjections(read.getTarget());
                Assert.assertSame(operation.getLeft(), head);
                Assert.assertTrue(operation.isHeadShared());
                read.setSharedHead(operation.getRight());
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                read.setSharedHead(head);
                operation.setHeadShared(false);
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                operation.setHeadShared(true);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT t.k, l.v FROM (SELECT k, count() n FROM x GROUP BY k) t CROSS JOIN LATERAL (SELECT c + t.k v FROM y LIMIT 1) l",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = find(plan, SourceReadPlan.class);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
                Assert.assertNull(read.getSharedHead());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                read.setSharedHead(read.getTarget());
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                read.setSharedHead(null);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
            assertAlgorithmUnplanned(LATERAL_OVER_UNION, SourceReadPlan.class, read -> read.setAlgorithm(null));
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT t.k, l.v FROM (SELECT t.k, l.v FROM (" + LATERAL_OVER_SCAN + ") t CROSS JOIN LATERAL (SELECT c + t.k v FROM y LIMIT 1) l) t"
                                    + " CROSS JOIN LATERAL (SELECT c + t.v v FROM y LIMIT 1) l",
                            sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = PlanShape.find(plan, SourceReadPlan.class,
                        sourceRead -> find(sourceRead.getSource().getInput(), SourceReadPlan.class) != null);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
                Assert.assertEquals(RowCopy.SHARED, read.getSource().getInput().getOutputCopy());
                Assert.assertEquals(SourceReadPlan.Shape.ROW_COPY, read.getShape());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
                assertFails(plan, PlanVerifier.SOURCE_READ_ALGORITHM, "SourceReadPlan");
                read.setAlgorithm(ReadPlan.Algorithm.SHARED);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testSourceReadColumns() throws Exception {
        assertMemoryLeak(() -> {
            createLateralTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(LATERAL_OVER_GROUP_BY, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = find(plan, SourceReadPlan.class);
                Assert.assertNotNull(read);
                Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                final IntList sourceIds = read.getTargetColumnIds();
                final int sourceId = sourceIds.getQuick(0);
                sourceIds.setQuick(0, read.getOutput().getColumnId(0));
                assertFails(plan, PlanVerifier.SOURCE_READ_COLUMNS, "SourceReadPlan");
                sourceIds.setQuick(0, sourceId);
                sourceIds.add(sourceId);
                assertFails(plan, PlanVerifier.SOURCE_READ_COLUMNS, "SourceReadPlan");
                sourceIds.setPos(1);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testSourceReadSharedCopyOfSharedSource() throws Exception {
        assertMemoryLeak(() -> {
            createLateralTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(LATERAL_OVER_GROUP_BY, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = find(plan, SourceReadPlan.class);
                Assert.assertNotNull(read);
                final LogicalPlan source = read.getSource().getInput();
                Assert.assertNull(source.getOutputCopy());
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                source.setOutputCopy(RowCopy.SHARED);
                assertFails(plan, PlanVerifier.OUTPUT_COPY, source.getClass().getSimpleName());
                source.setOutputCopy(null);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testSourceReadSource() throws Exception {
        assertMemoryLeak(() -> {
            createLateralTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(LATERAL_OVER_GROUP_BY, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final SourceReadPlan read = find(plan, SourceReadPlan.class);
                Assert.assertNotNull(read);
                final JoinInput source = read.getSource();
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                forgetStage(plan);
                read.setSource(JoinInput.FACTORY.newInstance().of(source.getInput(), JoinKind.CROSS, null, source.getPosition()));
                assertFails(plan, PlanVerifier.SOURCE_READ_SOURCE, "SourceReadPlan");
                read.setSource(source);

                JoinPlan join = null;
                for (LogicalPlan node = plan; join == null; ) {
                    final JoinPlan found = find(node, JoinPlan.class);
                    Assert.assertNotNull(found);
                    if (found.getInputs().indexOf(source) > -1) {
                        join = found;
                    } else {
                        node = found.getOrderedInputs().getQuick(1).getInput();
                    }
                }
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                final JoinInput step = ordered.getQuick(1);
                ordered.setQuick(1, ordered.getQuick(0));
                ordered.setQuick(0, step);
                assertFails(plan, PlanVerifier.SOURCE_READ_SOURCE, "SourceReadPlan");
                ordered.setQuick(0, ordered.getQuick(1));
                ordered.setQuick(1, step);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);

                assertFails(step.getInput(), PlanVerifier.SOURCE_READ_SOURCE, "SourceReadPlan");
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            }
        });
    }

    @Test
    public void testStreamKeyWithoutProvenOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE unordered (k TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts)");
            assertAlgorithmContradicts("SELECT k, count() FROM unordered GROUP BY k", AggregatePlan.class, aggregate -> {
                Assert.assertEquals(-1, aggregate.getStreamKeyIndex());
                aggregate.setStreaming(0, false);
            }, PlanVerifier.AGGREGATE_STREAM);
        });
    }

    @Test
    public void testStageRequired() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE staged (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT a FROM staged WHERE a > 1 ORDER BY a", sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                plan.walkTopDown(node -> {
                    Assert.assertEquals(PlanStage.PHYSICAL, node.getStage());
                    return TreeWalk.CONTINUE;
                });
                verifier.requireStage(plan, PlanStage.PHYSICAL, PASS);
                try {
                    verifier.requireStage(plan, PlanStage.REWRITTEN, PASS);
                    Assert.fail("expected " + PlanVerifier.STAGE);
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), PlanVerifier.STAGE + " in REWRITTEN at ");
                    TestUtils.assertContains(e.getMessage(), "after " + PASS);
                }
            }
        });
    }

    @Test
    public void testTimestampReadAfterMasterSidesSettle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (vk VARCHAR, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (vk VARCHAR, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = "l JOIN r ON r.vk = l.vk";
            assertMasterSideBindsTimestamp("SELECT count() FROM " + join + " SAMPLE BY 1d ALIGN TO FIRST OBSERVATION", "SampleByPlan");
            assertMasterSideBindsTimestamp("SELECT q.ts, a.v FROM (SELECT l.ts, l.vk FROM " + join + ") q ASOF JOIN r a ON (vk)", "JoinPlan");
            assertMasterSideBindsTimestamp("SELECT a.ts, q.v FROM r a LT JOIN (SELECT l.ts, l.v, l.vk FROM " + join + ") q ON (vk)", "JoinPlan");
            assertMasterSideBindsTimestamp("SELECT l.ts, sum(l.v) OVER (ORDER BY l.ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) FROM " + join, "WindowPlan");
        });
    }

    @Test
    public void testTimestampType() {
        final FunctionSourcePlan source = source();
        source.getOutput().setTimestampIndex(0);
        assertFails(source, PlanVerifier.TIMESTAMP_TYPE, "FunctionSourcePlan");
    }

    @Test
    public void testUnresolvedColumn() {
        final FunctionSourcePlan source = source();
        assertFails(filter(source, column(9, ColumnType.BOOLEAN)), PlanVerifier.UNRESOLVED_COLUMN + " [column id 9]", "FilterPlan");
    }

    @Test
    public void testValidPlanPasses() {
        final FunctionSourcePlan source = source();
        verifier.verify(filter(source, column(2, ColumnType.BOOLEAN)), PlanStage.REWRITTEN, PASS);
    }

    @Test
    public void testWindowCachedWhenStreamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (s STRING, sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, x, row_number() OVER () rn FROM grouped", WindowPlan.class, window -> {
                Assert.assertEquals(WindowPlan.Algorithm.STREAMING, window.getAlgorithm());
                window.setAlgorithm(WindowPlan.Algorithm.CACHED);
            }, PlanVerifier.WINDOW_ALGORITHM);
        });
    }

    @Test
    public void testWindowCachedLightWithoutEncodedKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (b BINARY, x INT)");
            assertAlgorithmContradicts("SELECT b, sum(x) OVER (ORDER BY x) FROM grouped", WindowPlan.class, window -> {
                Assert.assertEquals(WindowPlan.Algorithm.CACHED_LIGHT, window.getAlgorithm());
                final OutputSchema input = window.getChild().getOutput();
                window.getSpecs().getQuick(0).getOrderByColumnIds().setQuick(0, input.getColumnId(input.getColumnIndexQuiet("b")));
            }, PlanVerifier.WINDOW_ALGORITHM);
        });
    }

    @Test
    public void testWindowCachesUncopyableColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT s, c, row_number() OVER (ORDER BY s DESC) rn FROM (SELECT ts, sum(x) s, current_schemas(true) c FROM t GROUP BY ts)",
                    WindowPlan.class, window -> {
                        Assert.assertEquals(WindowPlan.Algorithm.CACHED_LIGHT, window.getAlgorithm());
                        window.setAlgorithm(WindowPlan.Algorithm.CACHED);
                    }, PlanVerifier.INPUT_COPY);
        });
    }

    @Test
    public void testWindowJoinParallelWithoutMasterPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("""
                    SELECT a.ts, sum(b.x) FROM (SELECT * FROM a LIMIT 3) a
                    WINDOW JOIN a b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    """, WindowJoinPlan.class, join -> {
                final WindowJoinStep step = join.getSteps().getQuick(0);
                Assert.assertEquals(WindowJoinStep.Algorithm.SERIAL, step.getAlgorithm());
                step.setAlgorithm(WindowJoinStep.Algorithm.PARALLEL);
            }, PlanVerifier.WINDOW_JOIN_ALGORITHM);
        });
    }

    @Test
    public void testWindowJoinNullExtensionFollowsFilterAndAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT a.ts, %s FROM a WINDOW JOIN a b ON (%s) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW";
            final Object[][] cases = {
                    {"sum(b.x)", "1 = 0", WindowJoinStep.NullExtension.NULL_PADDING},
                    {"sum(b.x), count()", "1 = 0", WindowJoinStep.NullExtension.EMPTY_VALUES},
                    {"sum(b.x)", "b.x > 0", WindowJoinStep.NullExtension.NONE},
                    {"sum(b.x)", "1 = 1", WindowJoinStep.NullExtension.NONE}
            };
            for (Object[] c : cases) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql.formatted(c[0], c[1]), sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan plan = compiler.getPlanForTesting();
                    Assert.assertEquals(c[2], find(plan, WindowJoinPlan.class).getSteps().getQuick(0).getNullExtension());
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                }
            }
        });
    }

    @Test
    public void testWindowOrderNotDelivered() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE grouped (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertAlgorithmContradicts("SELECT ts, x, sum(x) OVER (ORDER BY x ROWS UNBOUNDED PRECEDING) s FROM grouped", WindowPlan.class, window -> {
                final WindowSpec spec = window.getSpecs().getQuick(0);
                Assert.assertFalse(spec.isOrderDelivered());
                spec.setOrderDelivered(true);
                window.setAlgorithm(WindowPlan.Algorithm.STREAMING);
            }, PlanVerifier.WINDOW_ORDER);
            assertAlgorithmContradicts("SELECT ts, x, sum(x) OVER (ORDER BY ts) s FROM grouped", WindowPlan.class, window -> {
                final WindowSpec spec = window.getSpecs().getQuick(0);
                Assert.assertTrue(spec.isOrderDelivered());
                spec.getOrderByDirections().setQuick(0, SortDirection.DESCENDING);
            }, PlanVerifier.WINDOW_ORDER);
        });
    }

    @Test
    public void testHorizonProjectionChoicesAndLayout() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String sql = "SELECT a.ts, h.offset, b.v FROM a a HORIZON JOIN b b LIST (0s, 1s) AS h";
            assertAlgorithmUnplanned(sql, HorizonJoinPlan.class, horizon -> horizon.setAlgorithm(null));
            assertAlgorithmContradicts(sql, HorizonJoinPlan.class,
                    horizon -> horizon.setAlgorithm(HorizonJoinPlan.Algorithm.PARALLEL_STOLEN_FILTER), PlanVerifier.HORIZON_ALGORITHM);
            assertAlgorithmContradicts(sql, HorizonJoinPlan.class,
                    horizon -> horizon.setConsumer(HorizonJoinPlan.Consumer.AGGREGATE), PlanVerifier.HORIZON_CONSUMER);
            assertAlgorithmContradicts(sql, HorizonJoinPlan.class,
                    horizon -> horizon.getOutput().remove(horizon.getMaster().getOutput().getColumnCount()), PlanVerifier.HORIZON_JOIN_SHAPE);
            assertAlgorithmContradicts("SELECT h.offset FROM a a HORIZON JOIN b b RANGE FROM 0s TO 100s STEP 1s AS h",
                    HorizonJoinPlan.class, horizon -> {
                        Assert.assertEquals(HorizonJoinPlan.Algorithm.SERIAL, horizon.getAlgorithm());
                        horizon.setAlgorithm(HorizonJoinPlan.Algorithm.PARALLEL);
                    }, PlanVerifier.HORIZON_ALGORITHM);
            assertAlgorithmContradicts("SELECT h.offset FROM (SELECT * FROM a LIMIT 3) a HORIZON JOIN b b LIST (0s) AS h",
                    HorizonJoinPlan.class, horizon -> {
                        Assert.assertEquals(HorizonJoinPlan.Algorithm.SERIAL, horizon.getAlgorithm());
                        horizon.setAlgorithm(HorizonJoinPlan.Algorithm.PARALLEL);
                    }, PlanVerifier.HORIZON_ALGORITHM);
            final String fused = "SELECT h.offset, count() FROM a a HORIZON JOIN b b LIST (0s) AS h";
            assertAlgorithmContradicts(fused, HorizonJoinPlan.class, horizon -> {
                Assert.assertEquals(HorizonJoinPlan.Consumer.AGGREGATE, horizon.getConsumer());
                Assert.assertNull(horizon.getAlgorithm());
                horizon.setAlgorithm(HorizonJoinPlan.Algorithm.SERIAL);
            }, PlanVerifier.HORIZON_ALGORITHM);
            assertAlgorithmContradicts(fused, HorizonJoinPlan.class,
                    horizon -> horizon.setConsumer(HorizonJoinPlan.Consumer.PROJECTION), PlanVerifier.HORIZON_CONSUMER);
            assertAlgorithmContradicts(fused, HorizonJoinPlan.class, horizon -> horizon.setConsumer(null), PlanVerifier.HORIZON_CONSUMER);
        });
    }

    @Test
    public void testHorizonProjectionCollapsedIntoAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(
                            "SELECT count() FROM (SELECT h.offset FROM a a HORIZON JOIN b b LIST (0s) AS h)", sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                final AggregatePlan aggregate = find(plan, AggregatePlan.class);
                Assert.assertNotNull(aggregate);
                Assert.assertTrue(aggregate.getChild() instanceof ProjectPlan project && project.getChild() instanceof HorizonJoinPlan);
                verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                forgetStage(plan);
                aggregate.replaceInput(0, aggregate.getChild().inputAt(0));
                assertFails(plan, PlanVerifier.HORIZON_CONSUMER, "HorizonJoinPlan");
            }
        });
    }

    @Test
    public void testHorizonReadsMasterWithoutRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cov (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (px), px DOUBLE)
                    TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String join = " FROM cov t HORIZON JOIN quotes q ON (sym) LIST (0s) AS h WHERE t.sym = 'A'";
            assertAlgorithmContradicts("SELECT t.px, h.offset, q.bid" + join, HorizonJoinPlan.class, horizon -> {
                Assert.assertEquals(HorizonJoinPlan.Algorithm.PARALLEL, horizon.getAlgorithm());
                horizon.setAlgorithm(HorizonJoinPlan.Algorithm.SERIAL);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
            assertAlgorithmContradicts("SELECT h.offset, avg(q.bid)" + join, AggregatePlan.class, aggregate -> {
                Assert.assertEquals(AggregatePlan.Algorithm.PARALLEL, aggregate.getAlgorithm());
                aggregate.setAlgorithm(AggregatePlan.Algorithm.SERIAL);
            }, PlanVerifier.INPUT_RANDOM_ACCESS);
        });
    }

    @Test
    public void testHorizonSlaveWithoutTimeFrames() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            for (String sql : new String[]{
                    "SELECT h.offset, b.v FROM a a HORIZON JOIN b b LIST (0s) AS h",
                    "SELECT h.offset, avg(b.v) FROM a a HORIZON JOIN b b LIST (0s) AS h"
            }) {
                try (
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                        RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    final LogicalPlan plan = compiler.getPlanForTesting();
                    final HorizonJoinPlan horizon = find(plan, HorizonJoinPlan.class);
                    Assert.assertNotNull(horizon);
                    verifier.verify(plan, PlanStage.PHYSICAL, PASS);
                    ((ScanPlan) horizon.getSlaves().getQuick(0).getInput()).setRandomAccess(false);
                    verifier.verify(plan, PlanStage.REWRITTEN, PASS);
                    assertAccessPathsFail(plan, PlanVerifier.HORIZON_SLAVE_TIME_FRAME, "HorizonJoinPlan");
                }
            }
        });
    }

    @Test
    public void testWindowShape() {
        final FunctionSourcePlan source = source();
        final WindowPlan window = WindowPlan.FACTORY.newInstance().of(source, 0);
        window.getOutput().copyFrom(source.getOutput());
        window.getFunctionColumnIds().add(8);
        assertFails(window, PlanVerifier.WINDOW_SHAPE, "WindowPlan");
    }

    private static ColumnExpression column(int columnId, int type) {
        return ColumnExpression.FACTORY.newInstance().of(columnId, type, 0);
    }

    private static void createTemporalTables() throws Exception {
        execute("CREATE TABLE a (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private static FilterPlan filter(LogicalPlan input, BoundExpression predicate) {
        final FilterPlan filter = FilterPlan.FACTORY.newInstance().of(input, predicate, 1);
        filter.getOutput().copyFrom(input.getOutput());
        return filter;
    }

    /**
     * Forgets the stage the optimiser recorded on every node of a compiled plan, so that the test may rewrite the plan
     * into a violation.
     */
    private static void createLateralTables() throws Exception {
        execute("CREATE TABLE x (k INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE y (k INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private static void forgetStage(LogicalPlan plan) {
        plan.walkTopDown(node -> {
            node.setStage(null);
            return TreeWalk.CONTINUE;
        });
    }

    private static <T extends LogicalPlan> T find(LogicalPlan plan, Class<T> type) {
        if (type.isInstance(plan)) {
            return type.cast(plan);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final T found = find(plan.inputAt(i), type);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static JoinPlan join(LogicalPlan master, LogicalPlan slave) {
        final JoinPlan join = JoinPlan.FACTORY.newInstance().of(0);
        join.getInputs().add(JoinInput.FACTORY.newInstance().of(master, JoinKind.CROSS, "m", 0));
        join.getInputs().add(JoinInput.FACTORY.newInstance().of(slave, JoinKind.INNER, "s", 0));
        final OutputSchema output = join.getOutput();
        for (int i = 0; i < 2; i++) {
            final OutputSchema source = join.getInputs().getQuick(i).getSourceOutput();
            for (int k = 0, n = source.getColumnCount(); k < n; k++) {
                output.add(source.getColumnId(k), source.getColumnName(k), source.getColumnType(k), true);
            }
        }
        return join;
    }

    /**
     * A leaf with an INT column {@code a} and a BOOLEAN column {@code b} under the given ids (1 and 2 by default).
     */
    private static JoinInput lightHashStep(LogicalPlan plan) {
        if (plan instanceof JoinPlan join && join.getOrderedInputs().size() > 1
                && join.getOrderedInputs().getQuick(1).getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH) {
            return join.getOrderedInputs().getQuick(1);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final JoinInput step = lightHashStep(plan.inputAt(i));
            if (step != null) {
                return step;
            }
        }
        return null;
    }

    private static JoinInput nullExtendedStep(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (steps.getQuick(i).getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL) {
                return steps.getQuick(i);
            }
        }
        throw new AssertionError("no join step NULL-extended by its ON residual");
    }

    private static FunctionSourcePlan source(int... columnIds) {
        final FunctionSourcePlan source = FunctionSourcePlan.FACTORY.newInstance().of(0);
        source.getOutput().add(columnIds.length > 0 ? columnIds[0] : 1, "a", ColumnType.INT, true);
        source.getOutput().add(columnIds.length > 1 ? columnIds[1] : 2, "b", ColumnType.BOOLEAN, true);
        source.getSourceColumnIndexes().add(0);
        source.getSourceColumnIndexes().add(1);
        return source;
    }

    /**
     * A read of the two columns of the join input under the ids 5 and 6.
     */
    private static SourceReadPlan sourceRead(JoinInput source) {
        final SourceReadPlan read = SourceReadPlan.FACTORY.newInstance().of(source, 0);
        read.addColumn(5, 0, true);
        read.addColumn(6, 1, true);
        return read;
    }

    private void assertAccessPathsFail(LogicalPlan plan, String invariant, String nodeName) {
        try {
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            Assert.fail("expected " + invariant);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), invariant);
            TestUtils.assertContains(e.getMessage(), " at " + nodeName + " position ");
        }
    }

    private <T extends LogicalPlan> void assertAlgorithmContradicts(String sql, Class<T> type, PlanChange<T> change, String invariant) throws Exception {
        assertAlgorithmContradicts(sql, type, change, invariant, this::assertFails);
    }

    /**
     * Compiles the statement, checks that its plan verifies, changes the first node of the type in it and checks that
     * {@code failure} reports the invariant at that node.
     */
    private <T extends LogicalPlan> void assertAlgorithmContradicts(String sql, Class<T> type, PlanChange<T> change, String invariant,
                                                                    PlanFailure failure) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final T node = find(plan, type);
            Assert.assertNotNull(node);
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            change.apply(node);
            failure.assertFails(plan, invariant, type.getSimpleName());
        }
    }

    private void assertMatchFilterScopeContradicts(String query, MatchFilterScope planned, MatchFilterScope contradicting) throws Exception {
        assertAlgorithmContradicts(query, JoinPlan.class, join -> {
            final JoinInput step = join.getOrderedInputs().getLast();
            Assert.assertEquals(query, planned, step.getMatchFilterScope());
            step.setMatchFilterScope(contradicting);
        }, PlanVerifier.JOIN_MATCH_FILTER_SCOPE);
    }

    private void assertKeyTranslations(String sql, String translations, String expected) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final JoinPlan join = find(compiler.getPlanForTesting(), JoinPlan.class);
            Assert.assertNotNull(join);
            final ObjList<JoinKey> keys = join.getOrderedInputs().getQuick(1).getKeys();
            final StringBuilder sink = new StringBuilder();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i > 0) {
                    sink.append(',');
                }
                sink.append(keys.getQuick(i).isSymbolKeyTranslated());
            }
            Assert.assertEquals(sql, translations, sink.toString());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertCursorTwoPass(expected, cursor, factory.getMetadata());
            }
        }
    }

    private void assertPushdown(String sql, String expected) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final ScanPlan scan = find(compiler.getPlanForTesting(), ScanPlan.class);
            Assert.assertNotNull(scan);
            final ParquetPushdown pushdown = scan.getPushdown();
            Assert.assertEquals(sql, expected != null, pushdown.isPushed());
            final StringBuilder sink = new StringBuilder();
            for (int i = 0, r = 0, n = pushdown.getConditionCount(); i < n; i++) {
                if (i > 0) {
                    sink.append("; ");
                }
                sink.append(scan.getOutput().getColumnName(scan.getOutput().getColumnIndexById(pushdown.getColumnId(i)))).append(' ');
                sink.append(switch (pushdown.getOperation(i)) {
                    case PushdownFilterCondition.OP_EQ -> "=";
                    case PushdownFilterCondition.OP_LT -> "<";
                    case PushdownFilterCondition.OP_LE -> "<=";
                    case PushdownFilterCondition.OP_GT -> ">";
                    case PushdownFilterCondition.OP_GE -> ">=";
                    case PushdownFilterCondition.OP_IS_NULL -> "IS NULL";
                    case PushdownFilterCondition.OP_IS_NOT_NULL -> "IS NOT NULL";
                    case PushdownFilterCondition.OP_BETWEEN -> "BETWEEN";
                    default -> "?";
                }).append(' ');
                if (pushdown.getValueCount(i) == ParquetPushdown.RANGE) {
                    sink.append(pushdown.getRangeLo(r)).append("..").append(pushdown.getRangeHi(r));
                    r++;
                } else {
                    sink.append(pushdown.getValueCount(i)).append(" values");
                }
                if (pushdown.isNullMatching(i)) {
                    sink.append(" or NULL");
                }
            }
            Assert.assertEquals(sql, expected == null ? "" : expected, sink.toString());
        }
    }

    private void assertResidualJit(String sql, boolean isJitEligible, String filterPlan, String expected) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final ScanPlan scan = find(compiler.getPlanForTesting(), ScanPlan.class);
            Assert.assertNotNull(scan);
            Assert.assertEquals(sql, isJitEligible, scan.isResidualJitEligible());
            // filterPlan asserts LEGACY Async/Filter names; BATCH renders scan filters inline on Table Scan.
            if (filterPlan != null && sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                TestUtils.assertContains(planText(factory), filterPlan);
            }
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertCursorTwoPass(expected, cursor, factory.getMetadata());
            }
        }
    }

    private <T extends LogicalPlan> void assertAlgorithmUnplanned(String sql, Class<T> type, PlanChange<T> change) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final T node = find(plan, type);
            Assert.assertNotNull(node);
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            change.apply(node);
            verifier.verify(plan, PlanStage.REWRITTEN, PASS);
            assertAccessPathsFail(plan, PlanVerifier.CHOICE_UNPLANNED, type.getSimpleName());
        }
    }

    private void assertScanAgainstOrderContradicts(String sql, boolean isScanAgainstOrder) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final SortPlan sort = find(plan, SortPlan.class);
            Assert.assertEquals(SortPlan.Algorithm.PRESORTED_COPIED_LIMITED, sort.getAlgorithm());
            Assert.assertEquals(isScanAgainstOrder, sort.isScanAgainstOrder());
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            sort.setAlgorithm(SortPlan.Algorithm.PRESORTED_COPIED_LIMITED, !isScanAgainstOrder);
            assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
        }
    }

    private void assertPresortedContradicts(String sql, SortPlan.Algorithm planned, SortPlan.Algorithm presorted) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final SortPlan sort = find(plan, SortPlan.class);
            Assert.assertEquals(planned, sort.getAlgorithm());
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            sort.setAlgorithm(presorted);
            assertFails(plan, PlanVerifier.LIMIT_APPLICATION, "LimitPlan");
        }
    }

    /**
     * The consumer reads the designated timestamp of the light hash join of l and r, so operator planning fixes the
     * join's master side; a side left to the smaller input drops the timestamp and fails the plan.
     */
    private void assertNullKeyMatch(String sql, NullKeyMatch expected) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final JoinInput step = nullExtendedStep(find(compiler.getPlanForTesting(), JoinPlan.class));
            Assert.assertEquals(expected, PlanToFactoryRules.nullKeyMatch(step));
            Assert.assertEquals(expected, step.getNullKeyMatch());
        }
    }

    private void assertMasterSideBindsTimestamp(String sql, String consumer) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final JoinInput step = lightHashStep(plan);
            Assert.assertNotNull(sql, step);
            Assert.assertEquals(sql, BuildSide.FIXED_MASTER, step.getBuildSide());
            verifier.verify(plan, PlanStage.PHYSICAL, PASS);
            step.setBuildSide(BuildSide.SLAVE);
            assertAccessPathsFail(plan, PlanVerifier.TIMESTAMP_READ, consumer);
        }
    }

    private void assertCopyFails(LogicalPlan source, LogicalPlan copy, PlanFactRecorder sourceFacts, PlanFactRecorder copiedFacts, String fact,
                                 String nodeName) {
        try {
            PlanVerifier.verifyCopy(source, copy, sourceFacts, copiedFacts);
            Assert.fail("expected " + PlanVerifier.COPY_FACT);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), PlanVerifier.COPY_FACT + " in " + fact + " at " + nodeName + " position ");
        }
    }

    private void assertDecorrelationFails(LogicalPlan plan, String invariant, String nodeName) {
        try {
            verifier.verifyDecorrelation(plan, PASS, carriers);
            Assert.fail("expected " + invariant);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), invariant);
            TestUtils.assertContains(e.getMessage(), " at " + nodeName + " position ");
            TestUtils.assertContains(e.getMessage(), "after " + PASS);
        }
    }

    private void assertFails(LogicalPlan plan, String invariant, String nodeName) {
        try {
            verifier.verify(plan, PlanStage.REWRITTEN, PASS);
            Assert.fail("expected " + invariant);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), invariant);
            TestUtils.assertContains(e.getMessage(), " at " + nodeName + " position ");
            TestUtils.assertContains(e.getMessage(), "after " + PASS);
        }
    }

    private void assertFails(LogicalPlan plan, String invariant, String nodeName, Runnable change, Runnable restore) {
        change.run();
        assertFails(plan, invariant, nodeName);
        restore.run();
    }

    @FunctionalInterface
    private interface PlanChange<T> {
        void apply(T plan);
    }

    @FunctionalInterface
    private interface PlanFailure {
        void assertFails(LogicalPlan plan, String invariant, String nodeName);
    }
}
