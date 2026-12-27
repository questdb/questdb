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

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;

import static io.questdb.test.griffin.PlanShape.assertPlanned;

/**
 * Pins the order-sensitive operator decisions operator planning records on the plan, and the factories the generator
 * builds from them.
 */
public class OrderOperatorPlanningTest extends AbstractCairoTest {
    private static final String FIXED_JOIN_ROWS = """
            ts\tk\tv
            1970-01-01T00:00:01.000000Z\t2\t5
            1970-01-01T00:00:01.000000Z\t2\t4
            1970-01-01T00:00:01.000000Z\t2\t3
            1970-01-01T00:00:01.000000Z\t2\t2
            1970-01-01T00:00:01.000000Z\t2\t1
            1970-01-01T00:00:02.000000Z\t1\t10
            1970-01-01T00:00:02.000000Z\t1\t9
            1970-01-01T00:00:02.000000Z\t1\t8
            1970-01-01T00:00:02.000000Z\t1\t7
            1970-01-01T00:00:02.000000Z\t1\t6
            1970-01-01T00:00:03.000000Z\t2\t5
            1970-01-01T00:00:03.000000Z\t2\t4
            1970-01-01T00:00:03.000000Z\t2\t3
            1970-01-01T00:00:03.000000Z\t2\t2
            1970-01-01T00:00:03.000000Z\t2\t1
            1970-01-01T00:00:04.000000Z\t1\t10
            1970-01-01T00:00:04.000000Z\t1\t9
            1970-01-01T00:00:04.000000Z\t1\t8
            1970-01-01T00:00:04.000000Z\t1\t7
            1970-01-01T00:00:04.000000Z\t1\t6
            """;
    private static final String RESORTED_JOIN_ROWS = """
            ts\tk\tv
            1970-01-01T00:00:01.000000Z\t2\t1
            1970-01-01T00:00:01.000000Z\t2\t2
            1970-01-01T00:00:01.000000Z\t2\t3
            1970-01-01T00:00:01.000000Z\t2\t4
            1970-01-01T00:00:01.000000Z\t2\t5
            1970-01-01T00:00:02.000000Z\t1\t6
            1970-01-01T00:00:02.000000Z\t1\t7
            1970-01-01T00:00:02.000000Z\t1\t8
            1970-01-01T00:00:02.000000Z\t1\t9
            1970-01-01T00:00:02.000000Z\t1\t10
            1970-01-01T00:00:03.000000Z\t2\t2
            1970-01-01T00:00:03.000000Z\t2\t3
            1970-01-01T00:00:03.000000Z\t2\t4
            1970-01-01T00:00:03.000000Z\t2\t5
            1970-01-01T00:00:03.000000Z\t2\t1
            1970-01-01T00:00:04.000000Z\t1\t6
            1970-01-01T00:00:04.000000Z\t1\t7
            1970-01-01T00:00:04.000000Z\t1\t8
            1970-01-01T00:00:04.000000Z\t1\t9
            1970-01-01T00:00:04.000000Z\t1\t10
            """;
    private static final String SWAPPABLE_JOIN = "SELECT a.ts, a.k, b.v FROM a JOIN b ON a.k = b.k";

    @Override
    @Before
    public void setUp() {
        // The tests pin the plans of the serial join factories, which the parallel hash join, on by
        // default, would replace; the AsyncHashJoin tests cover the parallel join.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "false");
        super.setUp();
    }

    @Test
    public void testCreateMatViewOverSwappableJoin() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            execute("""
                    CREATE MATERIALIZED VIEW mv WITH BASE a AS (
                        SELECT a.ts, sum(b.v) s FROM a JOIN b ON a.k = b.k SAMPLE BY 2s
                    )""");
            drainWalAndMatViewQueues();
            assertQuery("mv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts
                            1970-01-01T00:00:00.000000Z\t15
                            1970-01-01T00:00:02.000000Z\t55
                            1970-01-01T00:00:04.000000Z\t40
                            """);
            execute("INSERT INTO a VALUES ('1970-01-01T00:00:05.000000Z', 2)");
            drainWalAndMatViewQueues();
            assertQuery("mv")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts
                            1970-01-01T00:00:00.000000Z\t15
                            1970-01-01T00:00:02.000000Z\t55
                            1970-01-01T00:00:04.000000Z\t55
                            """);
        });
    }

    @Test
    public void testCreateTableAsKeyedAggregateOverSwappableJoin() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            final String sql = "SELECT k, count() FROM (" + SWAPPABLE_JOIN + ") GROUP BY k";
            sqlExecutionContext.pushTimestampRequiredFlag(true);
            try {
                // A GROUP BY whose functions do not depend on the order of its input reads no order of the join, which
                // lets the smaller input drive it; one whose functions do fixes the master.
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                        join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
                assertPlanned(engine, sqlExecutionContext, "SELECT k, first(v) FROM (" + SWAPPABLE_JOIN + ") GROUP BY k", JoinPlan.class,
                        join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
                // The GROUP BY fused into the join builds its own hash table and computes only aggregates whose result
                // does not depend on the order of rows, and its output designates no timestamp, so nothing reads the
                // order of the join, which lets the smaller input drive it.
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
                assertPlanned(engine, sqlExecutionContext, sql, AggregatePlan.class,
                        aggregate -> Assert.assertEquals(AggregatePlan.Algorithm.HASH_JOIN, aggregate.getAlgorithm()));
                assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                        join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            } finally {
                sqlExecutionContext.popTimestampRequiredFlag();
            }
            execute("CREATE TABLE c AS (" + sql + ")");
            assertQuery("SELECT * FROM c ORDER BY k")
                    .expectSize()
                    .returns("""
                            k\tcount
                            1\t10
                            2\t10
                            """);
        });
    }

    @Test
    public void testCreateTableAsProjectionWithoutTimestampOverSwappableJoin() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            final String sql = "SELECT k, v FROM (" + SWAPPABLE_JOIN + ")";
            sqlExecutionContext.pushTimestampRequiredFlag(true);
            try {
                assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                        join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            } finally {
                sqlExecutionContext.popTimestampRequiredFlag();
            }
            execute("CREATE TABLE c AS (" + sql + ")");
            assertQuery("c")
                    .expectSize()
                    .returns("""
                            k\tv
                            2\t1
                            2\t1
                            2\t2
                            2\t2
                            2\t3
                            2\t3
                            2\t4
                            2\t4
                            2\t5
                            2\t5
                            1\t6
                            1\t6
                            1\t7
                            1\t7
                            1\t8
                            1\t8
                            1\t9
                            1\t9
                            1\t10
                            1\t10
                            """);
        });
    }

    @Test
    public void testCreateTableAsSwappableJoinInheritsTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            execute("CREATE TABLE c AS (" + SWAPPABLE_JOIN + ")");
            assertQuery("c")
                    .timestamp("ts")
                    .expectSize()
                    .returns(FIXED_JOIN_ROWS);
        });
    }

    @Test
    public void testCreateTableAsSwappableJoinWithTimestampClause() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            execute("CREATE TABLE c AS (" + SWAPPABLE_JOIN + ") TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("c")
                    .timestamp("ts")
                    .expectSize()
                    .returns(RESORTED_JOIN_ROWS);
        });
    }

    @Test
    public void testDeclaredTimestampProvesNoOrder() throws Exception {
        assertMemoryLeak(() -> {
            createDeclaredTable();
            final String declared = "((SELECT * FROM d WHERE v < 5) TIMESTAMP(k))";
            final String ordered = """
                    k\tv
                    2024-01-01T00:00:00.000000Z\t2
                    2024-01-02T00:00:00.000000Z\t4
                    2024-01-03T00:00:00.000000Z\t1
                    2024-01-04T00:00:00.000000Z\t3
                    """;
            assertQuery("SELECT k, v FROM " + declared + " ORDER BY k")
                    .noLeakCheck()
                    .timestamp("k")
                    .withPlanContaining("keys: [k]")
                    .returns(ordered);
            assertQuery("""
                    SELECT * FROM (
                        SELECT k, v FROM ((SELECT * FROM d WHERE v IN (1, 2)) TIMESTAMP(k))
                        UNION ALL
                        SELECT k, v FROM ((SELECT * FROM d WHERE v IN (3, 4)) TIMESTAMP(k))
                    ) ORDER BY k
                    """)
                    .noLeakCheck()
                    .timestamp("k")
                    .withPlanNotContaining("Merge")
                    .returns(ordered);
            assertQuery("SELECT k, sum(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM " + declared + " ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("k")
                    .returns("""
                            k\ts
                            2024-01-01T00:00:00.000000Z\t2.0
                            2024-01-02T00:00:00.000000Z\t6.0
                            2024-01-03T00:00:00.000000Z\t5.0
                            2024-01-04T00:00:00.000000Z\t4.0
                            """);
            final String latest = "SELECT sym, v, k FROM ((SELECT * FROM d) TIMESTAMP(k)) LATEST ON k PARTITION BY sym";
            assertPlanned(engine, sqlExecutionContext, latest, LatestByPlan.class,
                    latestBy -> Assert.assertEquals(LatestByPlan.Algorithm.LIGHT, latestBy.getAlgorithm()));
            assertQuery("SELECT * FROM (" + latest + ") ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tv\tk
                            a\t3\t2024-01-04T00:00:00.000000Z
                            b\t4\t2024-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT * FROM (SELECT k, count() c FROM (SELECT * FROM ((SELECT * FROM d) TIMESTAMP(k)) ORDER BY k LIMIT 100) GROUP BY k) ORDER BY k")
                    .noLeakCheck()
                    .timestamp("k")
                    .noRandomAccess()
                    .withPlanContaining("Stream Group By", "Top K lo: 100")
                    .returns("""
                            k\tc
                            2024-01-01T00:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t1
                            2024-01-04T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testDistinctTimeSeriesRequiresProvenOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dt (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO dt VALUES ('1970-01-01T00:00:01.000000Z', 1), ('1970-01-01T00:00:02.000000Z', 2), ('1970-01-01T00:00:03.000000Z', 3)");
            final String declared = "SELECT DISTINCT ts, v, max(v) OVER () m FROM ((SELECT ts, v FROM dt UNION ALL SELECT ts, v FROM dt) TIMESTAMP(ts))";
            assertPlanned(engine, sqlExecutionContext, declared, DistinctPlan.class,
                    distinct -> Assert.assertEquals(DistinctPlan.Algorithm.HASH, distinct.getAlgorithm()));
            assertQuery(declared)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tv\tm
                            1970-01-01T00:00:01.000000Z\t1\t3
                            1970-01-01T00:00:02.000000Z\t2\t3
                            1970-01-01T00:00:03.000000Z\t3\t3
                            """);
            assertPlanned(engine, sqlExecutionContext, "SELECT DISTINCT ts, v, max(v) OVER () m FROM dt", DistinctPlan.class,
                    distinct -> Assert.assertEquals(DistinctPlan.Algorithm.TIME_SERIES, distinct.getAlgorithm()));

            createSwappableJoinTables();
            final String join = "SELECT DISTINCT a.ts, a.k, sum(b.v) OVER (PARTITION BY a.k) s FROM a JOIN b ON a.k = b.k";
            assertPlanned(engine, sqlExecutionContext, join, DistinctPlan.class,
                    distinct -> Assert.assertEquals(DistinctPlan.Algorithm.TIME_SERIES, distinct.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, join, JoinPlan.class,
                    plan -> Assert.assertEquals(BuildSide.FIXED_MASTER, plan.getOrderedInputs().getQuick(1).getBuildSide()));
            assertQuery(join)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\ts
                            1970-01-01T00:00:01.000000Z\t2\t30.0
                            1970-01-01T00:00:02.000000Z\t1\t80.0
                            1970-01-01T00:00:03.000000Z\t2\t30.0
                            1970-01-01T00:00:04.000000Z\t1\t80.0
                            """);
        });
    }

    @Test
    public void testFillAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createSampledTable();
            final String sampleByRows = "SELECT ts, sym, first(i) f FROM a SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION";
            final String streamed = "SELECT ts, sym, first(i) f FROM a SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR";
            final String sorted = "SELECT a1.ts, a1.sym, first(a1.i) f FROM a a1 ASOF JOIN a a2 SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR";
            final String indexed = "SELECT ts, sym, first(i) f FROM a WHERE sym = 'S' SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION";
            assertPlanned(engine, sqlExecutionContext, sampleByRows, FillPlan.class, fill -> {
                Assert.assertEquals(FillPlan.Algorithm.SAMPLE_BY_ROWS, fill.getAlgorithm());
                Assert.assertNull(fill.getSortAlgorithm());
            });
            assertPlanned(engine, sqlExecutionContext, streamed, FillPlan.class, fill -> {
                Assert.assertEquals(FillPlan.Algorithm.INPUT_ORDER, fill.getAlgorithm());
                Assert.assertNull(fill.getSortAlgorithm());
            });
            assertPlanned(engine, sqlExecutionContext, sorted, FillPlan.class, fill -> {
                Assert.assertEquals(FillPlan.Algorithm.SORTED, fill.getAlgorithm());
                Assert.assertEquals(SortPlan.Algorithm.LIGHT, fill.getSortAlgorithm());
            });
            assertPlanned(engine, sqlExecutionContext, indexed, FillPlan.class, fill -> Assert.assertEquals(FillPlan.Algorithm.SAMPLE_BY_ROWS, fill.getAlgorithm()));
            final String prevRows = """
                    ts\tsym\tf
                    2024-01-01T00:00:00.000000Z\tS\t1
                    2024-01-01T00:00:00.000000Z\tT\t2
                    2024-01-01T01:00:00.000000Z\tS\t1
                    2024-01-01T01:00:00.000000Z\tT\t2
                    2024-01-01T02:00:00.000000Z\tS\t3
                    2024-01-01T02:00:00.000000Z\tT\t2
                    """;
            assertQuery(sampleByRows)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Sample By Fill
                              stride: '1h'
                              fill: prev
                                Sample By
                                  keys: [ts,sym]
                                  values: [first(i)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                            """)
                    .returns(prevRows);
            assertQuery(streamed).assertsPlan("""
                    Sample By Fill
                      stride: '1h'
                      fill: prev
                      cached: true
                        Async Stream Group By workers: 1
                          segmentKey: timestamp_floor_utc('1h',ts)
                          keys: [ts,sym]
                          keyFunctions: [timestamp_floor_utc('1h',ts)]
                          values: [first(i)]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: a
                    """);
            assertQuery("SELECT * FROM (" + streamed + ") ORDER BY ts, sym")
                    .timestamp("ts")
                    .returns(prevRows);
            assertQuery("SELECT * FROM (" + sorted + ") ORDER BY ts, sym")
                    .timestamp("ts")
                    .withPlanContaining("Encode sort light")
                    .returns(prevRows);
            assertQuery(indexed)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Sample By Fill
                              stride: '1h'
                              fill: null
                                Sample By
                                  keys: [ts,sym]
                                  values: [first(i)]
                                    DeferredSingleSymbolFilterPageFrame
                                        Index forward scan on: sym deferred: true
                                          filter: sym='S'
                                        Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tsym\tf
                            2024-01-01T00:00:00.000000Z\tS\t1
                            2024-01-01T01:00:00.000000Z\tS\tnull
                            2024-01-01T02:00:00.000000Z\tS\t3
                            """);
        });
    }

    @Test
    public void testLimitWithRuntimeBoundFixesStreamedJoinSteps() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                bindVariableService.setLong(0, 2);
                // the master cannot tell its size and may hold more rows than t, so execution picks the input to hash
                final String join = "SELECT u.y, t.x FROM (SELECT * FROM u WHERE y > 10 LIMIT 100) u JOIN t ON u.x = t.x";
                assertStepBuildSide(join + " LIMIT -2", false, BuildSide.SMALLER);
                assertStepBuildSide(join + " LIMIT 1, 3", false, BuildSide.SMALLER);
                assertStepBuildSide(join + " LIMIT $1", false, BuildSide.FIXED_MASTER);
                assertStepBuildSide(join + " LIMIT 1, $1", false, BuildSide.FIXED_MASTER);
                assertStepBuildSide("SELECT * FROM (" + join + ") WHERE y > 11 LIMIT $1", false, BuildSide.FIXED_MASTER);
                // the outer join hashes its master and streams the slave, whose join the hint reaches
                final String outer = "SELECT a.x, s.y, s.r FROM t a JOIN (SELECT x, y, pg_catalog.pg_class() r FROM (" + join + ")) s ON a.x = s.x";
                assertStepBuildSide(outer + " LIMIT -2", true, BuildSide.SMALLER);
                assertStepBuildSide(outer + " LIMIT $1", true, BuildSide.FIXED_MASTER);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testHashJoinOfCursorColumnSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT a.x, s.x sx, s.r FROM t a JOIN (SELECT x, pg_catalog.pg_class() r FROM t) s ON a.x = s.x";
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                Assert.assertEquals(BuildSide.MASTER, step.getBuildSide());
            });
            final long classCount = rowCount("SELECT * FROM pg_catalog.pg_class()");
            Assert.assertTrue(classCount > 0);
            final StringBuilder expected = new StringBuilder("x\tsx\tr\n");
            for (int x = 1; x <= 4; x++) {
                for (long i = 0; i < classCount; i++) {
                    expected.append(x).append('\t').append(x).append("\t\n");
                }
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected.toString());
            assertCursorColumnJoinRejected("SELECT a.x, s.x sx, s.r FROM t a LEFT JOIN (SELECT x, pg_catalog.pg_class() r FROM t) s ON a.x = s.x");
            assertCursorColumnJoinRejected("SELECT a.x, s.x sx, s.r FROM (SELECT x FROM t UNION ALL SELECT x FROM t) a JOIN (SELECT x, pg_catalog.pg_class() r FROM t) s ON a.x = s.x");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try {
                    compiler.compile(sql, sqlExecutionContext);
                    Assert.fail("full-fat join copies a RECORD column");
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("pg_catalog"), e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot join rows with a RECORD column [column=r]");
                }
            }
        });
    }

    @Test
    public void testFillSortStrategy() throws Exception {
        assertMemoryLeak(() -> {
            createSampledTable();
            final String sorted = "SELECT a1.ts, a1.sym, first(a1.i) f FROM a a1 ASOF JOIN a a2 SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR";
            final String[] strategies = {"light_encoded", "full_encoded", "light_recordchain", "full_recordchain"};
            final SortPlan.Algorithm[] algorithms = {SortPlan.Algorithm.LIGHT, SortPlan.Algorithm.MATERIALIZED, SortPlan.Algorithm.LIGHT, SortPlan.Algorithm.MATERIALIZED};
            final String[] sorts = {"Encode sort light\n", "Encode sort\n", "Sort light\n", "Sort\n"};
            for (int i = 0; i < strategies.length; i++) {
                setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_FILL_SORT_STRATEGY, strategies[i]);
                final SortPlan.Algorithm algorithm = algorithms[i];
                assertPlanned(engine, sqlExecutionContext, sorted, FillPlan.class, fill -> {
                    Assert.assertEquals(FillPlan.Algorithm.SORTED, fill.getAlgorithm());
                    Assert.assertEquals(algorithm, fill.getSortAlgorithm());
                });
                assertQuery(sorted).noLeakCheck().assertsPlanContaining(sorts[i]);
                assertQuery("SELECT * FROM (" + sorted + ") ORDER BY ts, sym")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tsym\tf
                                2024-01-01T00:00:00.000000Z\tS\t1
                                2024-01-01T00:00:00.000000Z\tT\t2
                                2024-01-01T01:00:00.000000Z\tS\t1
                                2024-01-01T01:00:00.000000Z\tT\t2
                                2024-01-01T02:00:00.000000Z\tS\t3
                                2024-01-01T02:00:00.000000Z\tT\t2
                                """);
            }
        });
    }

    @Test
    public void testHashJoinOfEmptiedCursorColumnSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT a.x, s.x sx, s.r FROM t a LEFT JOIN (SELECT x, pg_catalog.pg_class() r FROM t) s ON a.x = s.x AND false";
            final String expected = """
                    x\tsx\tr
                    1\tnull\t
                    2\tnull\t
                    3\tnull\t
                    4\tnull\t
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(isFullFat);
                    try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        final JoinInput step = PlanShape.find(compiler.getPlanForTesting(), JoinPlan.class).getOrderedInputs().getQuick(1);
                        Assert.assertTrue(PlanToFactoryRules.isSlaveEmptied(step));
                        Assert.assertEquals(isFullFat ? JoinInput.Algorithm.HASH : JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                    }
                }
                assertQuery(sql).noLeakCheck().noRandomAccess().fullFatJoins(isFullFat).returns(expected);
            }
        });
    }

    @Test
    public void testHashJoinOfCursorColumnSlaveCopiesStreamMasterInBatches() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT a.ts, a.c, s.x, s.r FROM (SELECT ts, count() c FROM t GROUP BY ts) a JOIN (SELECT ts, x, pg_catalog.pg_class() r FROM t) s ON a.ts = s.ts";
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                Assert.assertEquals(BuildSide.MASTER, step.getBuildSide());
                final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
                Assert.assertTrue(((AggregatePlan) LogicalPlans.skipProjects(master)).getStreamKeyIndex() >= 0);
                Assert.assertEquals(RowCopy.RANDOM_ACCESS_IN_BATCHES, master.getOutputCopy());
            });
            final long classCount = rowCount("SELECT * FROM pg_catalog.pg_class()");
            final String[] timestamps = {"2024-01-01T00:00:00.000000Z", "2024-01-01T01:00:00.000000Z", "2024-01-01T02:00:00.000000Z", "2024-01-02T00:00:00.000000Z"};
            final StringBuilder expected = new StringBuilder("ts\tc\tx\tr\n");
            for (int x = 1; x <= 4; x++) {
                for (long i = 0; i < classCount; i++) {
                    expected.append(timestamps[x - 1]).append("\t1\t").append(x).append("\t\n");
                }
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .returns(expected.toString());
        });
    }

    @Test
    public void testTemporalJoinOfCursorColumnSlaveRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String joinType : new String[]{"ASOF", "LT"}) {
                for (String on : new String[]{"", " ON (x)"}) {
                    for (String slave : new String[]{"(SELECT ts, x, pg_catalog.pg_class() r FROM t)", "((SELECT ts, x, pg_catalog.pg_class() r FROM t) TIMESTAMP(ts))"}) {
                        final String sql = "SELECT * FROM t a " + joinType + " JOIN " + slave + " b" + on;
                        assertCursorColumnJoinRejected(sql);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            compiler.setFullFatJoins(true);
                            try {
                                compiler.compile(sql, sqlExecutionContext);
                                Assert.fail("full-fat temporal join copies a RECORD column");
                            } catch (SqlException e) {
                                Assert.assertEquals(sql.indexOf("pg_catalog"), e.getPosition());
                                TestUtils.assertContains(e.getFlyweightMessage(), "cannot join rows with a RECORD column [column=r]");
                            }
                        }
                    }
                }
            }
            final String masterRecord = "SELECT a.x, a.r, b.x bx FROM (SELECT ts, x, pg_catalog.pg_class() r FROM t) a ASOF JOIN t b";
            assertPlanned(engine, sqlExecutionContext, masterRecord, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            final long classCount = rowCount("SELECT * FROM pg_catalog.pg_class()");
            final StringBuilder expected = new StringBuilder("x\tr\tbx\n");
            for (int x = 1; x <= 4; x++) {
                for (long i = 0; i < classCount; i++) {
                    expected.append(x).append("\t\t").append(x).append('\n');
                }
            }
            assertQuery(masterRecord)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected.toString());
        });
    }

    @Test
    public void testJoinOfEmptyCursorColumnSlaveCopiesNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String slave = "(SELECT ts, x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t)";
            final String inner = "SELECT a.x, s.x sx, s.r FROM t a JOIN " + slave + " s ON a.x = s.x";
            final String left = "SELECT a.x, s.x sx, s.r FROM t a LEFT JOIN " + slave + " s ON a.x = s.x";
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String sql : new String[]{inner, left}) {
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                            final JoinInput step = PlanShape.find(compiler.getPlanForTesting(), JoinPlan.class).getOrderedInputs().getQuick(1);
                            Assert.assertTrue(PhysicalProperties.isKnownEmpty(step.getInput()));
                            Assert.assertEquals(JoinInput.Algorithm.HASH, step.getAlgorithm());
                        }
                    }
                }
                assertQuery(inner).noLeakCheck().noRandomAccess().fullFatJoins(isFullFat).returns("x\tsx\tr\n");
                assertQuery(left)
                        .noLeakCheck()
                        .noRandomAccess()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                x\tsx\tr
                                1\tnull\t
                                2\tnull\t
                                3\tnull\t
                                4\tnull\t
                                """);
            }
            final String asOf = "SELECT a.x, b.x bx, b.r FROM t a ASOF JOIN " + slave + " b";
            assertPlanned(engine, sqlExecutionContext, asOf, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertQuery(asOf)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tbx\tr
                            1\tnull\t
                            2\tnull\t
                            3\tnull\t
                            4\tnull\t
                            """);
            assertQuery(asOf)
                    .noLeakCheck()
                    .fullFatJoins()
                    .fails(asOf.indexOf("ASOF"), "right side column 'r' is of unsupported type");
            final String keyed = "SELECT a.x, b.x bx, b.r FROM (SELECT ts, x, x::varchar v FROM t) a ASOF JOIN "
                    + "(SELECT ts, x, x::varchar v, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t) b ON (v)";
            assertPlanned(engine, sqlExecutionContext, keyed, JoinPlan.class, join -> {
                final JoinInput step = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(step.getInput().getOutput().getColumnIndexQuiet("r"), PlanToFactoryRules.fullFatTemporalRejectedColumn(step));
                Assert.assertEquals(JoinInput.Algorithm.TEMPORAL, step.getAlgorithm());
            });
            assertQuery(keyed)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tbx\tr
                            1\tnull\t
                            2\tnull\t
                            3\tnull\t
                            4\tnull\t
                            """);
        });
    }

    @Test
    public void testInsertAsSelectSwappableJoin() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            execute("CREATE TABLE c (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO c " + SWAPPABLE_JOIN);
            assertQuery("c")
                    .timestamp("ts")
                    .expectSize()
                    .returns(RESORTED_JOIN_ROWS);
        });
    }

    @Test
    public void testLateralSourceReadRecordColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String source = "(SELECT x, pg_catalog.pg_class() r FROM t) o JOIN LATERAL (SELECT count() c FROM u WHERE u.x > o.x) l";
            assertQuery("SELECT DISTINCT o.x, l.c FROM " + source + " ORDER BY o.x")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("source: o\n")
                    .returns("""
                            x\tc
                            1\t9
                            2\t6
                            3\t3
                            4\t0
                            """);
            // no copy holds the RECORD column r, so the domain of l builds o again, which yields the same x each time;
            // each row of t pairs with every row of pg_class, and 9, 6, 3 and 0 rows of u exceed x = 1, 2, 3 and 4
            final long classCount;
            try (
                    RecordCursorFactory factory = select("SELECT count() FROM pg_catalog.pg_class()", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                classCount = cursor.getRecord().getLong(0);
            }
            final int[] counts = {9, 6, 3, 0};
            final StringBuilder expected = new StringBuilder("x\tr\tc\n");
            for (int x = 1; x <= counts.length; x++) {
                for (long i = 0; i < classCount; i++) {
                    expected.append(x).append("\t\t").append(counts[x - 1]).append('\n');
                }
            }
            assertQuery("SELECT o.x, o.r, l.c FROM " + source)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("RecordAsAField")
                    .returns(expected.toString());
            // the domain of l0 shares the rows of the GROUP BY g, or of a copy of the rows of g, which the random call
            // keeps from being computed again, so the generator builds o only once; no copy of its rows holds r, so the
            // domain of l copies the plan of o, and l0 counts the same rows of u as l; o keeps the order of g
            final String lateral = " CROSS JOIN LATERAL (SELECT count() c FROM u WHERE u.x > g.x) l0) o JOIN LATERAL (SELECT count() c FROM u WHERE u.x > o.x) l";
            for (String g : new String[]{"(SELECT x, count() n FROM t GROUP BY x)", "(SELECT x + rnd_int(0, 1, 0) * 0 x FROM t)"}) {
                final StringBuilder nestedExpected = new StringBuilder("x\tr\tc0\tc\n");
                try (
                        RecordCursorFactory factory = select("SELECT x FROM " + g, sqlExecutionContext);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    while (cursor.hasNext()) {
                        final long x = cursor.getRecord().getLong(0);
                        for (long i = 0; i < classCount; i++) {
                            nestedExpected.append(x).append("\t\t").append(counts[(int) x - 1]).append('\t').append(counts[(int) x - 1]).append('\n');
                        }
                    }
                }
                assertQuery("SELECT o.x, o.r, o.c0, l.c FROM (SELECT g.x, pg_catalog.pg_class() r, l0.c c0 FROM " + g + " g" + lateral)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("RecordAsAField")
                        .returns(nestedExpected.toString());
            }
        });
    }

    @Test
    public void testLatestByAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String ascending = "SELECT * FROM (SELECT * FROM t WHERE x > 0) LATEST ON ts PARTITION BY x";
            assertPlanned(engine, sqlExecutionContext, ascending, LatestByPlan.class, latest -> Assert.assertEquals(LatestByPlan.Algorithm.ASCENDING_LIGHT, latest.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, "SELECT * FROM (SELECT * FROM t ORDER BY ts DESC) LATEST ON ts PARTITION BY x", LatestByPlan.class,
                    latest -> Assert.assertEquals(LatestByPlan.Algorithm.LIGHT, latest.getAlgorithm()));
            assertQuery(ascending)
                    .expectSize()
                    .withPlan("""
                            LatestBy light order_by_timestamp: true
                                Async JIT Filter workers: 1
                                  filter: 0<x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t4
                            """);
        });
    }

    @Test
    public void testLatestByOverSwappableJoinKeepsJoinMasterOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 3, 'a'),
                        ('2024-01-01T01:00:00.000000Z', 2, 'b'),
                        ('2024-01-01T02:00:00.000000Z', 1, 'c'),
                        ('2024-01-01T03:00:00.000000Z', 4, 'd'),
                        ('2024-01-01T04:00:00.000000Z', 5, 'e')
                    """);
            final String latest = """
                    SELECT * FROM (
                        (SELECT l.x, t.ts, t.s FROM long_sequence(3) l JOIN t ON t.k = l.x) TIMESTAMP(ts)
                        LATEST ON ts PARTITION BY s
                    )""";
            assertPlanned(engine, sqlExecutionContext, latest, LatestByPlan.class,
                    latestBy -> Assert.assertEquals(LatestByPlan.Algorithm.MATERIALIZED, latestBy.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, latest, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            assertPlanned(engine, sqlExecutionContext, latest + " ORDER BY x", JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            assertQuery(latest + " ORDER BY x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("Sort")
                    .returns("""
                            x\tts\ts
                            1\t2024-01-01T02:00:00.000000Z\tc
                            2\t2024-01-01T01:00:00.000000Z\tb
                            3\t2024-01-01T00:00:00.000000Z\ta
                            """);
        });
    }

    @Test
    public void testLightHashJoinCopiesStreamUnderUncopyableColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT a.x, s.s, s.c FROM t a JOIN (SELECT ts, sum(x) s, current_schemas(true) c FROM t GROUP BY ts) s ON a.ts = s.ts";
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertQuery("SELECT a.x, s.s FROM t a JOIN (SELECT ts, sum(x) s FROM t GROUP BY ts) s ON a.ts = s.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ts
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: s.ts=a.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                    Hash
                                        VirtualRecord
                                          functions: [ts,s,current_schemas()]
                                            Materialize
                                                Async Stream Group By workers: 1
                                                  keys: [ts]
                                                  values: [sum(x)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                            """)
                    .returns("""
                            x\ts\tc
                            1\t1\t{public}
                            2\t2\t{public}
                            3\t3\t{public}
                            4\t4\t{public}
                            """);
        });
    }

    @Test
    public void testLightHashJoinMasterSide() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String unordered = "SELECT a.x, b.y FROM t a JOIN u b ON a.x = b.x";
            final String ordered = unordered + " ORDER BY a.ts";
            assertPlanned(engine, sqlExecutionContext, unordered, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            assertPlanned(engine, sqlExecutionContext, ordered, JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            // The smaller master drives the hash join from its slave unless a consumer reads the master's order.
            assertQuery(unordered)
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: u
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .returns("""
                            x\ty
                            2\t1
                            3\t2
                            4\t3
                            1\t4
                            2\t5
                            3\t6
                            4\t7
                            1\t8
                            2\t9
                            3\t10
                            4\t11
                            1\t12
                            """);
            assertQuery(ordered)
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.x=a.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: u
                            """)
                    .returns("""
                            x\ty
                            1\t12
                            1\t8
                            1\t4
                            2\t9
                            2\t5
                            2\t1
                            3\t10
                            3\t6
                            3\t2
                            4\t11
                            4\t7
                            4\t3
                            """);
        });
    }

    @Test
    public void testLightHashJoinMasterSideUnderConstantFalseFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String empty = "SELECT a.ts, a.x FROM t a JOIN u b ON a.x = b.x AND false";
            assertPlanned(engine, sqlExecutionContext, empty, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            // The constant-false step emits no rows, yet its empty factory designates the timestamp the side keeps.
            assertPlanned(engine, sqlExecutionContext, "SELECT ts, count() FROM (" + empty + ") SAMPLE BY 1d ALIGN TO FIRST OBSERVATION", JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            assertPlanned(engine, sqlExecutionContext, "SELECT a.ts, count() FROM t a JOIN u b ON a.x = b.x WHERE false SAMPLE BY 1d ALIGN TO FIRST OBSERVATION", JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
        });
    }

    @Test
    public void testLimitApplication() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT * FROM t WHERE x > 1 LIMIT 2";
            assertPlanned(engine, sqlExecutionContext, sql, LimitPlan.class, limit -> Assert.assertEquals(LimitPlan.Application.INPUT, limit.getApplication()));
            assertPlanned(engine, sqlExecutionContext, "SELECT * FROM t LIMIT 2", LimitPlan.class, limit -> Assert.assertEquals(LimitPlan.Application.OPERATOR, limit.getApplication()));
            assertQuery(sql)
                    .timestamp("ts")
                    .withPlan("""
                            Async JIT Filter workers: 1
                              limit: 2
                              filter: 1<x
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testLimitedFullSortLeavesJoinMasterFree() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
        assertMemoryLeak(() -> {
            createTables();
            // Without encoded sorts the LIMIT over a join sorts every row, so nothing reads the timestamp order the
            // first key would give, and the smaller input drives the join.
            final String sql = "SELECT a.ts, a.x, b.y FROM t a JOIN u b ON a.x = b.x ORDER BY a.ts, b.y LIMIT 3";
            assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class,
                    sort -> Assert.assertEquals(SortPlan.Algorithm.MATERIALIZED, sort.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            assertQuery(sql)
                    .timestamp("ts")
                    .returns("""
                            ts\tx\ty
                            2024-01-01T00:00:00.000000Z\t1\t4
                            2024-01-01T00:00:00.000000Z\t1\t8
                            2024-01-01T00:00:00.000000Z\t1\t12
                            """);
        });
    }

    @Test
    public void testMarkoutJoinAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::TIMESTAMP), (2, 1::TIMESTAMP)");
            final String sql = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.MARKOUT, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class, sort -> Assert.assertEquals(SortPlan.Algorithm.INPUT_ORDER, sort.getAlgorithm()));
            assertQuery(sql)
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [orders.id,orders.order_ts+offsets.usec_offs]
                                Markout Horizon Join timestampColumn: 1 offsetColumn: 0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: orders
                                    VirtualRecord
                                      functions: [1000000*x-1]
                                        long_sequence count: 2
                            """)
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.000001Z
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:01.000001Z
                            """);
        });
    }

    @Test
    public void testMarkoutJoinDeclinesDescendingMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::TIMESTAMP), (2, 1::TIMESTAMP), (3, 2::TIMESTAMP)");
            final String sql = """
                    SELECT /*+ markout_horizon(o offsets) */ id, order_ts + usec_offs AS ts
                    FROM (SELECT * FROM orders ORDER BY order_ts DESC LIMIT 2) o CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [ts]
                                VirtualRecord
                                  functions: [o.id,o.order_ts+offsets.usec_offs]
                                    Cross Join
                                        Limit value: 2 skip-rows: 0 take-rows: 2
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: orders
                                        VirtualRecord
                                          functions: [1000000*x-1]
                                            long_sequence count: 2
                            """)
                    .returns("""
                            id\tts
                            2\t1970-01-01T00:00:00.000001Z
                            3\t1970-01-01T00:00:00.000002Z
                            2\t1970-01-01T00:00:01.000001Z
                            3\t1970-01-01T00:00:01.000002Z
                            """);
        });
    }

    @Test
    public void testMarkoutJoinKeepsMasterSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::TIMESTAMP, 5_000_000::TIMESTAMP), (2, 1::TIMESTAMP, 2_000_000::TIMESTAMP)");
            assertQuery("""
                    SELECT /*+ markout_horizon(o offsets) */ id, ts2 + usec_offs AS ts
                    FROM (SELECT * FROM orders ORDER BY ts2) o CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY ts2 + usec_offs
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [o.id,o.ts2+offsets.usec_offs]
                                Markout Horizon Join timestampColumn: 1 offsetColumn: 0
                                    Encode sort light
                                      keys: [ts2]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: orders
                                    VirtualRecord
                                      functions: [1000000*x-1]
                                        long_sequence count: 2
                            """)
                    .returns("""
                            id\tts
                            2\t1970-01-01T00:00:02.000000Z
                            2\t1970-01-01T00:00:03.000000Z
                            1\t1970-01-01T00:00:05.000000Z
                            1\t1970-01-01T00:00:06.000000Z
                            """);
        });
    }

    @Test
    public void testMarkoutJoinRequiresAscendingOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 10_000_000::TIMESTAMP), (2, 10_500_000::TIMESTAMP)");
            execute("CREATE TABLE offs (usec_offs LONG)");
            execute("INSERT INTO offs VALUES (-1_000_000), (-3_000_000), (-2_000_000)");
            final String horizonRows = """
                    id\tts
                    1\t1970-01-01T00:00:07.000000Z
                    2\t1970-01-01T00:00:07.500000Z
                    1\t1970-01-01T00:00:08.000000Z
                    2\t1970-01-01T00:00:08.500000Z
                    1\t1970-01-01T00:00:09.000000Z
                    2\t1970-01-01T00:00:09.500000Z
                    """;
            final String descending = """
                    WITH offsets AS (SELECT -1_000_000 * x AS usec_offs FROM long_sequence(3))
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertPlanned(engine, sqlExecutionContext, descending, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.NESTED_LOOP, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertQuery(descending)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("sort")
                    .returns(horizonRows);

            final String sorted = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT usec_offs FROM offs ORDER BY usec_offs) offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertPlanned(engine, sqlExecutionContext, sorted, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.MARKOUT, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertQuery(sorted)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Markout Horizon Join")
                    .returns(horizonRows);

            final String unordered = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offs offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertPlanned(engine, sqlExecutionContext, unordered, JoinPlan.class,
                    join -> Assert.assertEquals(JoinInput.Algorithm.NESTED_LOOP, join.getOrderedInputs().getQuick(1).getAlgorithm()));
            assertQuery(unordered)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("sort")
                    .returns(horizonRows);
        });
    }

    @Test
    public void testMarkoutJoinKeepsNoMasterOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::TIMESTAMP), (2, 500_000::TIMESTAMP), (3, 2_000_000::TIMESTAMP)");
            final String horizon = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts, order_ts + usec_offs ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertQuery("SELECT * FROM (" + horizon + ") ORDER BY order_ts LIMIT 2")
                    .noLeakCheck()
                    .timestamp("order_ts")
                    .expectSize()
                    .returns("""
                            id\torder_ts\tts
                            1\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:01.000000Z
                            """);
            assertQuery("SELECT * FROM (" + horizon + ") ORDER BY ts LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: 3 skip-rows: 0 take-rows: 3
                                SelectedRecord
                                    VirtualRecord
                                      functions: [orders.id,orders.order_ts,orders.order_ts+offsets.usec_offs]
                                        Markout Horizon Join timestampColumn: 1 offsetColumn: 0
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: orders
                                            VirtualRecord
                                              functions: [1000000*x-1]
                                                long_sequence count: 2
                            """)
                    .returns("""
                            id\torder_ts\tts
                            1\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.500000Z\t1970-01-01T00:00:00.500000Z
                            1\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testOrderPreservingProjectionDeliversOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT dateadd('d', 1, ts) d, x FROM t ORDER BY d")
                    .noLeakCheck()
                    .timestamp("d")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [dateadd('d',1,ts),x]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            d\tx
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-02T01:00:00.000000Z\t2
                            2024-01-02T02:00:00.000000Z\t3
                            2024-01-03T00:00:00.000000Z\t4
                            """);
            assertQuery("SELECT dateadd('d', 1, ts) d, x FROM t ORDER BY d DESC")
                    .noLeakCheck()
                    .timestampDesc("d")
                    .expectSize()
                    .withPlan("""
                            VirtualRecord
                              functions: [dateadd('d',1,ts),x]
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                            """)
                    .returns("""
                            d\tx
                            2024-01-03T00:00:00.000000Z\t4
                            2024-01-02T02:00:00.000000Z\t3
                            2024-01-02T01:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t1
                            """);
            assertQuery("SELECT dateadd('h', 1, b) shifted, c FROM (SELECT timestamp_floor('1d', ts) b, count() c FROM t) ORDER BY shifted")
                    .noLeakCheck()
                    .timestamp("shifted")
                    .noRandomAccess()
                    .withPlanContaining("Stream Group By")
                    .withPlanNotContaining("sort", "Sort")
                    .returns("""
                            shifted\tc
                            2024-01-01T01:00:00.000000Z\t3
                            2024-01-02T01:00:00.000000Z\t1
                            """);
            assertQuery("SELECT x, count() c FROM long_sequence(3) ORDER BY x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Stream Group By")
                    .withPlanNotContaining("sort", "Sort")
                    .returns("""
                            x\tc
                            1\t1
                            2\t1
                            3\t1
                            """);
            // LONG arithmetic wraps around at the bounds of the type, so no order passes through it.
            for (String arithmetic : new String[]{"x + 5", "5 + x", "x - 5", "x * 2", "2 * x", "1_000_000 * (x - 601)", "5 - x", "x * -2",
                    "-2 * x", "x * 0", "x * x", "x + x"}) {
                assertQuery("SELECT " + arithmetic + " y FROM long_sequence(3) ORDER BY y")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("keys: [y]")
                        .returns(longSequenceRows(arithmetic));
            }
            execute("CREATE TABLE n (v LONG)");
            execute("INSERT INTO n VALUES (3), (NULL), (1), (9_223_372_036_854_775_800), (9_223_372_036_854_775_805)");
            assertQuery("SELECT v + 10 w FROM (SELECT v FROM n ORDER BY v LIMIT 10) ORDER BY w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("keys: [v]")
                    .withPlanContaining("keys: [w]")
                    .returns("""
                            w
                            null
                            -9223372036854775806
                            -9223372036854775801
                            11
                            13
                            """);
            assertQuery("SELECT v * -1 w FROM (SELECT v FROM n ORDER BY v LIMIT 10) ORDER BY w DESC")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("keys: [w desc]")
                    .returns("""
                            w
                            -1
                            -3
                            -9223372036854775800
                            -9223372036854775805
                            null
                            """);
            assertQuery("SELECT coalesce(ts, ts) d, x FROM t ORDER BY d")
                    .noLeakCheck()
                    .timestamp("d")
                    .expectSize()
                    .withPlanContaining("sort")
                    .returns("""
                            d\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t4
                            """);
        });
    }

    @Test
    public void testOrderedSwappableJoinDeclaresTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            final String sql = SWAPPABLE_JOIN + " ORDER BY ts";
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            assertQuery(sql)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            """)
                    .returns(FIXED_JOIN_ROWS);
        });
    }

    @Test
    public void testRangeWindowKeepsSampleByOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT * FROM (
                        SELECT ts, sx, sum(sx) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) s
                        FROM (SELECT ts, sum(x) sx FROM t SAMPLE BY 1h)
                    ) ORDER BY sx DESC
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [sx desc]
                                Window
                                  functions: [sum(sx) over (range between 3600000000 preceding and current row)]
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [sum(x)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tsx\ts
                            2024-01-02T00:00:00.000000Z\t4\t4.0
                            2024-01-01T02:00:00.000000Z\t3\t5.0
                            2024-01-01T01:00:00.000000Z\t2\t3.0
                            2024-01-01T00:00:00.000000Z\t1\t1.0
                            """);
        });
    }

    @Test
    public void testReadAgainCopiesUnderUncopyableColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String buckets = "(SELECT ts, sum(x) s, current_schemas(true) c FROM t GROUP BY ts)";
            final String last = "SELECT * FROM (" + buckets + " LIMIT -1)";
            assertPlanned(engine, sqlExecutionContext, last, AggregatePlan.class, aggregate -> {
                Assert.assertTrue(aggregate.getStreamKeyIndex() >= 0);
                Assert.assertEquals(RowCopy.REPLAY, aggregate.getOutputCopy());
            });
            assertQuery(last)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .returns("""
                            ts\ts\tc
                            2024-01-02T00:00:00.000000Z\t4\t{public}
                            """);
            final String filtered = "SELECT * FROM (" + buckets + " WHERE s > 1 LIMIT -2)";
            assertPlanned(engine, sqlExecutionContext, filtered, FilterPlan.class,
                    filter -> Assert.assertEquals(RowCopy.REPLAY, filter.getOutputCopy()));
            assertQuery(filtered)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .returns("""
                            ts\ts\tc
                            2024-01-01T02:00:00.000000Z\t3\t{public}
                            2024-01-02T00:00:00.000000Z\t4\t{public}
                            """);
            final String rewound = "SELECT a.x, b.ts, b.c FROM long_sequence(2) a CROSS JOIN " + buckets + " b";
            assertPlanned(engine, sqlExecutionContext, rewound, AggregatePlan.class,
                    aggregate -> Assert.assertEquals(RowCopy.RANDOM_ACCESS, aggregate.getOutputCopy()));
            assertQuery(rewound)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .returns("""
                            x\tts\tc
                            1\t2024-01-01T00:00:00.000000Z\t{public}
                            1\t2024-01-01T01:00:00.000000Z\t{public}
                            1\t2024-01-01T02:00:00.000000Z\t{public}
                            1\t2024-01-02T00:00:00.000000Z\t{public}
                            2\t2024-01-01T00:00:00.000000Z\t{public}
                            2\t2024-01-01T01:00:00.000000Z\t{public}
                            2\t2024-01-01T02:00:00.000000Z\t{public}
                            2\t2024-01-02T00:00:00.000000Z\t{public}
                            """);
        });
    }

    @Test
    public void testReadAgainOfEmptyCursorColumnCopiesItsInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String last = "SELECT * FROM (SELECT s, r FROM (SELECT g.s, information_schema._pg_expandarray(ARRAY[1.0]) r FROM (SELECT ts, sum(x) s FROM t GROUP BY ts) g) LIMIT -1)";
            assertPlanned(engine, sqlExecutionContext, last, JoinPlan.class, join -> {
                Assert.assertTrue(PhysicalProperties.isKnownEmpty(join));
                // the LIMIT reads a copy of its input again, which the join under the column no copy holds gives
                Assert.assertEquals(RowCopy.REPLAY, join.getOutputCopy());
                Assert.assertNull(join.getOrderedInputs().getQuick(0).getInput().getOutputCopy());
            });
            assertQuery(last).noLeakCheck().noRandomAccess().withPlanContaining("Materialize").returns("s\tr\n");
            // a non-deterministic m stays the master the CROSS join reads once, so the join copies the rows of b and c,
            // which it reads again for every row of m
            final String cached = "SELECT m.ts, b.x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM (SELECT * FROM t WHERE rnd_int(1, 2, 0) > 0) m"
                    + " CROSS JOIN u b JOIN u c ON b.x = c.y";
            assertPlanned(engine, sqlExecutionContext, cached, JoinPlan.class, join -> {
                Assert.assertTrue(PhysicalProperties.isKnownEmpty(join));
                Assert.assertFalse(join.walkTopDown(plan -> plan instanceof JoinPlan && plan.getOutputCopy() == RowCopy.JOIN_CACHE ? TreeWalk.STOP : TreeWalk.CONTINUE));
            });
            assertQuery(cached).noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Materialize").returns("ts\tx\tr\n");
        });
    }

    @Test
    public void testResortDropsJoinMasterSort() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT * FROM (SELECT * FROM t ORDER BY x DESC) a LEFT JOIN u ON a.x = u.x ORDER BY a.ts DESC, u.y LIMIT 3")
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 3 partiallySorted: true
                              keys: [ts desc, y]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: u.x=a.x
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: u
                            """)
                    .returns("""
                            ts\tx\tx1\ty
                            2024-01-02T00:00:00.000000Z\t4\t4\t3
                            2024-01-02T00:00:00.000000Z\t4\t4\t7
                            2024-01-02T00:00:00.000000Z\t4\t4\t11
                            """);
        });
    }

    @Test
    public void testResortDropsDescendingTemporalJoinSort() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalJoinTables();
            final String distinctKeys = """
                    k
                    1
                    2
                    """;
            assertQuery("SELECT DISTINCT b.k FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(distinctKeys);
            assertQuery("SELECT DISTINCT b.k FROM a ASOF JOIN b ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(distinctKeys);
            final String groups = """
                    k\tsum
                    1\t40
                    2\t27
                    """;
            assertQuery("SELECT a.k, sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b GROUP BY a.k ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns(groups);
            assertQuery("SELECT a.k, sum(b.v) FROM a ASOF JOIN b GROUP BY a.k ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns(groups);
            final String descending = """
                    ts\tv
                    1970-01-01T00:00:04.000000Z\t7
                    1970-01-01T00:00:03.000000Z\t30
                    1970-01-01T00:00:02.000000Z\t20
                    1970-01-01T00:00:01.000000Z\t10
                    """;
            assertQuery("SELECT a.ts, b.v FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b ORDER BY a.ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(descending);
            assertQuery("SELECT a.ts, b.v FROM a ASOF JOIN b ORDER BY a.ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns(descending);
            final String ascending = """
                    ts\tv
                    1970-01-01T00:00:01.000000Z\t10
                    1970-01-01T00:00:02.000000Z\t20
                    1970-01-01T00:00:03.000000Z\t30
                    1970-01-01T00:00:04.000000Z\t7
                    """;
            assertQuery("SELECT a.ts, b.v FROM (SELECT * FROM a ORDER BY ts DESC) a LT JOIN (SELECT * FROM b ORDER BY ts DESC) b ORDER BY a.ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(ascending);
            assertQuery("SELECT a.ts, b.v FROM a LT JOIN b ORDER BY a.ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(ascending);

            final String left = "left side of time series join doesn't have ASC timestamp order";
            assertQuery("SELECT DISTINCT b.k FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b").noLeakCheck().fails(62, left);
            assertQuery("SELECT DISTINCT a.k, b.k FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b ORDER BY 1").noLeakCheck().fails(67, left);
            assertQuery("SELECT a.k, sum(b.v) s FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b GROUP BY a.k ORDER BY s").noLeakCheck().fails(65, left);
            assertQuery("SELECT * FROM (SELECT a.ts, b.v FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b LIMIT 2) ORDER BY ts").noLeakCheck().fails(74, left);
        });
    }

    @Test
    public void testResortDropsSampleBySort() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v AS (SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1h)");
            drainWalAndViewQueues();
            final String descendingStream = """
                    Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                        Async Stream Group By workers: 1
                          keys: [ts]
                          keyFunctions: [timestamp_floor_utc('1h',ts)]
                          values: [count(*),sum(x)]
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t
                    """;
            final String descendingRows = """
                    ts\tc\tsx
                    2024-01-02T00:00:00.000000Z\t1\t4
                    2024-01-01T02:00:00.000000Z\t1\t3
                    2024-01-01T01:00:00.000000Z\t1\t2
                    """;
            assertQuery("SELECT * FROM v ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan(descendingStream)
                    .returns(descendingRows);
            assertQuery("WITH s AS (SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1h) SELECT * FROM s ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan(descendingStream)
                    .returns(descendingRows);
            assertQuery("SELECT * FROM (SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1h) ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan(descendingStream)
                    .returns(descendingRows);
            assertQuery("SELECT * FROM v ORDER BY ts LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [count(*),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tc\tsx
                            2024-01-01T00:00:00.000000Z\t1\t1
                            2024-01-01T01:00:00.000000Z\t1\t2
                            2024-01-01T02:00:00.000000Z\t1\t3
                            """);
            assertQuery("SELECT * FROM v ORDER BY sx DESC")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [sx desc]
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [count(*),sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tc\tsx
                            2024-01-02T00:00:00.000000Z\t1\t4
                            2024-01-01T02:00:00.000000Z\t1\t3
                            2024-01-01T01:00:00.000000Z\t1\t2
                            2024-01-01T00:00:00.000000Z\t1\t1
                            """);
            assertQuery("SELECT * FROM (SELECT ts, count() c FROM t GROUP BY ts ORDER BY ts) ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  values: [count(*)]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .returns("""
                            ts\tc
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-01T02:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t1
                            """);
            assertQuery("SELECT v.ts, v.sx, u.y FROM v LEFT JOIN u ON v.sx = u.x ORDER BY v.ts DESC, u.y LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 3 partiallySorted: true
                              keys: [ts desc, y]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: u.x=v.sx
                                        Async Stream Group By workers: 1
                                          keys: [ts]
                                          keyFunctions: [timestamp_floor_utc('1h',ts)]
                                          values: [sum(x)]
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: u
                            """)
                    .returns("""
                            ts\tsx\ty
                            2024-01-02T00:00:00.000000Z\t4\t3
                            2024-01-02T00:00:00.000000Z\t4\t7
                            2024-01-02T00:00:00.000000Z\t4\t11
                            """);
        });
    }

    @Test
    public void testResortKeepsTemporalJoinMasterSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('1970-01-01T00:00:01.000000Z', '1970-01-01T00:00:10.000000Z', 1),
                        ('1970-01-01T00:00:02.000000Z', '1970-01-01T00:00:05.000000Z', 2),
                        ('1970-01-01T00:00:03.000000Z', '1970-01-01T00:00:01.000000Z', 3)
                    """);
            execute("CREATE TABLE u (ts TIMESTAMP, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u VALUES
                        ('1970-01-01T00:00:00.500000Z', 10),
                        ('1970-01-01T00:00:04.000000Z', 20),
                        ('1970-01-01T00:00:08.000000Z', 30)
                    """);
            final String rows = """
                    x\ty
                    1\t30
                    2\t20
                    3\t10
                    """;
            assertQuery("SELECT a.x, u.y FROM (SELECT * FROM t ORDER BY ts2) a ASOF JOIN u ORDER BY a.x")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [x]
                                SelectedRecord
                                    AsOf Join Fast
                                        Encode sort light
                                          keys: [ts2]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: u
                            """)
                    .returns(rows);
            assertQuery("SELECT a.x, u.y FROM (SELECT * FROM t ORDER BY ts2) a LT JOIN u ORDER BY a.x")
                    .noLeakCheck()
                    .expectSize()
                    .returns(rows);
            assertQuery("SELECT a.x, u.y FROM (SELECT * FROM t ORDER BY ts2) a SPLICE JOIN u ORDER BY a.x, u.y")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            null\t10
                            1\t30
                            2\t20
                            2\t30
                            3\t10
                            3\t20
                            """);
            assertQuery("SELECT a.x, b.y, u.y FROM (SELECT * FROM t ORDER BY ts2) a LEFT JOIN u b ON a.x = b.y ASOF JOIN u ORDER BY a.x")
                    .noLeakCheck()
                    .returns("""
                            x\ty\ty1
                            1\tnull\t30
                            2\tnull\t20
                            3\tnull\t10
                            """);
            assertQuery("SELECT a.x, u.y FROM (SELECT * FROM t ORDER BY ts2) a ASOF JOIN u ORDER BY a.x DESC LIMIT 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty
                            3\t10
                            2\t20
                            """);
        });
    }

    @Test
    public void testSampleByAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createSampledTable();
            final String firstLast = "SELECT ts, sym, first(i) f, last(i) l FROM a WHERE sym = 'S' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String fillNone = "SELECT ts, sym, first(i) f FROM a SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String interpolate = "SELECT ts, first(i) f FROM a SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION";
            final String fillValue = "SELECT ts, first(i) f, last(i) l FROM a SAMPLE BY 1h FILL(LINEAR, 42) ALIGN TO FIRST OBSERVATION";
            assertPlanned(engine, sqlExecutionContext, firstLast, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.FIRST_LAST_INDEX, sample.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, fillNone, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.FILL_NONE, sample.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, interpolate, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.INTERPOLATE, sample.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, fillValue, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.FILL_VALUE, sample.getAlgorithm()));
            assertQuery(firstLast)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            SampleByFirstLast
                              keys: [ts, sym]
                              values: [first(i), last(i)]
                                DeferredSingleSymbolFilterPageFrame
                                    Index forward scan on: sym deferred: true
                                      filter: sym='S'
                                    Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tsym\tf\tl
                            2024-01-01T00:00:00.000000Z\tS\t1\t1
                            2024-01-01T02:00:00.000000Z\tS\t3\t3
                            """);
            assertQuery(fillNone)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Sample By
                              keys: [ts,sym]
                              values: [first(i)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tsym\tf
                            2024-01-01T00:00:00.000000Z\tS\t1
                            2024-01-01T00:00:00.000000Z\tT\t2
                            2024-01-01T02:00:00.000000Z\tS\t3
                            """);
            assertQuery(interpolate)
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Sample By
                              fill: linear
                              keys: [ts]
                              values: [first(i)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tf
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            """);
            assertQuery(fillValue)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Sample By
                              fill: value
                              values: [Interpolated(first(i)),last(i)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tf\tl
                            2024-01-01T00:00:00.000000Z\t1\t2
                            2024-01-01T01:00:00.000000Z\t2\t42
                            2024-01-01T02:00:00.000000Z\t3\t3
                            """);

            execute("CREATE TABLE p (sym SYMBOL INDEX, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO p VALUES ('S', 1, '1970-01-01T00:00:00.000000Z'), ('S', 3, '1970-01-01T02:00:00.000000Z'), ('S', 5, '1970-01-02T00:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            drainWalQueue();
            final String parquet = "SELECT ts, sym, first(i) f FROM p WHERE sym = 'S' SAMPLE BY 1d ALIGN TO FIRST OBSERVATION";
            assertPlanned(engine, sqlExecutionContext, parquet, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.FIRST_LAST_INDEX, sample.getAlgorithm()));
            execute("ALTER TABLE p ALTER COLUMN i TYPE LONG");
            drainWalQueue();
            assertPlanned(engine, sqlExecutionContext, parquet, SampleByPlan.class, sample -> Assert.assertEquals(SampleByPlan.Algorithm.FILL_NONE, sample.getAlgorithm()));
            assertQuery(parquet)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tf
                            1970-01-01T00:00:00.000000Z\tS\t1
                            1970-01-02T00:00:00.000000Z\tS\t5
                            """);
        });
    }

    @Test
    public void testSortAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertSortAlgorithm(SortPlan.Algorithm.INPUT_ORDER, "SELECT * FROM t ORDER BY ts DESC");
            assertSortAlgorithm(SortPlan.Algorithm.LIGHT, "SELECT * FROM t ORDER BY x");
            assertSortAlgorithm(SortPlan.Algorithm.MATERIALIZED, "SELECT * FROM (SELECT x, timestamp_sequence(0, 1) v FROM t) ORDER BY x");
            assertSortAlgorithm(SortPlan.Algorithm.LIMITED, "SELECT * FROM t ORDER BY x LIMIT 1, 3");
            assertSortAlgorithm(SortPlan.Algorithm.PRESORTED_LIMITED, "SELECT * FROM t ORDER BY ts, x LIMIT 1, 3");
            assertSortAlgorithm(SortPlan.Algorithm.LONG_TOP_K, "SELECT x, sum(y) s FROM u GROUP BY x ORDER BY s DESC LIMIT 2");
            assertSortAlgorithm(SortPlan.Algorithm.PARALLEL_FILTERED_TOP_K, "SELECT * FROM t WHERE x > 1 ORDER BY x DESC LIMIT 2");
            assertSortAlgorithm(SortPlan.Algorithm.PARALLEL_TOP_K, "SELECT * FROM t WHERE now() < '2100-01-01' ORDER BY x DESC LIMIT 2");
            assertQuery("SELECT * FROM t ORDER BY ts DESC")
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t4
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T00:00:00.000000Z\t1
                            """);
            assertQuery("SELECT * FROM (SELECT x, timestamp_sequence(0, 1) v FROM t) ORDER BY x")
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [x]
                                VirtualRecord
                                  functions: [x,timestamp_sequence(0,1)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            x\tv
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.000001Z
                            3\t1970-01-01T00:00:00.000002Z
                            4\t1970-01-01T00:00:00.000003Z
                            """);
            assertQuery("SELECT * FROM t ORDER BY ts, x LIMIT 1, 3")
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 1 hi: 3 partiallySorted: true
                              keys: [ts, x]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            """);
            assertQuery("SELECT x, sum(y) s FROM u GROUP BY x ORDER BY s DESC LIMIT 2")
                    .expectSize()
                    .withPlan("""
                            Long Top K lo: 2
                              keys: [s desc]
                                Async Group By workers: 1
                                  keys: [x]
                                  values: [sum(y)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: u
                            """)
                    .returns("""
                            x\ts
                            1\t24
                            4\t21
                            """);
            assertQuery("SELECT * FROM t WHERE x > 1 ORDER BY x DESC LIMIT 2")
                    .expectSize()
                    .withPlan("""
                            Async JIT Top K lo: 2 workers: 1
                              filter: 1<x
                              keys: [x desc]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t4
                            2024-01-01T02:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testSortOfCursorColumnRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT * FROM (SELECT x FROM t) ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            1
                            2
                            3
                            4
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_class() r FROM t) ORDER BY x");
            assertQuery("SELECT * FROM (SELECT x FROM t) ORDER BY x DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            4
                            3
                            2
                            1
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_class() r FROM t) ORDER BY x DESC");
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_type() r FROM t) ORDER BY x DESC");
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_database() r FROM t) ORDER BY x DESC");
            assertCursorColumnSortRejected("SELECT pg_catalog.pg_class() r, x FROM t ORDER BY x DESC");
            assertQuery("SELECT * FROM (SELECT x FROM t) ORDER BY x LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            1
                            2
                            3
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_class() r FROM t) ORDER BY x LIMIT 3");
            assertQuery("SELECT * FROM (SELECT x FROM t) ORDER BY x DESC LIMIT 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            4
                            3
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_class() r FROM t) ORDER BY x DESC LIMIT 2");
            assertQuery("SELECT * FROM (SELECT x FROM t) ORDER BY x LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            3
                            4
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT x, pg_catalog.pg_class() r FROM t) ORDER BY x LIMIT -2");
            assertQuery("SELECT * FROM (SELECT t.x, u.y FROM t JOIN u ON t.x = u.x) ORDER BY y DESC")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            1\t12
                            4\t11
                            3\t10
                            2\t9
                            1\t8
                            4\t7
                            3\t6
                            2\t5
                            1\t4
                            4\t3
                            3\t2
                            2\t1
                            """);
            assertCursorColumnSortRejected("SELECT * FROM (SELECT t.x, u.y, pg_catalog.pg_class() r FROM t JOIN u ON t.x = u.x) ORDER BY y DESC");
            assertCursorColumnSortRejected("SELECT * FROM (SELECT t.x, u.y, pg_catalog.pg_class() r FROM t JOIN u ON t.x = u.x) ORDER BY y DESC LIMIT 3");
            assertCursorColumnSortRejected("SELECT * FROM ((SELECT x, pg_catalog.pg_class() r FROM t) UNION ALL (SELECT x, pg_catalog.pg_class() r FROM t)) ORDER BY x");
        });
    }

    @Test
    public void testSortOfEmptyCursorColumnCopiesNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String joined = """
                    SELECT * FROM (
                        SELECT t.x, u.y, (information_schema._pg_expandarray(ARRAY[1.0])).n n, information_schema._pg_expandarray(ARRAY[1.0]) r
                        FROM t JOIN u ON t.x = u.x
                    ) WHERE x = (r).x ORDER BY y DESC, n""";
            final String single = "SELECT * FROM (SELECT x, information_schema._pg_expandarray(ARRAY[1.0, 2.0]) r FROM t) ORDER BY x DESC";
            final String emptyMaster = "SELECT * FROM (SELECT s.x, pg_catalog.pg_class() r FROM information_schema._pg_expandarray(ARRAY[1.0]) s) ORDER BY x DESC";
            for (String sql : new String[]{joined, single, emptyMaster}) {
                assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class, sort -> {
                    Assert.assertTrue(PhysicalProperties.isKnownEmpty(sort.getChild()));
                    Assert.assertEquals(SortPlan.Algorithm.MATERIALIZED, sort.getAlgorithm());
                });
            }
            assertQuery(joined)
                    .noLeakCheck()
                    .withPlanContaining("""
                            Encode sort
                              keys: [y desc, n]
                            """)
                    .returns("x\ty\tn\tr\n");
            assertQuery(single).noLeakCheck().returns("x\tr\n");
            assertQuery(emptyMaster).noLeakCheck().returns("x\tr\n");
            final String rightJoined = "SELECT * FROM (SELECT a.x, u.y, a.r FROM (SELECT x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t) a RIGHT JOIN u ON a.x = u.x) ORDER BY y";
            assertException(rightJoined, rightJoined.indexOf("information_schema"), "cannot sort rows with a RECORD column [column=r]");
        });
    }

    @Test
    public void testSortOfStreamRowsReadsCopyUnderUncopyableColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT * FROM (SELECT s, c FROM (SELECT ts, sum(x) s, current_schemas(true) c FROM t GROUP BY ts)) ORDER BY s DESC";
            assertSortAlgorithm(SortPlan.Algorithm.LIGHT, sql);
            assertQuery("SELECT * FROM (SELECT s FROM (SELECT ts, sum(x) s FROM t GROUP BY ts)) ORDER BY s DESC")
                    .noLeakCheck()
                    .returns("""
                            s
                            4
                            3
                            2
                            1
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("Materialize")
                    .returns("""
                            s\tc
                            4\t{public}
                            3\t{public}
                            2\t{public}
                            1\t{public}
                            """);
        });
    }

    @Test
    public void testStreamGroupByAfterFoldedFalseJoinStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s1 AS (SELECT x::INT k FROM long_sequence(10))");
            execute("CREATE TABLE s2 AS (SELECT x::INT k FROM long_sequence(10))");
            // The WHERE clause rejects the rows the LEFT JOIN of s1 extends with NULL, so the join keeps none, as its ON
            // clause folds to false, and the join of s2 reads a master that holds no rows.
            for (String key : new String[]{"m.i", "s1.k"}) {
                assertQuery("SELECT ts, count() c FROM (SELECT m.ts, s1.k k1, s2.k k2 FROM m LEFT JOIN s1 ON m.i = s1.k AND false"
                        + " JOIN s2 ON " + key + " = s2.k) WHERE k1 IS NOT NULL GROUP BY ts")
                        .noLeakCheck()
                        .returns("ts\tc\n");
            }
        });
    }

    @Test
    public void testStreamGroupByKeepsJoinBuildSide() throws Exception {
        assertMemoryLeak(() -> {
            createStreamJoinTables();
            // s holds fewer rows than f, so the join hashes s, which loses the order of s the GROUP BY would stream by
            assertQuery("SELECT timestamp_floor('1d', s.ts) t, count() n, sum(f.v) v, sum(d.w) w FROM s JOIN f ON f.k = s.k"
                    + " LEFT JOIN d ON d.k = s.k GROUP BY t ORDER BY t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("t")
                    .withPlan("""
                            Encode sort light
                              keys: [t]
                                GroupBy vectorized: false
                                  keys: [t]
                                  values: [count(*),sum(f.v),sum(d.w)]
                                    Hash Left Outer Join Light
                                      condition: d.k=s.k
                                        Hash Join Light
                                          condition: f.k=s.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: f
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: s
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                            """)
                    .returns("""
                            t\tn\tv\tw
                            1970-01-01T00:00:00.000000Z\t32\t768\t320
                            1970-01-02T00:00:00.000000Z\t16\t376\t320
                            """);
            assertQuery("SELECT s.ts, count() n, sum(f.v) v FROM s JOIN f ON f.k = s.k LEFT JOIN d ON d.k = s.k SAMPLE BY 1d")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("Stream")
                    .returns("""
                            ts\tn\tv
                            1970-01-01T00:00:00.000000Z\t32\t768
                            1970-01-02T00:00:00.000000Z\t16\t376
                            """);
            // d holds fewer rows than f, so the join hashes d in the order of f whether or not the GROUP BY streams
            final String streamed = """
                    t\tn\tv\tw
                    1970-01-01T00:00:00.000000Z\t16\t200\t240
                    1970-01-02T00:00:00.000000Z\t16\t584\t240
                    """;
            assertQuery("SELECT timestamp_floor('1d', f.ts) t, count() n, sum(f.v) v, sum(d.w) w FROM f JOIN d ON d.k = f.k"
                    + " LEFT JOIN d e ON e.k = f.k GROUP BY t ORDER BY t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t")
                    .withPlan("""
                            Stream Group By
                              keys: [t]
                              keyFunctions: [timestamp_floor('day',f.ts)]
                              values: [count(*),sum(f.v),sum(d.w)]
                                Hash Left Outer Join Light
                                  condition: e.k=f.k
                                    Hash Join Light
                                      condition: d.k=f.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: f
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """)
                    .returns(streamed);
            // a filter leaves the rows of f unknown, so the join picks its build side at execution
            assertQuery("SELECT timestamp_floor('1d', f.ts) t, count() n, sum(f.v) v, sum(d.w) w FROM (SELECT * FROM f WHERE v > 0) f"
                    + " JOIN d ON d.k = f.k LEFT JOIN d e ON e.k = f.k GROUP BY t ORDER BY t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("t")
                    .withPlanNotContaining("Stream")
                    .returns(streamed);
            // a LEFT join hashes its slave however many rows it holds, so nothing is pinned for the GROUP BY to stream
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                assertQuery("SELECT timestamp_floor('1d', s.ts) t, count() n, sum(f.v) v FROM s LEFT JOIN f ON f.k = s.k GROUP BY t ORDER BY t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("t")
                        .withPlanContaining("Stream Group By", "Hash Left Outer Join Light")
                        .returns("""
                                t\tn\tv
                                1970-01-01T00:00:00.000000Z\t32\t768
                                1970-01-02T00:00:00.000000Z\t16\t376
                                """);
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
            }
            assertQuery("SELECT timestamp_floor('1d', ts) t, count() n, sum(v) v FROM (SELECT * FROM f LATEST ON ts PARTITION BY k) GROUP BY t ORDER BY t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t")
                    .withPlanContaining("Stream Group By", "LatestBy")
                    .returns("""
                            t\tn\tv
                            1970-01-02T00:00:00.000000Z\t3\t141
                            """);
        });
    }

    @Test
    public void testStreamGroupByRecompilesOnceItsJoinWouldHashTheMaster() throws Exception {
        assertMemoryLeak(() -> {
            createStreamJoinTables();
            final String sql = "SELECT timestamp_floor('1d', f.ts) t, count() n, sum(f.v) v FROM f JOIN d ON d.k = f.k LEFT JOIN s ON s.k = -f.k - 1"
                    + " GROUP BY t ORDER BY t";
            final String rows = """
                    t\tn\tv
                    1970-01-01T00:00:00.000000Z\t16\t200
                    1970-01-02T00:00:00.000000Z\t16\t584
                    """;
            try (RecordCursorFactory factory = select(sql)) {
                // the scans keep the pinned build of d while d holds at most the 48 rows of f
                assertQuery(sql).noLeakCheck().noRandomAccess().timestamp("t").withPlanContaining("Stream Group By").returns(rows);
                execute("INSERT INTO d SELECT (100 + x)::INT, x FROM long_sequence(46)");
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().timestamp("t").returns(rows);
                execute("INSERT INTO d VALUES (200, 1)");
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("a plan that pins the larger input as the build must ask for a recompile");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "row count has changed [table=d]");
                }
            }
            assertQuery(sql).noLeakCheck().expectSize().timestamp("t").withPlanNotContaining("Stream").returns(rows);
        });
    }

    @Test
    public void testSubQueryOrderUnderAggregateAtAnyDepth() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO x VALUES
                        ('2024-01-01T00:00:00.000000Z', 'k1', 1, 6),
                        ('2024-01-01T01:00:00.000000Z', 'k2', 2, 5),
                        ('2024-01-01T02:00:00.000000Z', 'k1', 3, 4),
                        ('2024-01-01T03:00:00.000000Z', 'k3', 4, 3),
                        ('2024-01-01T04:00:00.000000Z', 'k2', 5, 2),
                        ('2024-01-01T05:00:00.000000Z', 'k3', 6, 1)
                    """);
            drainWalQueue();
            assertSubQueryOrderAtAnyDepth(
                    "SELECT k, sum(a) s FROM (SELECT * FROM x ORDER BY b) ORDER BY k",
                    true,
                    """
                            Encode sort light
                              keys: [k]
                                GroupBy vectorized: true workers: 1
                                  keys: [k]
                                  values: [sum(a)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """,
                    """
                            k\ts
                            k1\t4
                            k2\t7
                            k3\t10
                            """
            );
            assertSubQueryOrderAtAnyDepth(
                    "SELECT count() c FROM (SELECT * FROM x ORDER BY b)",
                    false,
                    """
                            Count
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: x
                            """,
                    """
                            c
                            6
                            """
            );
            assertSubQueryOrderAtAnyDepth(
                    "SELECT string_agg(k::STRING, ',') s, array_agg(a::DOUBLE) arr FROM (SELECT * FROM x ORDER BY b)",
                    false,
                    """
                            GroupBy vectorized: false
                              values: [string_agg(k::string,,),array_agg(a::double)]
                                Encode sort light
                                  keys: [b]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """,
                    """
                            s\tarr
                            k3,k2,k3,k1,k2,k1\t[6.0,5.0,4.0,3.0,2.0,1.0]
                            """
            );
            assertSubQueryOrderAtAnyDepth(
                    "SELECT ts, a, sum(a) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM (SELECT * FROM x ORDER BY b)",
                    false,
                    """
                            Window
                              functions: [sum(a) over ( rows between 1 preceding and current row)]
                                SelectedRecord
                                    Encode sort light
                                      keys: [b]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """,
                    """
                            ts\ta\ts
                            2024-01-01T05:00:00.000000Z\t6\t6.0
                            2024-01-01T04:00:00.000000Z\t5\t11.0
                            2024-01-01T03:00:00.000000Z\t4\t9.0
                            2024-01-01T02:00:00.000000Z\t3\t7.0
                            2024-01-01T01:00:00.000000Z\t2\t5.0
                            2024-01-01T00:00:00.000000Z\t1\t3.0
                            """
            );
        });
    }

    @Test
    public void testSwappableJoinDeclaresNoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            assertPlanned(engine, sqlExecutionContext, SWAPPABLE_JOIN, JoinPlan.class, join -> {
                Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost());
                Assert.assertNull(PhysicalProperties.orderedInput(join));
                Assert.assertEquals(PhysicalProperties.ScanDirection.OTHER, PhysicalProperties.orderOf(join, join.getOutput().getColumnIndexById(join.getOrderedInputs().getQuick(0).getInput().getOutput().getColumnId(0))));
            });
            assertQuery(SWAPPABLE_JOIN)
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: b
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                            """)
                    .returns("""
                            ts\tk\tv
                            1970-01-01T00:00:03.000000Z\t2\t1
                            1970-01-01T00:00:01.000000Z\t2\t1
                            1970-01-01T00:00:03.000000Z\t2\t2
                            1970-01-01T00:00:01.000000Z\t2\t2
                            1970-01-01T00:00:03.000000Z\t2\t3
                            1970-01-01T00:00:01.000000Z\t2\t3
                            1970-01-01T00:00:03.000000Z\t2\t4
                            1970-01-01T00:00:01.000000Z\t2\t4
                            1970-01-01T00:00:03.000000Z\t2\t5
                            1970-01-01T00:00:01.000000Z\t2\t5
                            1970-01-01T00:00:04.000000Z\t1\t6
                            1970-01-01T00:00:02.000000Z\t1\t6
                            1970-01-01T00:00:04.000000Z\t1\t7
                            1970-01-01T00:00:02.000000Z\t1\t7
                            1970-01-01T00:00:04.000000Z\t1\t8
                            1970-01-01T00:00:02.000000Z\t1\t8
                            1970-01-01T00:00:04.000000Z\t1\t9
                            1970-01-01T00:00:02.000000Z\t1\t9
                            1970-01-01T00:00:04.000000Z\t1\t10
                            1970-01-01T00:00:02.000000Z\t1\t10
                            """);
        });
    }

    @Test
    public void testTemporalJoinAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalJoinTables();
            final String unkeyed = """
                    ts\tk\tv
                    1970-01-01T00:00:01.000000Z\t1\t10
                    1970-01-01T00:00:02.000000Z\t2\t20
                    1970-01-01T00:00:03.000000Z\t1\t30
                    1970-01-01T00:00:04.000000Z\t2\t7
                    """;
            final String keyed = """
                    ts\tk\tv
                    1970-01-01T00:00:01.000000Z\t1\t10
                    1970-01-01T00:00:02.000000Z\t2\t20
                    1970-01-01T00:00:03.000000Z\t1\t30
                    1970-01-01T00:00:04.000000Z\t2\t5
                    """;
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, "SELECT a.ts, a.k, b.v FROM a ASOF JOIN b",
                    temporalPlan("AsOf Join Fast"), unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, "SELECT a.ts, a.k, b.v FROM a ASOF JOIN b ON (ts)",
                    temporalPlan("AsOf Join Fast"), unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, "SELECT a.ts, a.k, b.v FROM a ASOF JOIN b ON (k)",
                    temporalPlan("AsOf Join Fast\n      condition: b.k=a.k"), keyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL, "SELECT /*+ asof_linear(a b) */ a.ts, a.k, b.v FROM a ASOF JOIN b",
                    temporalPlan("AsOf Join"), unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL, "SELECT /*+ asof_linear(a b) */ a.ts, a.k, b.v FROM a ASOF JOIN b ON (k)",
                    temporalPlan("AsOf Join Light\n      condition: b.k=a.k"), keyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL, "SELECT a.ts, a.k, b.v FROM a ASOF JOIN (SELECT ts, k, v - 0 AS v FROM b) b",
                    """
                            SelectedRecord
                                AsOf Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    VirtualRecord
                                      functions: [ts,v-0]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            """, unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, "SELECT a.ts, a.k, b.v FROM a LT JOIN b",
                    temporalPlan("Lt Join Fast"), unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL_TIME_FRAME, "SELECT a.ts, a.k, b.v FROM a LT JOIN b ON (ts)",
                    temporalPlan("Lt Join Fast"), unkeyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL, "SELECT a.ts, a.k, b.v FROM a LT JOIN b ON (k)",
                    temporalPlan("Lt Join Light\n      condition: b.k=a.k"), keyed);
            assertTemporalJoin(JoinInput.Algorithm.TEMPORAL, "SELECT /*+ asof_linear(a b) */ a.ts, a.k, b.v FROM a LT JOIN b",
                    temporalPlan("Lt Join"), unkeyed);
        });
    }

    @Test
    public void testTimestampOrderAggregateFlags() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertPlanned(engine, sqlExecutionContext, "SELECT twap(x, ts), sparkline(x), sum(x) FROM t", AggregatePlan.class, aggregate -> {
                final int mask = BoundExpression.ASCENDING_TIMESTAMP | BoundExpression.TIMESTAMP_ARGUMENT;
                Assert.assertEquals(mask, aggregate.getAggregates().getQuick(0).getFunctionFlags() & mask);
                Assert.assertEquals(BoundExpression.ASCENDING_TIMESTAMP, aggregate.getAggregates().getQuick(1).getFunctionFlags() & mask);
                Assert.assertEquals(0, aggregate.getAggregates().getQuick(2).getFunctionFlags() & mask);
            });
        });
    }

    @Test
    public void testTimestampOrderAggregatesOverSharedDomain() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            assertQuery("SELECT a.k, l.tw FROM t a CROSS JOIN LATERAL (SELECT twap(x, ts) tw FROM ((SELECT * FROM t) TIMESTAMP(ts)) b WHERE b.k = a.k) l ORDER BY a.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ttw
                            1\t4.0
                            2\t3.5
                            0\t4.5
                            1\t4.0
                            2\t3.5
                            0\t4.5
                            1\t4.0
                            2\t3.5
                            0\t4.5
                            1\t4.0
                            """);
            assertQuery("SELECT a.k, l.tw FROM t a CROSS JOIN LATERAL (SELECT twap(x, ts) tw FROM ((SELECT * FROM t ORDER BY x) TIMESTAMP(ts)) b WHERE b.k = a.k) l ORDER BY a.ts")
                    .noLeakCheck()
                    .fails(53, "twap() requires the base query to provide ascending designated timestamp order");
        });
    }

    @Test
    public void testTimestampOrderValidation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String left = "left side of time series join doesn't have ASC timestamp order";
            final String right = "right side of time series join doesn't have ASC timestamp order";
            assertQuery("SELECT * FROM (SELECT * FROM t ORDER BY ts DESC) a ASOF JOIN t b").noLeakCheck().fails(51, left);
            assertQuery("SELECT * FROM t a LT JOIN (SELECT * FROM t ORDER BY ts DESC) b").noLeakCheck().fails(18, right);
            assertQuery("SELECT * FROM t a SPLICE JOIN (SELECT * FROM t ORDER BY ts DESC) b").noLeakCheck().fails(18, right);
            assertQuery("SELECT * FROM (SELECT * FROM t ORDER BY ts DESC) a SPLICE JOIN (SELECT * FROM t LIMIT 3) b").noLeakCheck().fails(51, left);
            assertQuery("SELECT t.ts, sum(b.x) FROM (SELECT * FROM t ORDER BY ts DESC) t WINDOW JOIN t b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW")
                    .noLeakCheck().fails(64, left);
            assertQuery("SELECT t.ts, sum(b.x) FROM t WINDOW JOIN (SELECT * FROM t ORDER BY ts DESC) b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW")
                    .noLeakCheck().fails(29, right);
            assertQuery("SELECT first(b.x) FROM (SELECT * FROM t ORDER BY ts DESC) a HORIZON JOIN t b RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck().fails(60, left);
            assertQuery("SELECT first(b.x) FROM t a HORIZON JOIN (SELECT * FROM t ORDER BY ts DESC) b RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck().fails(27, right);

            assertQuery("SELECT ts, sparkline(x), twap(x, ts) FROM (SELECT * FROM t ORDER BY ts DESC) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "base query does not provide ASC order over designated TIMESTAMP column");
            assertQuery("SELECT t.ts, sum(y) FROM (SELECT * FROM t ORDER BY ts DESC) t JOIN u ON (x) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "ASC order over TIMESTAMP column is required but not provided");
            assertQuery("SELECT ts, twap(c, ts) FROM (SELECT ts, count() c FROM t GROUP BY ts) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "base query does not provide designated TIMESTAMP column");

            final String twapArgument = "twap() requires the table's designated timestamp as the second argument";
            final String twapOrder = "twap() requires the base query to provide ascending designated timestamp order";
            final String sparklineOrder = "sparkline() requires the base query to provide ascending designated timestamp order";
            assertQuery("SELECT twap(x, ts), twap(x, ts + 1) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, twapOrder);
            assertQuery("SELECT twap(x, x::TIMESTAMP) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, twapArgument);
            assertQuery("SELECT sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, sparklineOrder);
            assertQuery("SELECT ts, twap(x, ts + 1) FROM t SAMPLE BY 1h").noLeakCheck().fails(11, twapArgument);
            assertQuery("SELECT ts, sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts) SAMPLE BY 1h").noLeakCheck().fails(11, sparklineOrder);
            assertQuery("SELECT t.ts, twap(b.x, t.ts) FROM t WINDOW JOIN t b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW")
                    .noLeakCheck().fails(13, twapOrder);
            assertQuery("SELECT t.ts, twap(b.x, b.ts) FROM t WINDOW JOIN t b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW")
                    .noLeakCheck().fails(13, twapArgument);
            assertQuery("SELECT sparkline(b.x) FROM t a HORIZON JOIN t b RANGE FROM 0s TO 0s STEP 1s AS h").noLeakCheck().fails(7, sparklineOrder);
            assertQuery("SELECT twap(b.x, b.ts) FROM t a HORIZON JOIN t b RANGE FROM 0s TO 0s STEP 1s AS h").noLeakCheck().fails(7, twapArgument);
        });
    }

    @Test
    public void testUnionAllMerge() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT * FROM (SELECT ts, x FROM t UNION ALL SELECT ts, x FROM t WHERE x > 2) ORDER BY ts DESC";
            assertPlanned(engine, sqlExecutionContext, sql, SetOperationPlan.class, union -> {
                Assert.assertTrue(union.isMerged());
                Assert.assertNull(union.getRightBranchSort());
            });
            assertQuery(sql)
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Union All Merge
                              order: [ts desc]
                              branches: 2
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                                Async JIT Filter workers: 1
                                  filter: 2<x
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .returns("""
                            ts\tx
                            2024-01-02T00:00:00.000000Z\t4
                            2024-01-02T00:00:00.000000Z\t4
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testUnionSymbolRestoration() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (sym SYMBOL, x INT)");
            execute("INSERT INTO s VALUES ('a', 1), ('b', 2), ('a', 3)");
            final String union = "SELECT sym FROM s UNION SELECT sym FROM s";
            assertQuery(union)
                    .noRandomAccess()
                    .withPlan("""
                            UnionSymbolCast
                              functions: [sym::symbol]
                                Union
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                            """)
                    .returns("""
                            sym
                            a
                            b
                            """);
            final String intersect = "SELECT sym FROM s INTERSECT SELECT sym FROM s";
            assertQuery(intersect)
                    .withPlan("""
                            Intersect
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: s
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: s
                            """)
                    .returns("""
                            sym
                            a
                            b
                            """);
            final String numeric = "SELECT x FROM s UNION ALL SELECT x FROM s";
            assertQuery(numeric)
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Union All
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: s
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: s
                            """)
                    .returns("""
                            x
                            1
                            2
                            3
                            1
                            2
                            3
                            """);
        });
    }

    @Test
    public void testUnorderedAggregateDropsDescendingTemporalJoinSort() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalJoinTables();
            final String asOf = """
                    GroupBy vectorized: false
                      values: [sum(b.v)]
                        AsOf Join Fast
                            PageFrame
                                Row forward scan
                                Frame forward scan on: a
                            PageFrame
                                Row forward scan
                                Frame forward scan on: b
                    """;
            final String sum = """
                    sum
                    67
                    """;
            assertQuery("SELECT sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan(asOf)
                    .returns(sum);
            assertQuery("SELECT sum(b.v) FROM a ASOF JOIN (SELECT * FROM b ORDER BY ts DESC) b")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan(asOf)
                    .returns(sum);
            assertQuery("SELECT sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC) a HORIZON JOIN b RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(sum);
            assertQuery("SELECT sum(b.v) FROM a HORIZON JOIN (SELECT * FROM b ORDER BY ts DESC) b RANGE FROM 0s TO 0s STEP 1s AS h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(sum);
            assertQuery("SELECT sum(b.v) FROM (SELECT * FROM (SELECT * FROM a ORDER BY ts DESC LIMIT 2) ORDER BY ts) a ASOF JOIN b")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sum
                            37
                            """);

            final String left = "left side of time series join doesn't have ASC timestamp order";
            assertQuery("SELECT first(a.k), sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b").noLeakCheck().fails(70, left);
            assertQuery("SELECT sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC LIMIT 2) a ASOF JOIN b").noLeakCheck().fails(66, left);
            assertQuery("SELECT sum(b.v) FROM (SELECT ts, k, ts + 1 ts2 FROM a ORDER BY ts2 DESC) a ASOF JOIN b").noLeakCheck().fails(75, left);
        });
    }

    @Test
    public void testUnorderedInputsKeepHashGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            createDeclaredTable();
            execute("CREATE TABLE m (sym SYMBOL, w LONG)");
            execute("INSERT INTO m VALUES ('a', 10), ('b', 20), ('c', 30)");
            final String once = """
                    ts\tc
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T01:00:00.000000Z\t1
                    2024-01-01T02:00:00.000000Z\t1
                    2024-01-01T03:00:00.000000Z\t1
                    2024-01-01T04:00:00.000000Z\t1
                    """;
            assertQuery("SELECT ts, count() c FROM (SELECT ts FROM d WHERE sym IN ('b', 'a')) GROUP BY ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Stream Group By", "Table-order scan")
                    .returns(once);
            assertQuery("SELECT * FROM (SELECT ts, count() c FROM (SELECT ts FROM d WHERE sym IN ('a', 'b') ORDER BY sym, ts LIMIT 10) GROUP BY ts) ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("Stream")
                    .returns(once);
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertQuery("SELECT * FROM (SELECT ts, count() c FROM (SELECT d.ts FROM d " + join + " JOIN m ON d.sym = m.sym) GROUP BY ts) ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .withPlanNotContaining("Stream")
                        .returns("""
                                ts\tc
                                \t1
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-01T01:00:00.000000Z\t1
                                2024-01-01T02:00:00.000000Z\t1
                                2024-01-01T03:00:00.000000Z\t1
                                2024-01-01T04:00:00.000000Z\t1
                                """);
            }
            assertQuery("SELECT * FROM (SELECT ts, count() c FROM (SELECT ts FROM d UNION ALL SELECT ts FROM d) GROUP BY ts) ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("Stream", "Merge")
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t2
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t2
                            2024-01-01T03:00:00.000000Z\t2
                            2024-01-01T04:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testVectorisedAggregateOrder() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            execute("CREATE TABLE v AS (SELECT (x * 1_000_000)::TIMESTAMP ts, 1::INT k FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = "SELECT * FROM ((SELECT k, max(ts) ts FROM (SELECT * FROM v ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) a ASOF JOIN t b";
            assertPlanned(engine, sqlExecutionContext, join, AggregatePlan.class, aggregate -> Assert.assertEquals(AggregatePlan.Algorithm.VECTORISED, aggregate.getAlgorithm()));
            assertQuery(join)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            k\tts\tts1\tk1\tx
                            1\t1970-01-01T00:00:05.000000Z\t1970-01-01T00:00:05.000000Z\t2\t5
                            """);
            assertQuery("SELECT ts, sum(x) FROM ((SELECT k, max(ts) ts, sum(x) x FROM (SELECT * FROM t ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tsum
                            1970-01-01T00:00:00.000000Z\t55
                            """);

            execute("CREATE TABLE p AS (SELECT timestamp_sequence(0, 3_600_000_000) ts, (x % 2)::INT k, x::INT d FROM long_sequence(30)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            drainWalQueue();
            final String keyed = "SELECT k, sum(d) FROM p";
            assertPlanned(engine, sqlExecutionContext, keyed, AggregatePlan.class, aggregate -> Assert.assertEquals(AggregatePlan.Algorithm.VECTORISED, aggregate.getAlgorithm()));
            execute("ALTER TABLE p ALTER COLUMN d TYPE DOUBLE");
            drainWalQueue();
            assertPlanned(engine, sqlExecutionContext, keyed, AggregatePlan.class, aggregate -> Assert.assertEquals(AggregatePlan.Algorithm.PARALLEL, aggregate.getAlgorithm()));
            assertQuery("SELECT * FROM ((SELECT k, max(ts) ts FROM (SELECT * FROM p ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) a ASOF JOIN t b")
                    .noLeakCheck()
                    .fails(106, "left side of time series join doesn't have ASC timestamp order");
            assertQuery("SELECT ts, sum(d) FROM ((SELECT k, max(ts) ts, sum(d) d FROM (SELECT * FROM p ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) SAMPLE BY 1h")
                    .noLeakCheck()
                    .fails(0, "base query does not provide ASC order over designated TIMESTAMP column");
        });
    }

    @Test
    public void testWindowAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String cached = "SELECT ts, c, sum(c) OVER (ORDER BY c) s FROM (SELECT ts, count() c FROM t SAMPLE BY 1d ALIGN TO FIRST OBSERVATION)";
            assertPlanned(engine, sqlExecutionContext, cached, WindowPlan.class, window -> Assert.assertEquals(WindowPlan.Algorithm.CACHED, window.getAlgorithm()));
            assertQuery(cached)
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            CachedWindow
                              orderedFunctions: [[c] => [sum(c) over (rows between unbounded preceding and current row)]]
                                Sample By
                                  fill: none
                                  values: [count(*)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tc\ts
                            2024-01-01T00:00:00.000000Z\t3\t4.0
                            2024-01-02T00:00:00.000000Z\t1\t1.0
                            """);
        });
    }

    @Test
    public void testWindowMultiKeyOrderOverTimestampOrderedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ties AS (SELECT x::DOUBLE v, (x / 3 * 1_000_000)::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = """
                    ts\tv\trn
                    1970-01-01T00:00:03.000000Z\t9.0\t1
                    1970-01-01T00:00:02.000000Z\t6.0\t2
                    1970-01-01T00:00:02.000000Z\t7.0\t3
                    1970-01-01T00:00:02.000000Z\t8.0\t4
                    1970-01-01T00:00:01.000000Z\t3.0\t5
                    """;
            final String scanned = "SELECT ts, v, row_number() OVER (ORDER BY ts DESC, v) rn FROM ties ORDER BY ts DESC, v LIMIT 5";
            assertPlanned(engine, sqlExecutionContext, scanned, WindowPlan.class, window -> Assert.assertFalse(window.getSpecs().getQuick(0).isOrderDelivered()));
            assertQuery(scanned)
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 5 partiallySorted: true
                              keys: [ts desc, v]
                                CachedWindowLight
                                  orderedFunctions: [[ts desc, v] => [row_number()]]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: ties
                            """)
                    .returns(expected);
            assertQuery("SELECT ts, v, row_number() OVER (ORDER BY ts DESC, v) rn FROM ties WHERE ts IN '1970-01-01' ORDER BY ts DESC, v LIMIT 5")
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 5 partiallySorted: true
                              keys: [ts desc, v]
                                CachedWindowLight
                                  orderedFunctions: [[ts desc, v] => [row_number()]]
                                    PageFrame
                                        Row backward scan
                                        Interval backward scan on: ties
                                          intervals: [("1970-01-01T00:00:00.000000Z","1970-01-01T23:59:59.999999Z")]
                            """)
                    .returns(expected);
            assertQuery("""
                    SELECT ts, v, row_number() OVER (ORDER BY ts DESC, v) rn
                    FROM (SELECT v, ts FROM ties UNION ALL SELECT v + 100, ts FROM ties) ORDER BY ts DESC, v LIMIT 5""")
                    .timestampDesc("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 5 partiallySorted: true
                              keys: [ts desc, v]
                                CachedWindow
                                  orderedFunctions: [[ts desc, v] => [row_number()]]
                                    Union All Merge
                                      order: [ts desc]
                                      branches: 2
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: ties
                                        VirtualRecord
                                          functions: [v+100,ts]
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: ties
                            """)
                    .returns("""
                            ts\tv\trn
                            1970-01-01T00:00:03.000000Z\t9.0\t1
                            1970-01-01T00:00:03.000000Z\t109.0\t2
                            1970-01-01T00:00:02.000000Z\t6.0\t3
                            1970-01-01T00:00:02.000000Z\t7.0\t4
                            1970-01-01T00:00:02.000000Z\t8.0\t5
                            """);
        });
    }

    @Test
    public void testWindowOfCursorColumnRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT x, row_number() OVER (ORDER BY x DESC) rn FROM (SELECT x FROM t)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\trn
                            1\t4
                            2\t3
                            3\t2
                            4\t1
                            """);
            final String sql = "SELECT x, r, row_number() OVER (ORDER BY x DESC) rn FROM (SELECT x, pg_catalog.pg_class() r FROM t)";
            assertException(sql, sql.indexOf("pg_catalog"), "cannot cache window rows with a RECORD column [column=r]");
            final String varSized = "SELECT x, r, first_value(x::varchar) OVER (ORDER BY x DESC) fv FROM (SELECT x, pg_catalog.pg_class() r FROM t)";
            assertException(varSized, varSized.indexOf("pg_catalog"), "cannot cache window rows with a RECORD column [column=r]");
        });
    }

    @Test
    public void testWindowOfEmptyCursorColumnCachesNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT x, r, row_number() OVER (ORDER BY x DESC) rn FROM (SELECT x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t)";
            assertPlanned(engine, sqlExecutionContext, sql, WindowPlan.class,
                    window -> Assert.assertEquals(WindowPlan.Algorithm.CACHED, window.getAlgorithm()));
            assertQuery(sql).noLeakCheck().returns("x\tr\trn\n");
        });
    }

    @Test
    public void testWindowOfStreamRowsReadsCopyUnderUncopyableColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT s, c, row_number() OVER (ORDER BY s DESC) rn FROM (SELECT ts, sum(x) s, current_schemas(true) c FROM t GROUP BY ts)";
            assertPlanned(engine, sqlExecutionContext, sql, WindowPlan.class,
                    window -> Assert.assertEquals(WindowPlan.Algorithm.CACHED_LIGHT, window.getAlgorithm()));
            assertQuery("SELECT s, row_number() OVER (ORDER BY s DESC) rn FROM (SELECT ts, sum(x) s FROM t GROUP BY ts)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\trn
                            1\t4
                            2\t3
                            3\t2
                            4\t1
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Materialize")
                    .returns("""
                            s\tc\trn
                            1\t{public}\t4
                            2\t{public}\t3
                            3\t{public}\t2
                            4\t{public}\t1
                            """);
        });
    }

    @Test
    public void testWindowTimestampOrderSorts() throws Exception {
        assertMemoryLeak(() -> {
            createDeclaredTable();
            final String sorted = """
                    v\tf
                    2\t2024-01-01T00:00:00.000000Z
                    4\t2024-01-02T00:00:00.000000Z
                    1\t2024-01-03T00:00:00.000000Z
                    3\t2024-01-04T00:00:00.000000Z
                    """;
            assertQuery("SELECT v, last_value(k) OVER (ORDER BY ts) f FROM d WHERE v < 5 ORDER BY f")
                    .noLeakCheck()
                    .timestamp("f")
                    .withPlan("""
                            Encode sort
                              keys: [f]
                                Window
                                  functions: [last_value(k) over (range between unbounded preceding and current row)]
                                    Async JIT Filter workers: 1
                                      filter: v<5
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """)
                    .returns(sorted);
            assertSqlCursors(
                    "SELECT v, k f FROM d WHERE v < 5 ORDER BY k",
                    "SELECT v, last_value(k) OVER (ORDER BY ts) f FROM d WHERE v < 5 ORDER BY f"
            );
            assertQuery("SELECT v, max(k) OVER (PARTITION BY sym ORDER BY ts) f FROM d WHERE v < 5 ORDER BY f")
                    .noLeakCheck()
                    .timestamp("f")
                    .returns(sorted);
        });
    }

    @Test
    public void testWindowOrderDelivered() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String delivered = "SELECT ts, x, sum(x) OVER (ORDER BY ts) s FROM t";
            final String reordered = "SELECT ts, x, sum(x) OVER (ORDER BY x) s FROM t";
            assertPlanned(engine, sqlExecutionContext, delivered, WindowPlan.class, window -> {
                Assert.assertTrue(window.getSpecs().getQuick(0).isOrderDelivered());
                Assert.assertEquals(WindowPlan.Algorithm.STREAMING, window.getAlgorithm());
            });
            assertPlanned(engine, sqlExecutionContext, reordered, WindowPlan.class, window -> {
                Assert.assertFalse(window.getSpecs().getQuick(0).isOrderDelivered());
                Assert.assertEquals(WindowPlan.Algorithm.CACHED_LIGHT, window.getAlgorithm());
            });
            assertQuery(delivered)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Window
                              functions: [sum(x) over (rows between unbounded preceding and current row)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx\ts
                            2024-01-01T00:00:00.000000Z\t1\t1.0
                            2024-01-01T01:00:00.000000Z\t2\t3.0
                            2024-01-01T02:00:00.000000Z\t3\t6.0
                            2024-01-02T00:00:00.000000Z\t4\t10.0
                            """);
            assertQuery(reordered)
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            CachedWindowLight
                              orderedFunctions: [[x] => [sum(x) over (rows between unbounded preceding and current row)]]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("""
                            ts\tx\ts
                            2024-01-01T00:00:00.000000Z\t1\t1.0
                            2024-01-01T01:00:00.000000Z\t2\t3.0
                            2024-01-01T02:00:00.000000Z\t3\t6.0
                            2024-01-02T00:00:00.000000Z\t4\t10.0
                            """);
        });
    }

    @Test
    public void testWindowOverSwappableJoinDeclaresTimestampWhenOrdered() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            final String sql = "SELECT a.ts, a.k, b.v, row_number() OVER (PARTITION BY a.k) rn FROM a JOIN b ON a.k = b.k";
            final String plan = """
                    Window
                      functions: [row_number() over (partition by [k])]
                        SelectedRecord
                            Hash Join Light
                              condition: b.k=a.k
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: a
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: b
                    """;
            final String swappedPlan = """
                    Window
                      functions: [row_number() over (partition by [k])]
                        SelectedRecord
                            Hash Join Light
                              condition: b.k=a.k
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: b
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                    """;
            assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            assertQuery(sql)
                    .noRandomAccess()
                    .withPlan(swappedPlan)
                    .returns("""
                            ts\tk\tv\trn
                            1970-01-01T00:00:03.000000Z\t2\t1\t1
                            1970-01-01T00:00:01.000000Z\t2\t1\t2
                            1970-01-01T00:00:03.000000Z\t2\t2\t3
                            1970-01-01T00:00:01.000000Z\t2\t2\t4
                            1970-01-01T00:00:03.000000Z\t2\t3\t5
                            1970-01-01T00:00:01.000000Z\t2\t3\t6
                            1970-01-01T00:00:03.000000Z\t2\t4\t7
                            1970-01-01T00:00:01.000000Z\t2\t4\t8
                            1970-01-01T00:00:03.000000Z\t2\t5\t9
                            1970-01-01T00:00:01.000000Z\t2\t5\t10
                            1970-01-01T00:00:04.000000Z\t1\t6\t1
                            1970-01-01T00:00:02.000000Z\t1\t6\t2
                            1970-01-01T00:00:04.000000Z\t1\t7\t3
                            1970-01-01T00:00:02.000000Z\t1\t7\t4
                            1970-01-01T00:00:04.000000Z\t1\t8\t5
                            1970-01-01T00:00:02.000000Z\t1\t8\t6
                            1970-01-01T00:00:04.000000Z\t1\t9\t7
                            1970-01-01T00:00:02.000000Z\t1\t9\t8
                            1970-01-01T00:00:04.000000Z\t1\t10\t9
                            1970-01-01T00:00:02.000000Z\t1\t10\t10
                            """);
            final String ordered = sql + " ORDER BY ts";
            assertPlanned(engine, sqlExecutionContext, ordered, JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            assertQuery(ordered)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan(plan)
                    .returns("""
                            ts\tk\tv\trn
                            1970-01-01T00:00:01.000000Z\t2\t5\t1
                            1970-01-01T00:00:01.000000Z\t2\t4\t2
                            1970-01-01T00:00:01.000000Z\t2\t3\t3
                            1970-01-01T00:00:01.000000Z\t2\t2\t4
                            1970-01-01T00:00:01.000000Z\t2\t1\t5
                            1970-01-01T00:00:02.000000Z\t1\t10\t1
                            1970-01-01T00:00:02.000000Z\t1\t9\t2
                            1970-01-01T00:00:02.000000Z\t1\t8\t3
                            1970-01-01T00:00:02.000000Z\t1\t7\t4
                            1970-01-01T00:00:02.000000Z\t1\t6\t5
                            1970-01-01T00:00:03.000000Z\t2\t5\t6
                            1970-01-01T00:00:03.000000Z\t2\t4\t7
                            1970-01-01T00:00:03.000000Z\t2\t3\t8
                            1970-01-01T00:00:03.000000Z\t2\t2\t9
                            1970-01-01T00:00:03.000000Z\t2\t1\t10
                            1970-01-01T00:00:04.000000Z\t1\t10\t6
                            1970-01-01T00:00:04.000000Z\t1\t9\t7
                            1970-01-01T00:00:04.000000Z\t1\t8\t8
                            1970-01-01T00:00:04.000000Z\t1\t7\t9
                            1970-01-01T00:00:04.000000Z\t1\t6\t10
                            """);
        });
    }

    private static String longSequenceRows(String expression) {
        final long[] values = new long[3];
        for (int x = 1; x <= 3; x++) {
            values[x - 1] = switch (expression) {
                case "x + 5", "5 + x" -> x + 5;
                case "x - 5" -> x - 5;
                case "x * 2", "2 * x" -> x * 2;
                case "1_000_000 * (x - 601)" -> 1_000_000L * (x - 601);
                case "5 - x" -> 5 - x;
                case "x * -2", "-2 * x" -> -2L * x;
                case "x * 0" -> 0;
                case "x * x" -> (long) x * x;
                case "x + x" -> 2L * x;
                default -> throw new IllegalArgumentException(expression);
            };
        }
        Arrays.sort(values);
        final StringBuilder rows = new StringBuilder("y\n");
        for (long value : values) {
            rows.append(value).append('\n');
        }
        return rows.toString();
    }

    private static void assertCursorColumnJoinRejected(String sql) throws Exception {
        assertException(sql, sql.indexOf("pg_catalog"), "cannot join rows with a RECORD column [column=r]");
    }

    private static void assertCursorColumnSortRejected(String sql) throws Exception {
        assertException(sql, sql.indexOf("pg_catalog"), "cannot sort rows with a RECORD column [column=r]");
    }

    private static void assertSortAlgorithm(SortPlan.Algorithm expected, String sql) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class, sort -> Assert.assertEquals(expected, sort.getAlgorithm()));
    }

    private static void createDeclaredTable() throws Exception {
        execute("CREATE TABLE d (k TIMESTAMP, v LONG, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO d VALUES
                    ('2024-01-03', 1, 'a', '2024-01-01T00:00:00.000000Z'),
                    ('2024-01-01', 2, 'b', '2024-01-01T01:00:00.000000Z'),
                    ('2024-01-04', 3, 'a', '2024-01-01T02:00:00.000000Z'),
                    ('2024-01-02', 4, 'b', '2024-01-01T03:00:00.000000Z'),
                    ('2024-01-01', 5, 'a', '2024-01-01T04:00:00.000000Z')
                """);
    }

    private static void createKeyedTable() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, k INT, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t SELECT (x * 1_000_000)::TIMESTAMP, (x % 3)::INT, x FROM long_sequence(10)");
    }

    private static void createSampledTable() throws Exception {
        execute("CREATE TABLE a (sym SYMBOL INDEX, i INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                    ('S', 1, 'a', '2024-01-01T00:00:00.000000Z'),
                    ('T', 2, 'b', '2024-01-01T00:30:00.000000Z'),
                    ('S', 3, 'c', '2024-01-01T02:00:00.000000Z')
                """);
    }

    // f holds an hourly row over two days, v from 1 to 48 and k = v % 3; d matches two of the three keys of f, and s reads
    // two keys of f.
    private static void createStreamJoinTables() throws Exception {
        execute("CREATE TABLE f AS (SELECT ((x - 1) * 3_600_000_000L)::TIMESTAMP ts, (x % 3)::INT k, x v FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE d (k INT, w LONG)");
        execute("INSERT INTO d VALUES (0, 10), (1, 20)");
        execute("CREATE TABLE s (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO s VALUES
                    ('1970-01-01T00:00:00.000000Z', 1),
                    ('1970-01-01T12:00:00.000000Z', 2),
                    ('1970-01-02T00:00:00.000000Z', 1)
                """);
    }

    private static void createSwappableJoinTables() throws Exception {
        execute("CREATE TABLE a (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO a VALUES
                    ('1970-01-01T00:00:01.000000Z', 2),
                    ('1970-01-01T00:00:02.000000Z', 1),
                    ('1970-01-01T00:00:03.000000Z', 2),
                    ('1970-01-01T00:00:04.000000Z', 1)
                """);
        execute("CREATE TABLE b (k INT, v INT)");
        execute("INSERT INTO b SELECT CASE WHEN x <= 5 THEN 2 ELSE 1 END, x::INT FROM long_sequence(10)");
        drainWalQueue();
    }

    private static void assertStepBuildSide(String sql, boolean isUnderMasterHash, BuildSide expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            JoinPlan join = PlanShape.find(compiler.getPlanForTesting(), JoinPlan.class);
            if (isUnderMasterHash) {
                final JoinInput outer = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(sql, BuildSide.MASTER, outer.getBuildSide());
                join = PlanShape.find(outer.getInput(), JoinPlan.class,
                        inner -> inner.getOrderedInputs().getQuick(1).getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH);
            }
            Assert.assertEquals(sql, expected, join.getOrderedInputs().getQuick(1).getBuildSide());
        }
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T01:00:00.000000Z', 2),
                    ('2024-01-01T02:00:00.000000Z', 3),
                    ('2024-01-02T00:00:00.000000Z', 4)
                """);
        execute("CREATE TABLE u (x LONG, y LONG)");
        execute("INSERT INTO u SELECT x % 4 + 1, x FROM long_sequence(12)");
    }

    private static void createTemporalJoinTables() throws Exception {
        execute("CREATE TABLE a (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                    ('1970-01-01T00:00:01.000000Z', 1),
                    ('1970-01-01T00:00:02.000000Z', 2),
                    ('1970-01-01T00:00:03.000000Z', 1),
                    ('1970-01-01T00:00:04.000000Z', 2)
                """);
        execute("CREATE TABLE b (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO b VALUES
                    ('1970-01-01T00:00:00.500000Z', 1, 10),
                    ('1970-01-01T00:00:01.500000Z', 2, 20),
                    ('1970-01-01T00:00:02.500000Z', 1, 30),
                    ('1970-01-01T00:00:03.500000Z', 2, 5),
                    ('1970-01-01T00:00:03.800000Z', 1, 7)
                """);
    }

    private static long rowCount(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            return count;
        }
    }

    private static String temporalPlan(String join) {
        return "SelectedRecord\n    " + join + """
                
                        PageFrame
                            Row forward scan
                            Frame forward scan on: a
                        PageFrame
                            Row forward scan
                            Frame forward scan on: b
                """;
    }

    private void assertSubQueryOrderAtAnyDepth(String select, boolean supportsRandomAccess, String plan, String rows) throws Exception {
        execute("CREATE VIEW v AS (" + select + ")");
        drainWalQueue();
        for (String sql : new String[]{select, "SELECT * FROM (" + select + ")", "SELECT * FROM v"}) {
            assertQuery(sql)
                    .noLeakCheck()
                    .supportsRandomAccess(supportsRandomAccess)
                    .expectSize()
                    .withPlan(plan)
                    .returns(rows);
        }
        execute("DROP VIEW v");
        drainWalQueue();
    }

    private void assertTemporalJoin(JoinInput.Algorithm expected, String sql, String plan, String rows) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class, join -> Assert.assertEquals(expected, join.getOrderedInputs().getQuick(1).getAlgorithm()));
        assertQuery(sql)
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .withPlan(plan)
                .returns(rows);
    }
}
