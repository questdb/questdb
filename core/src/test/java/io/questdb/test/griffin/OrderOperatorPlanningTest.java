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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.nio.file.Files;
import java.util.Arrays;

import static io.questdb.test.griffin.PlanShape.assertPlanned;

/**
 * Pins the order-sensitive operator decisions operator planning records on the plan, and the factories the generator
 * builds from them.
 */
public class OrderOperatorPlanningTest extends AbstractCairoTest {
    private static final String BATCH_FIXED_JOIN_ROWS = """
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
            1970-01-01T00:00:03.000000Z\t2\t1
            1970-01-01T00:00:03.000000Z\t2\t2
            1970-01-01T00:00:03.000000Z\t2\t3
            1970-01-01T00:00:03.000000Z\t2\t4
            1970-01-01T00:00:03.000000Z\t2\t5
            1970-01-01T00:00:04.000000Z\t1\t6
            1970-01-01T00:00:04.000000Z\t1\t7
            1970-01-01T00:00:04.000000Z\t1\t8
            1970-01-01T00:00:04.000000Z\t1\t9
            1970-01-01T00:00:04.000000Z\t1\t10
            """;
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
                        aggregate -> Assert.assertEquals(
                                isBatchEngine() ? AggregatePlan.Algorithm.SERIAL : AggregatePlan.Algorithm.HASH_JOIN,
                                aggregate.getAlgorithm()
                        ));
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
            // BATCH hash join emits matching build rows in FIFO order (v=1..5), whereas LEGACY emits LIFO (v=5..1).
            assertQuery("c")
                    .timestamp("ts")
                    .expectSize()
                    .returns(isBatchEngine() ? BATCH_FIXED_JOIN_ROWS : FIXED_JOIN_ROWS);
        });
    }

    @Test
    public void testCreateTableAsSwappableJoinWithTimestampClause() throws Exception {
        assertMemoryLeak(() -> {
            createSwappableJoinTables();
            execute("CREATE TABLE c AS (" + SWAPPABLE_JOIN + ") TIMESTAMP(ts) PARTITION BY DAY");
            if (isBatchEngine()) {
                assertSwappableJoinTableMatchesBatch();
            } else {
                assertQuery("c")
                        .timestamp("ts")
                        .expectSize()
                        .returns(RESORTED_JOIN_ROWS);
            }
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
                    .withBatchPlanContaining("Sort", "keys: [k]", "output ordered by k")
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
                    .withBatchPlanContaining("Sort", "Union All")
                    .withBatchPlanNotContaining("Merge Union All")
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
                    .withBatchPlanContaining("Stream Group By", "Top K", "limit: 100")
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
                if (isBatchEngine()) {
                    // BATCH streams GROUP BY over ASOF JOIN in master timestamp order, so Fill consumes INPUT_ORDER directly.
                    Assert.assertEquals(FillPlan.Algorithm.INPUT_ORDER, fill.getAlgorithm());
                    Assert.assertNull(fill.getSortAlgorithm());
                } else {
                    Assert.assertEquals(FillPlan.Algorithm.SORTED, fill.getAlgorithm());
                    Assert.assertEquals(SortPlan.Algorithm.LIGHT, fill.getSortAlgorithm());
                }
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |  2 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - stride: 1h
                                  fill: [PREV]
                              1 - stride: 1h
                                  keys: [ts, sym]
                                  values: [first(i) AS f]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(prevRows);
            assertQuery(streamed)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Fill              |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |  2 |   └─Table Scan    | a     |       1 |
                            --------------------------------------------
                            
                              0 - stride: 1h
                                  fill: [PREV]
                              1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, sym]
                                  values: [first(i) AS f]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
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
                    .withBatchPlanContaining("Sort", "keys: [ts, sym]", "Fill")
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |* 2 |   └─Frame Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - stride: 1h
                                  fill: [NULL]
                              1 - stride: 1h
                                  keys: [ts, sym]
                                  values: [first(i) AS f]
                                  align: first observation
                              2 - filter: sym = 'S'
                                  selectivity: at least 2 of 3 sampled rows, threshold 1/4
                            
                            Note
                              - output ordered by ts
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
    public void testDistinctAndGroupByStreamInDescendingOrder() throws Exception {
        // the batch engine groups the rows of a backward scan as they come, so the newest groups come first
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT (x / 2 * 1_000_000)::TIMESTAMP, x, x / 2 FROM long_sequence(100_001)");
            assertBatchStreams("SELECT DISTINCT ts FROM t ORDER BY ts DESC LIMIT 2", """
                    ts
                    1970-01-01T13:53:20.000000Z
                    1970-01-01T13:53:19.000000Z
                    """);
            assertBatchStreams("SELECT ts, sum(x) FROM t GROUP BY ts ORDER BY ts DESC LIMIT 2", """
                    ts\tsum
                    1970-01-01T13:53:20.000000Z\t200001
                    1970-01-01T13:53:19.000000Z\t199997
                    """);
            assertBatchStreams("SELECT ts, y, count() c FROM t GROUP BY ts, y ORDER BY ts DESC LIMIT 2", """
                    ts\ty\tc
                    1970-01-01T13:53:20.000000Z\t50000\t2
                    1970-01-01T13:53:19.000000Z\t49999\t2
                    """);
        });
    }

    @Test
    public void testIndexKeysReadInDescendingOrder() throws Exception {
        // the batch engine merges the rows of several keys backward, from the index where they are few and from the page
        // frames where they are many, so an ORDER BY ts DESC needs no sort
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL INDEX, x INT) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("""
                    INSERT INTO t
                    SELECT (x * 1_000_000)::TIMESTAMP, CASE WHEN x % 5_000 = 0 THEN 'a1' WHEN x % 5_000 = 1 THEN 'a2' ELSE 'b' END, x
                    FROM long_sequence(20_000)""");
            execute("CREATE TABLE k (s SYMBOL)");
            execute("INSERT INTO k VALUES ('a1'), ('a2')");
            final String few = """
                    s\tx
                    a1\t20000
                    a2\t15001
                    a1\t15000
                    a2\t10001
                    a1\t10000
                    a2\t5001
                    a1\t5000
                    a2\t1
                    """;
            final String two = """
                    s\tx
                    a1\t20000
                    a2\t15001
                    """;
            for (String filter : new String[]{"s IN ('a1', 'a2')", "s != 'b'", "s LIKE 'a%'", "s IN (SELECT s FROM k)"}) {
                assertBatchReadsInOrder("SELECT s, x FROM t WHERE " + filter + " ORDER BY ts DESC", "Index Scan", few);
                assertBatchReadsInOrder("SELECT s, x FROM t WHERE " + filter + " ORDER BY ts DESC LIMIT 2", "Index Scan", two);
                assertBatchReadsInOrder("SELECT count() c, max(x) m FROM (SELECT * FROM t WHERE " + filter + " AND x > 1 ORDER BY ts DESC LIMIT 3)",
                        "Index Scan", "c\tm\n3\t20000\n");
            }
            final String many = """
                    s\tx
                    a1\t5000
                    b\t4999
                    """;
            for (String filter : new String[]{"s IN ('a1', 'b')", "s != 'a2'", "s ~ '1|b'"}) {
                assertBatchReadsInOrder("SELECT s, x FROM t WHERE " + filter + " AND x < 5_001 ORDER BY ts DESC LIMIT 2", "Frame Scan", many);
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
                    if (isBatchEngine()) {
                        Assert.assertEquals(FillPlan.Algorithm.INPUT_ORDER, fill.getAlgorithm());
                        Assert.assertNull(fill.getSortAlgorithm());
                    } else {
                        Assert.assertEquals(FillPlan.Algorithm.SORTED, fill.getAlgorithm());
                        Assert.assertEquals(algorithm, fill.getSortAlgorithm());
                    }
                });
                assertQuery(sorted)
                        .noLeakCheck()
                        .withBatchPlanContaining("Fill", "Group By", "Asof Join Frame Lookup")
                        .assertsPlanContaining(sorts[i]);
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
                    .withBatchPlanContaining("Hash Join", "Hash Build", "Stream Group By")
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
                            Assert.assertEquals(
                                    isBatchEngine() && !isFullFat ? JoinInput.Algorithm.LIGHT_HASH : JoinInput.Algorithm.HASH,
                                    step.getAlgorithm()
                            );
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
            if (isBatchEngine()) {
                assertSwappableJoinTableMatchesBatch();
            } else {
                assertQuery("c")
                        .timestamp("ts")
                        .expectSize()
                        .returns(RESORTED_JOIN_ROWS);
            }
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
                    .withBatchPlanContaining("Hash Left Join", "Shared Result #1", "Shared Read #1")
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
                    .withBatchPlanContaining("Record Projection", "Shared Result #1")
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
                        .withBatchPlanContaining("Record Projection", "Shared Result #1")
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x]
                                  timestamp: ts
                              1 - filter: x > 0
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
            final LatestByPlan.Algorithm expectedAlgorithm = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                    ? LatestByPlan.Algorithm.COPY
                    : LatestByPlan.Algorithm.MATERIALIZED;
            assertPlanned(engine, sqlExecutionContext, latest, LatestByPlan.class,
                    latestBy -> Assert.assertEquals(expectedAlgorithm, latestBy.getAlgorithm()));
            assertPlanned(engine, sqlExecutionContext, latest, JoinPlan.class,
                    join -> Assert.assertTrue(join.getOrderedInputs().getQuick(1).isMasterOrderLost()));
            assertPlanned(engine, sqlExecutionContext, latest + " ORDER BY x", JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            assertQuery(latest + " ORDER BY x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("Sort")
                    .withBatchPlanContaining("Latest By", "Hash Join")
                    .withBatchPlanNotContaining("Sort")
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
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation               | Table | Workers |
                            --------------------------------------------------
                            |  0 | Projection              |       |       1 |
                            |* 1 | └─Hash Join             |       |       1 |
                            |  2 |   ├─Table Scan          | t     |       1 |
                            |  3 |   └─Hash Build          |       |       1 |
                            |  4 |     └─Projection        |       |       1 |
                            |  5 |       └─Stream Group By |       |       1 |
                            |  6 |         └─Table Scan    | t     |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [a.x, s.s, s.c]
                              1 - condition: a.ts = s.ts
                              4 - columns: [ts, s, current_schemas(true) AS c]
                              5 - keys: [ts]
                                  values: [sum(x) AS s]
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | u     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.x, b.y]
                              1 - condition: a.x = b.x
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
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | u     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [x, y]
                              1 - columns: [a.x, b.y, a.ts]
                              2 - condition: a.x = b.x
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - limit: 2
                              1 - filter: x > 1
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ---------------------------------------------------------
                            | Id | Operation              | Table         | Workers |
                            ---------------------------------------------------------
                            |  0 | Projection             |               |       1 |
                            |  1 | └─Markout Horizon Join |               |       1 |
                            |  2 |   ├─Table Scan         | orders        |       1 |
                            |  3 |   └─Projection         |               |       1 |
                            |  4 |     └─Function Scan    | long_sequence |       1 |
                            ---------------------------------------------------------
                            
                              0 - columns: [orders.id, orders.order_ts + offsets.usec_offs AS ts]
                              3 - columns: [1000000 * (x - 1) AS usec_offs]
                              4 - count: 2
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
                    .withBatchPlan("""
                            ----------------------------------------------------------
                            | Id | Operation               | Table         | Workers |
                            ----------------------------------------------------------
                            |  0 | Sort                    |               |       1 |
                            |  1 | └─Projection            |               |       1 |
                            |  2 |   └─Cross Join          |               |       1 |
                            |  3 |     ├─Limit             |               |       1 |
                            |  4 |     │ └─Table Scan      | orders        |       1 |
                            |  5 |     └─Build             |               |       1 |
                            |  6 |       └─Projection      |               |       1 |
                            |  7 |         └─Function Scan | long_sequence |       1 |
                            ----------------------------------------------------------
                            
                              0 - keys: [ts]
                              1 - columns: [o.id, o.order_ts + offsets.usec_offs AS ts]
                              3 - limit: 2
                              4 - order: order_ts desc
                              6 - columns: [1000000 * (x - 1) AS usec_offs]
                              7 - count: 2
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ---------------------------------------------------------
                            | Id | Operation              | Table         | Workers |
                            ---------------------------------------------------------
                            |  0 | Projection             |               |       1 |
                            |  1 | └─Markout Horizon Join |               |       1 |
                            |  2 |   ├─Sort               |               |       1 |
                            |  3 |   │ └─Table Scan       | orders        |       1 |
                            |  4 |   └─Projection         |               |       1 |
                            |  5 |     └─Function Scan    | long_sequence |       1 |
                            ---------------------------------------------------------
                            
                              0 - columns: [o.id, o.ts2 + offsets.usec_offs AS ts]
                              2 - keys: [ts2]
                              4 - columns: [1000000 * (x - 1) AS usec_offs]
                              5 - count: 2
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
                    .withBatchPlanContaining("Sort", "Cross Join")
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
                    .withBatchPlanContaining("Markout Horizon Join", "Sort")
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
                    .withBatchPlanContaining("Sort", "Cross Join")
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
                    .withBatchPlan("""
                            -----------------------------------------------------------
                            | Id | Operation                | Table         | Workers |
                            -----------------------------------------------------------
                            |  0 | Limit                    |               |       1 |
                            |  1 | └─Projection             |               |       1 |
                            |  2 |   └─Markout Horizon Join |               |       1 |
                            |  3 |     ├─Table Scan         | orders        |       1 |
                            |  4 |     └─Projection         |               |       1 |
                            |  5 |       └─Function Scan    | long_sequence |       1 |
                            -----------------------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [orders.id, orders.order_ts, orders.order_ts + offsets.usec_offs AS ts]
                              4 - columns: [1000000 * (x - 1) AS usec_offs]
                              5 - count: 2
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [dateadd('d', 1, ts) AS d, x]
                            
                            Note
                              - output ordered by d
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [dateadd('d', 1, ts) AS d, x]
                              1 - order: ts desc
                            
                            Note
                              - output ordered by d desc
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
                    .withBatchPlanContaining("Stream Group By")
                    .withBatchPlanNotContaining("Sort", "Top K")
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
                    .withBatchPlanContaining("Stream Group By")
                    .withBatchPlanNotContaining("Sort", "Top K")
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
                        .withBatchPlanContaining("Sort", "keys: [y]")
                        .returns(longSequenceRows(arithmetic));
            }
            execute("CREATE TABLE n (v LONG)");
            execute("INSERT INTO n VALUES (3), (NULL), (1), (9_223_372_036_854_775_800), (9_223_372_036_854_775_805)");
            assertQuery("SELECT v + 10 w FROM (SELECT v FROM n ORDER BY v LIMIT 10) ORDER BY w")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("keys: [v]")
                    .withPlanContaining("keys: [w]")
                    .withBatchPlanContaining("Sort", "keys: [w]", "Top K", "keys: [v]")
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
                    .withBatchPlanContaining("Sort", "keys: [w desc]", "Top K", "keys: [v]")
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
                    .withBatchPlanContaining("Sort", "keys: [d]")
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | b     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.ts, a.k, b.v]
                              1 - condition: a.k = b.k
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Sort                  |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |  2 |   └─Window            |       |       1 |
                            |  3 |     └─Stream Group By |       |       1 |
                            |  4 |       └─Table Scan    | t     |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [sx desc]
                              1 - columns: [ts, sx, s]
                              2 - functions: [sum(sx) AS s]
                                  order by: [ts]
                                  frame: range between 1h preceding and current row
                              3 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(x) AS sx]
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
                    .withBatchPlanContaining("Limit", "limit: -1", "Stream Group By")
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
                    .withBatchPlanContaining("Limit", "limit: -2", "Filter", "Stream Group By")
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
                    .withBatchPlanContaining("Cross Join", "Build", "Stream Group By")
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
            assertQuery(last).noLeakCheck().noRandomAccess().withPlanContaining("Materialize")
                    .withBatchPlanContaining("Limit", "limit: -1", "Cross Join", "Stream Group By", "Record Projection").returns("s\tr\n");
            // a non-deterministic m stays the master the CROSS join reads once, so the join copies the rows of b and c,
            // which it reads again for every row of m
            final String cached = "SELECT m.ts, b.x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM (SELECT * FROM t WHERE rnd_int(1, 2, 0) > 0) m"
                    + " CROSS JOIN u b JOIN u c ON b.x = c.y";
            assertPlanned(engine, sqlExecutionContext, cached, JoinPlan.class, join -> {
                Assert.assertTrue(PhysicalProperties.isKnownEmpty(join));
                Assert.assertFalse(join.walkTopDown(plan -> plan instanceof JoinPlan && plan.getOutputCopy() == RowCopy.JOIN_CACHE ? TreeWalk.STOP : TreeWalk.CONTINUE));
            });
            assertQuery(cached).noLeakCheck().noRandomAccess().timestamp("ts").withPlanContaining("Materialize")
                    .withBatchPlanContaining("Cross Join", "Hash Join", "Record Projection").returns("ts\tx\tr\n");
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
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Top K              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Left Join |       |       1 |
                            |  3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | u     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [ts desc, y]
                                  limit: 3
                              1 - columns: [a.ts, a.x, u.x AS x1, u.y]
                              2 - condition: a.x = u.x
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
            for (String[] query : new String[][]{
                    {"SELECT DISTINCT b.k FROM %s ASOF JOIN b", "62"},
                    {"SELECT DISTINCT a.k, b.k FROM %s ASOF JOIN b ORDER BY 1", "67"},
                    {"SELECT a.k, sum(b.v) s FROM %s ASOF JOIN b GROUP BY a.k ORDER BY s", "65"},
                    {"SELECT * FROM (SELECT a.ts, b.v FROM %s ASOF JOIN b LIMIT 2) ORDER BY ts", "74"}
            }) {
                assertBatchSortsJoinSide(
                        query[0].formatted("(SELECT * FROM a ORDER BY ts DESC) a"),
                        Integer.parseInt(query[1]),
                        left,
                        query[0].formatted("a")
                );
            }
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
            final String descendingBatchStream = """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Limit             |       |       1 |
                    |  1 | └─Stream Group By |       |       1 |
                    |  2 |   └─Table Scan    | t     |       1 |
                    --------------------------------------------
                    
                      0 - limit: 3
                      1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                          values: [count() AS c, sum(x) AS sx]
                      2 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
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
                    .withBatchPlan(descendingBatchStream)
                    .returns(descendingRows);
            assertQuery("WITH s AS (SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1h) SELECT * FROM s ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan(descendingStream)
                    .withBatchPlan(descendingBatchStream)
                    .returns(descendingRows);
            assertQuery("SELECT * FROM (SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1h) ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .noRandomAccess()
                    .withPlan(descendingStream)
                    .withBatchPlan(descendingBatchStream)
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
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Limit             |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |  2 |   └─Table Scan    | t     |       1 |
                            --------------------------------------------
                            
                              0 - limit: 3
                              1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [count() AS c, sum(x) AS sx]
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Sort              |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |  2 |   └─Table Scan    | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [sx desc]
                              1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [count() AS c, sum(x) AS sx]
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
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Limit             |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |  2 |   └─Table Scan    | t     |       1 |
                            --------------------------------------------
                            
                              0 - limit: 3
                              1 - keys: [ts]
                                  values: [count() AS c]
                              2 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Top K                 |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Hash Left Join    |       |       1 |
                            |  3 |     ├─Stream Group By |       |       1 |
                            |  4 |     │ └─Table Scan    | t     |       1 |
                            |  5 |     └─Hash Build      |       |       1 |
                            |  6 |       └─Table Scan    | u     |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [ts desc, y]
                                  limit: 3
                              1 - columns: [v.ts, v.sx, u.y]
                              2 - condition: v.sx = u.x
                              3 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(x) AS sx]
                              4 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Sort                       |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |  2 |   └─Asof Join Frame Lookup |       |       1 |
                            |  3 |     ├─Sort                 |       |       1 |
                            |  4 |     │ └─Table Scan         | t     |       1 |
                            |  5 |     └─Table Scan           | u     |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [x]
                              1 - columns: [a.x, u.y]
                              3 - keys: [ts2]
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Sample By    |       |       1 |
                            |* 1 | └─Frame Scan | a     |       1 |
                            ---------------------------------------
                            
                              0 - stride: 1h
                                  keys: [ts, sym]
                                  values: [first(i) AS f, last(i) AS l]
                                  align: first observation
                              1 - filter: sym = 'S'
                                  selectivity: at least 2 of 3 sampled rows, threshold 1/4
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Sample By    |       |       1 |
                            |  1 | └─Table Scan | a     |       1 |
                            ---------------------------------------
                            
                              0 - stride: 1h
                                  keys: [ts, sym]
                                  values: [first(i) AS f]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |  2 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - fill: [LINEAR]
                              1 - stride: 1h
                                  keys: [ts]
                                  values: [first(i) AS f]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |  2 |   └─Table Scan | a     |       1 |
                            -----------------------------------------
                            
                              0 - fill: [LINEAR, 42]
                              1 - stride: 1h
                                  keys: [ts]
                                  values: [first(i) AS f, last(i) AS l]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |  0 | Table Scan | t     |       1 |
                            -------------------------------------
                            
                              0 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [x]
                              1 - columns: [x, timestamp_sequence(0, 1) AS v]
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [ts, x]
                                  limit: 1, 3
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | u     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s desc]
                                  limit: 2
                                  keys: [x]
                            
                            Note
                              - operation 0 fuses partition merge into top-N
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [x desc]
                                  limit: 2
                              1 - filter: x > 1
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
                    .withBatchPlanContaining("Sort", "keys: [y desc, n]")
                    .returns("x\ty\tn\tr\n");
            assertQuery(single).noLeakCheck().returns("x\tr\n");
            assertQuery(emptyMaster).noLeakCheck().returns("x\tr\n");
            final String rightJoined = "SELECT * FROM (SELECT a.x, u.y, a.r FROM (SELECT x, information_schema._pg_expandarray(ARRAY[1.0]) r FROM t) a RIGHT JOIN u ON a.x = u.x) ORDER BY y";
            if (isBatchEngine()) {
                // BATCH sorts RECORD columns via KeptRecords (PlanToFactoryRules.isBatchRecordCopy).
                assertQuery(rightJoined)
                        .noLeakCheck()
                        .returns("""
                                x\ty\tr
                                null\t1\t
                                null\t2\t
                                null\t3\t
                                null\t4\t
                                null\t5\t
                                null\t6\t
                                null\t7\t
                                null\t8\t
                                null\t9\t
                                null\t10\t
                                null\t11\t
                                null\t12\t
                                """);
            } else {
                assertException(rightJoined, rightJoined.indexOf("information_schema"), "cannot sort rows with a RECORD column [column=r]");
            }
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
                    .withBatchPlanContaining("Sort", "keys: [s desc]", "Stream Group By")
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
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Group By           |       |       1 |
                            |* 2 |   └─Hash Left Join   |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |  4 |     │ ├─Table Scan   | f     |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |  6 |     │   └─Table Scan | s     |       1 |
                            |  7 |     └─Hash Build     |       |       1 |
                            |  8 |       └─Table Scan   | d     |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [t]
                              1 - keys: [timestamp_floor('1d', s.ts) AS t]
                                  values: [count() AS n, sum(f.v) AS v, sum(d.w) AS w]
                              2 - condition: s.k = d.k
                              3 - condition: s.k = f.k
                            
                            Note
                              - output ordered by t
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
                    .withBatchPlanContaining("Sort", "Group By")
                    .withBatchPlanNotContaining("Stream Group By")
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
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Stream Group By    |       |       1 |
                            |* 1 | └─Hash Left Join   |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |  3 |   │ ├─Table Scan   | f     |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | d     |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |  7 |     └─Table Scan   | d     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [timestamp_floor('1d', f.ts) AS t]
                                  values: [count() AS n, sum(f.v) AS v, sum(d.w) AS w]
                              1 - condition: f.k = e.k
                              2 - condition: f.k = d.k
                            
                            Note
                              - output ordered by t
                            """)
                    .returns(streamed);
            // a filter leaves the rows of f unknown, so the join picks its build side at execution
            assertQuery("SELECT timestamp_floor('1d', f.ts) t, count() n, sum(f.v) v, sum(d.w) w FROM (SELECT * FROM f WHERE v > 0) f"
                    + " JOIN d ON d.k = f.k LEFT JOIN d e ON e.k = f.k GROUP BY t ORDER BY t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("t")
                    .withPlanNotContaining("Stream")
                    .withBatchPlanContaining("Sort", "Group By")
                    .withBatchPlanNotContaining("Stream Group By")
                    .returns(streamed);
            // a LEFT join hashes its slave however many rows it holds, so nothing is pinned for the GROUP BY to stream
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                assertQuery("SELECT timestamp_floor('1d', s.ts) t, count() n, sum(f.v) v FROM s LEFT JOIN f ON f.k = s.k GROUP BY t ORDER BY t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("t")
                        .withPlanContaining("Stream Group By", "Hash Left Outer Join Light")
                        .withBatchPlanContaining("Stream Group By", "Hash Left Join")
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
                    .withBatchPlanContaining("Stream Group By", "Latest By")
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
                assertQuery(sql).noLeakCheck().noRandomAccess().timestamp("t").withPlanContaining("Stream Group By")
                        .withBatchPlanContaining("Stream Group By").returns(rows);
                execute("INSERT INTO d SELECT (100 + x)::INT, x FROM long_sequence(46)");
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().timestamp("t").returns(rows);
                execute("INSERT INTO d VALUES (200, 1)");
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("a plan that pins the larger input as the build must ask for a recompile");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "row count has changed [table=d]");
                }
            }
            assertQuery(sql).noLeakCheck().expectSize().timestamp("t").withPlanNotContaining("Stream")
                    .withBatchPlanContaining("Sort", "Group By").withBatchPlanNotContaining("Stream Group By").returns(rows);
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
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                              1 - keys: [k]
                                  values: [sum(a) AS s]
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
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - values: [count() AS c]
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
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Group By       |       |       1 |
                            |  1 | └─Sort         |       |       1 |
                            |  2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - values: [string_agg(k::STRING, ',') AS s, array_agg(a::DOUBLE) AS arr]
                              1 - keys: [b]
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
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Window           |       |       1 |
                            |  2 |   └─Projection     |       |       1 |
                            |  3 |     └─Sort         |       |       1 |
                            |  4 |       └─Table Scan | x     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [ts, a, s]
                              1 - functions: [sum(a) AS s]
                                  frame: rows between 1 preceding and current row
                              2 - columns: [ts, a]
                              3 - keys: [b]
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | b     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | a     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.ts, a.k, b.v]
                              1 - condition: a.k = b.k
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
            final String expected = """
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
                    """;
            assertQuery("SELECT a.k, l.tw FROM t a CROSS JOIN LATERAL (SELECT twap(x, ts) tw FROM ((SELECT * FROM t) TIMESTAMP(ts)) b WHERE b.k = a.k) l ORDER BY a.ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(expected);
            final String unorderedDeclared = "SELECT a.k, l.tw FROM t a CROSS JOIN LATERAL (SELECT twap(x, ts) tw FROM ((SELECT * FROM t ORDER BY x) TIMESTAMP(ts)) b WHERE b.k = a.k) l ORDER BY a.ts";
            if (isBatchEngine()) {
                // BATCH's TimeOrder pass sorts a TIMESTAMP(ts)-declared input for twap().
                assertQuery(unorderedDeclared)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
            } else {
                assertQuery(unorderedDeclared)
                        .noLeakCheck()
                        .fails(53, "twap() requires the base query to provide ascending designated timestamp order");
            }
        });
    }

    @Test
    public void testTimestampOrderValidation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String left = "left side of time series join doesn't have ASC timestamp order";
            final String right = "right side of time series join doesn't have ASC timestamp order";
            final String descending = "(SELECT * FROM t ORDER BY ts DESC)";
            for (String[] join : new String[][]{
                    {"SELECT * FROM %s a ASOF JOIN t b", "51", left},
                    {"SELECT * FROM t a LT JOIN %s b", "18", right},
                    {"SELECT * FROM t a SPLICE JOIN %s b", "18", right},
                    {"SELECT * FROM %s a SPLICE JOIN (SELECT * FROM t LIMIT 3) b", "51", left},
                    {"SELECT t.ts, sum(b.x) FROM t WINDOW JOIN %s b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW", "29", right},
                    {"SELECT first(b.x) FROM %s a HORIZON JOIN t b RANGE FROM 0s TO 0s STEP 1s AS h", "60", left},
                    {"SELECT first(b.x) FROM t a HORIZON JOIN %s b RANGE FROM 0s TO 0s STEP 1s AS h", "27", right}
            }) {
                assertBatchSortsJoinSide(join[0].formatted(descending), Integer.parseInt(join[1]), join[2], join[0].formatted("t"));
            }
            // a WINDOW JOIN returns the rows of its left side in the order in which they arrive
            final String windowJoin = "SELECT t.ts, sum(b.x) FROM %s t WINDOW JOIN t b RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW";
            assertBatchSortsJoinSide(windowJoin.formatted(descending), 64, left, "SELECT * FROM (" + windowJoin.formatted("t") + ") ORDER BY ts DESC");

            assertQuery("SELECT ts, sparkline(x), twap(x, ts) FROM (SELECT * FROM t ORDER BY ts DESC) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "base query does not provide ASC order over designated TIMESTAMP column");
            assertQuery("SELECT t.ts, sum(y) FROM (SELECT * FROM t ORDER BY ts DESC) t JOIN u ON (x) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "ASC order over TIMESTAMP column is required but not provided");
            assertQuery("SELECT ts, twap(c, ts) FROM (SELECT ts, count() c FROM t GROUP BY ts) SAMPLE BY 1h")
                    .noLeakCheck().fails(0, "base query does not provide designated TIMESTAMP column");

            final String twapArgument = "twap() requires the table's designated timestamp as the second argument";
            final String twapOrder = "twap() requires the base query to provide ascending designated timestamp order";
            final String sparklineOrder = "sparkline() requires the base query to provide ascending designated timestamp order";
            if (isBatchEngine()) {
                // BATCH's TimeOrder pass sorts TIMESTAMP(ts)-declared inputs for twap()/sparkline(),
                // so twap(x, ts) passes order validation and twap(x, ts + 1) rejects its second argument.
                assertQuery("SELECT twap(x, ts), twap(x, ts + 1) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(20, twapArgument);
                assertQuery("SELECT twap(x, x::TIMESTAMP) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, twapArgument);
                TestUtils.assertSqlCursors(engine, sqlExecutionContext,
                        "SELECT sparkline(x) FROM t",
                        "SELECT sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)",
                        LOG, true);
                assertQuery("SELECT ts, twap(x, ts + 1) FROM t SAMPLE BY 1h").noLeakCheck().fails(11, twapArgument);
                TestUtils.assertSqlCursors(engine, sqlExecutionContext,
                        "SELECT ts, sparkline(x) FROM t SAMPLE BY 1h",
                        "SELECT ts, sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts) SAMPLE BY 1h",
                        LOG, true);
            } else {
                assertQuery("SELECT twap(x, ts), twap(x, ts + 1) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, twapOrder);
                assertQuery("SELECT twap(x, x::TIMESTAMP) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, twapArgument);
                assertQuery("SELECT sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts)").noLeakCheck().fails(7, sparklineOrder);
                assertQuery("SELECT ts, twap(x, ts + 1) FROM t SAMPLE BY 1h").noLeakCheck().fails(11, twapArgument);
                assertQuery("SELECT ts, sparkline(x) FROM (SELECT * FROM t ORDER BY x) TIMESTAMP(ts) SAMPLE BY 1h").noLeakCheck().fails(11, sparklineOrder);
            }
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
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Merge Union All |       |       1 |
                            |  1 | ├─Table Scan    | t     |       1 |
                            |* 2 | └─Table Scan    | t     |       1 |
                            ------------------------------------------
                            
                              0 - order: ts desc
                              1 - order: ts desc
                              2 - filter: x > 2
                                  order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Group By         |       |       1 |
                            |  1 | └─Union All      |       |       1 |
                            |  2 |   ├─Projection   |       |       1 |
                            |  3 |   │ └─Table Scan | s     |       1 |
                            |  4 |   └─Projection   |       |       1 |
                            |  5 |     └─Table Scan | s     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [sym]
                                  values: []
                              2 - columns: [sym::SYMBOL]
                              4 - columns: [sym::SYMBOL]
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Group By         |       |       1 |
                            |* 1 | └─Hash Semi Join |       |       1 |
                            |  2 |   ├─Table Scan   | s     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |  4 |     └─Table Scan | s     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [sym]
                                  values: []
                              1 - condition: sym = right.sym
                            
                            Note
                              - operation 3 keeps the keys of its rows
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Union All    |       |       1 |
                            |  1 | ├─Table Scan | s     |       1 |
                            |  2 | └─Table Scan | s     |       1 |
                            ---------------------------------------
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
            final String asOfBatch = """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Group By                 |       |       1 |
                    |  1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | a     |       1 |
                    |  3 |   └─Table Scan           | b     |       1 |
                    ---------------------------------------------------
                    
                      0 - values: [sum(b.v)]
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
                    .withBatchPlan(asOfBatch)
                    .returns(sum);
            assertQuery("SELECT sum(b.v) FROM a ASOF JOIN (SELECT * FROM b ORDER BY ts DESC) b")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan(asOf)
                    .withBatchPlan(asOfBatch)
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
            assertBatchSortsJoinSide(
                    "SELECT first(a.k), sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC) a ASOF JOIN b",
                    70,
                    left,
                    "SELECT first(a.k), sum(b.v) FROM a ASOF JOIN b"
            );
            assertBatchSortsJoinSide(
                    "SELECT sum(b.v) FROM (SELECT * FROM a ORDER BY ts DESC LIMIT 2) a ASOF JOIN b",
                    66,
                    left,
                    "SELECT sum(b.v) FROM (SELECT * FROM (SELECT * FROM a ORDER BY ts DESC LIMIT 2) ORDER BY ts) a ASOF JOIN b"
            );
            assertBatchSortsJoinSide(
                    "SELECT sum(b.v) FROM (SELECT ts, k, ts + 1 ts2 FROM a ORDER BY ts2 DESC) a ASOF JOIN b",
                    75,
                    left,
                    "SELECT sum(b.v) FROM (SELECT ts, k, ts + 1 ts2 FROM a) a ASOF JOIN b"
            );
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
                    .withBatchPlanContaining("Stream Group By", "Frame Scan")
                    .returns(once);
            assertQuery("SELECT * FROM (SELECT ts, count() c FROM (SELECT ts FROM d WHERE sym IN ('a', 'b') ORDER BY sym, ts LIMIT 10) GROUP BY ts) ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("Stream")
                    .withBatchPlanContaining("Sort", "Group By", "Top K")
                    .withBatchPlanNotContaining("Stream Group By")
                    .returns(once);
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertQuery("SELECT * FROM (SELECT ts, count() c FROM (SELECT d.ts FROM d " + join + " JOIN m ON d.sym = m.sym) GROUP BY ts) ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .withPlanNotContaining("Stream")
                        .withBatchPlanContaining("Sort", "Group By")
                        .withBatchPlanNotContaining("Stream Group By")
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
                    .withBatchPlanContaining("Sort", "Group By", "Union All")
                    .withBatchPlanNotContaining("Stream Group By", "Merge Union All")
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
            assertBatchSortsJoinSide(
                    "SELECT * FROM ((SELECT k, max(ts) ts FROM (SELECT * FROM p ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) a ASOF JOIN t b",
                    106,
                    "left side of time series join doesn't have ASC timestamp order",
                    "SELECT * FROM (SELECT k, max(ts) ts FROM p GROUP BY k ORDER BY ts) a ASOF JOIN t b"
            );
            assertBatchSortsJoinSide(
                    "SELECT ts, sum(d) FROM ((SELECT k, max(ts) ts, sum(d) d FROM (SELECT * FROM p ORDER BY ts DESC) GROUP BY k) TIMESTAMP(ts)) SAMPLE BY 1h",
                    0,
                    "base query does not provide ASC order over designated TIMESTAMP column",
                    "SELECT ts, sum(d) FROM ((SELECT k, max(ts) ts, sum(d) d FROM p GROUP BY k ORDER BY ts) TIMESTAMP(ts)) SAMPLE BY 1h"
            );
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Cached Window  |       |       1 |
                            |  2 |   └─Sample By    |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [ts, c, s]
                              1 - functions: [sum(c) AS s]
                                  order by: [c]
                                  frame: range between unbounded preceding and current row
                              2 - stride: 1d
                                  keys: [ts]
                                  values: [count() AS c]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Top K             |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | ties  |       1 |
                            --------------------------------------------
                            
                              0 - keys: [ts desc, v]
                                  limit: 5
                              1 - columns: [ts, v, rn]
                              2 - functions: [row_number() AS rn]
                                  order by: [ts desc, v]
                                  frame: range between unbounded preceding and current row
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Top K               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Cached Window   |       |       1 |
                            |* 3 |     └─Interval Scan | ties  |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [ts desc, v]
                                  limit: 5
                              1 - columns: [ts, v, rn]
                              2 - functions: [row_number() AS rn]
                                  order by: [ts desc, v]
                                  frame: range between unbounded preceding and current row
                              3 - intervals: ts in [1970-01-01, 1970-01-02)
                                  order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Top K                 |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |  2 |   └─Cached Window     |       |       1 |
                            |  3 |     └─Merge Union All |       |       1 |
                            |  4 |       ├─Table Scan    | ties  |       1 |
                            |  5 |       └─Projection    |       |       1 |
                            |  6 |         └─Table Scan  | ties  |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [ts desc, v]
                                  limit: 5
                              1 - columns: [ts, v, rn]
                              2 - functions: [row_number() AS rn]
                                  order by: [ts desc, v]
                                  frame: range between unbounded preceding and current row
                              3 - order: ts desc
                              4 - order: ts desc
                              5 - columns: [v + 100 AS column, ts]
                              6 - order: ts desc
                            
                            Note
                              - output ordered by ts desc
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
                    .withBatchPlanContaining("Cached Window", "Stream Group By")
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
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |* 3 |     └─Table Scan | d     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [f]
                              1 - columns: [v, f]
                              2 - functions: [last_value(k) AS f]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                              3 - filter: v < 5
                            
                            Note
                              - output ordered by f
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

    /**
     * The footer of a Parquet file may state the order of its rows, by the flag that QuestDB writes or by the sorting
     * columns of its row groups. The batch engine then reads them as they come. A TIMESTAMP clause over a file that states
     * none, whether its rows are in order or not, does not stand for it: a RANGE frame and the first row of a bucket sort.
     */
    @Test
    public void testTimestampClauseOverFileProvesNoOrder() throws Exception {
        inputRoot = root;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE");
            execute("INSERT INTO x VALUES (1, '2024-01-01'), (2, '2024-01-02'), (1, '2024-01-03'), (2, '2024-01-04')");
            execute("CREATE TABLE y (k LONG, ts TIMESTAMP)");
            execute("INSERT INTO y SELECT * FROM x");
            for (String table : new String[]{"x", "y"}) {
                try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = getReader(table)) {
                    PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                    PartitionEncoder.encode(descriptor, path.of(root).concat(table + ".parquet"));
                }
            }
            for (String fixture : new String[]{"empty_row_group_stats.parquet", "row_groups_out_of_order.parquet"}) {
                try (InputStream in = OrderOperatorPlanningTest.class.getResourceAsStream("/parquet-unordered/" + fixture)) {
                    Assert.assertNotNull(in);
                    Files.write(java.nio.file.Path.of(root, fixture), in.readAllBytes());
                }
            }
            final String[][] files = {
                    {"read_parquet('x.parquet')", "true"},
                    {"read_parquet('empty_row_group_stats.parquet')", "true"},
                    {"(read_parquet('x.parquet') TIMESTAMP(ts))", "true"},
                    {"(read_parquet('y.parquet') TIMESTAMP(ts))", "false"},
                    {"(read_parquet('row_groups_out_of_order.parquet') TIMESTAMP(ts))", "false"}
            };
            for (String[] file : files) {
                final boolean isOrdered = Boolean.parseBoolean(file[1]);
                final String window = "SELECT ts, sum(k) OVER (ORDER BY ts RANGE BETWEEN '1' DAY PRECEDING AND CURRENT ROW) s FROM " + file[0] + " ORDER BY ts";
                final String sum = "SELECT ts, sum(k) s, count() c FROM " + file[0] + " SAMPLE BY 2d ORDER BY ts";
                final String first = "SELECT ts, first(k) f, last(k) l FROM " + file[0] + " SAMPLE BY 2d ORDER BY ts";
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    assertPlanned(engine, sqlExecutionContext, window, WindowPlan.class,
                            plan -> Assert.assertEquals(window, isOrdered, plan.getSpecs().getQuick(0).isOrderDelivered()));
                    assertPlanned(engine, sqlExecutionContext, sum, AggregatePlan.class,
                            plan -> Assert.assertNull(sum, PlanShape.find(plan.getChild(), SortPlan.class)));
                    assertPlanned(engine, sqlExecutionContext, first, AggregatePlan.class,
                            plan -> Assert.assertEquals(first, isOrdered, PlanShape.find(plan.getChild(), SortPlan.class) == null));
                    assertQuery(window).noRandomAccess().sizeMayVary().timestamp("ts").returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\t1.0
                            2024-01-02T00:00:00.000000Z\t3.0
                            2024-01-03T00:00:00.000000Z\t3.0
                            2024-01-04T00:00:00.000000Z\t3.0
                            """);
                    assertQuery(sum).noRandomAccess().sizeMayVary().timestamp("ts").returns("""
                            ts\ts\tc
                            2023-12-31T00:00:00.000000Z\t1\t1
                            2024-01-02T00:00:00.000000Z\t3\t2
                            2024-01-04T00:00:00.000000Z\t2\t1
                            """);
                    assertQuery(first).noRandomAccess().sizeMayVary().timestamp("ts").returns("""
                            ts\tf\tl
                            2023-12-31T00:00:00.000000Z\t1\t1
                            2024-01-02T00:00:00.000000Z\t2\t1
                            2024-01-04T00:00:00.000000Z\t2\t2
                            """);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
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
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window       |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, x, s]
                              1 - functions: [sum(x) AS s]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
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
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Projection      |       |       1 |
                            |  1 | └─Cached Window |       |       1 |
                            |  2 |   └─Table Scan  | t     |       1 |
                            ------------------------------------------
                            
                              0 - columns: [ts, x, s]
                              1 - functions: [sum(x) AS s]
                                  order by: [x]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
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
            if (!isBatchEngine()) {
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
            }
            final String ordered = sql + " ORDER BY ts";
            assertPlanned(engine, sqlExecutionContext, ordered, JoinPlan.class,
                    join -> Assert.assertEquals(BuildSide.FIXED_MASTER, join.getOrderedInputs().getQuick(1).getBuildSide()));
            if (!isBatchEngine()) {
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
            } else {
                // The window has no ORDER BY and its rows come from a join, so any numbering of a partition from 1 to its
                // size is right. The batch engine numbers the same joined rows.
                for (String query : new String[]{sql, ordered}) {
                    assertQuery("SELECT k, count() c, count_distinct(rn) numbers, min(rn) low, max(rn) high FROM (" + query + ") ORDER BY k")
                            .noRandomAccess()
                            .returns("""
                                    k\tc\tnumbers\tlow\thigh
                                    1\t10\t10\t1\t10
                                    2\t10\t10\t1\t10
                                    """);
                    assertQuery("SELECT ts, k, v FROM (" + query + ") ORDER BY ts, v")
                            .timestamp("ts")
                            .noRandomAccess()
                            .returns("""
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
                                    1970-01-01T00:00:03.000000Z\t2\t1
                                    1970-01-01T00:00:03.000000Z\t2\t2
                                    1970-01-01T00:00:03.000000Z\t2\t3
                                    1970-01-01T00:00:03.000000Z\t2\t4
                                    1970-01-01T00:00:03.000000Z\t2\t5
                                    1970-01-01T00:00:04.000000Z\t1\t6
                                    1970-01-01T00:00:04.000000Z\t1\t7
                                    1970-01-01T00:00:04.000000Z\t1\t8
                                    1970-01-01T00:00:04.000000Z\t1\t9
                                    1970-01-01T00:00:04.000000Z\t1\t10
                                    """);
                }
            }
        });
    }

    @Test
    public void testBatchDeliveredKeysEliminatesRedundantMultiKeySorts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ts TIMESTAMP, a INT, b INT, c INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                        ('2024-01-01T00:00:00.000000Z', 2, 1, 9, 10),
                        ('2024-01-01T00:10:00.000000Z', 1, 2, 5, 20),
                        ('2024-01-01T00:20:00.000000Z', 1, 1, 8, 30),
                        ('2024-01-01T00:30:00.000000Z', NULL, 1, 3, 40),
                        ('2024-01-01T01:00:00.000000Z', 1, NULL, 7, 50),
                        ('2024-01-01T01:10:00.000000Z', 1, 1, 2, 60),
                        ('2024-01-01T01:20:00.000000Z', 2, 2, 1, 70),
                        ('2024-01-01T01:30:00.000000Z', 2, 1, 4, 80)
                    """);
            execute("CREATE TABLE d (a INT, w LONG)");
            execute("INSERT INTO d VALUES (1, 100), (2, 200)");

            // Multi-key sorts delivered by an inner sort, pinned key, GROUP BY, or order-preserving join:
            // BATCH eliminates the outer sort (INPUT_ORDER); LEGACY keeps its existing sort algorithm unchanged.
            for (String sql : new String[]{
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a, b",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a DESC, b ASC LIMIT 20) ORDER BY a DESC, b ASC",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 ORDER BY a, b",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 ORDER BY b",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a NULLS FIRST, b LIMIT 20) WHERE a = 1 ORDER BY b",
                    "SELECT a, cnt FROM (SELECT a, count() cnt FROM o GROUP BY a LIMIT 20) WHERE a = 1 ORDER BY a",
                    "SELECT a, b, cnt FROM (SELECT a, b, count() cnt FROM o GROUP BY a, b ORDER BY a, b LIMIT 20) WHERE a = 1 ORDER BY b",
                    "SELECT l.a, l.b, l.v, r.w FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) l LEFT JOIN d r ON l.a = r.a ORDER BY l.a, l.b",
            }) {
                assertOuterSortDelivery(sql, false, true);
                assertSameRowsOnBothEngines(sql);
            }
            // Prefix match over inner 3-key sort: BATCH drops the outer sort and preserves the inner c order for (a, b) ties.
            final String prefixSql = "SELECT a, b, c, v FROM (SELECT a, b, c, v FROM o ORDER BY a, b, c LIMIT 20) ORDER BY a, b";
            assertOuterSortDelivery(prefixSql, false, true);
            if (isBatchEngine()) {
                assertQuery(prefixSql).noLeakCheck().noRandomAccess().returns("""
                        a\tb\tc\tv
                        null\t1\t3\t40
                        1\tnull\t7\t50
                        1\t1\t2\t60
                        1\t1\t8\t30
                        1\t2\t5\t20
                        2\t1\t4\t80
                        2\t1\t9\t10
                        2\t2\t1\t70
                        """);
            }

            // Direction mismatches, NULL placements, non-injective projections, and casts MUST NOT drop the outer sort on either engine.
            for (String sql : new String[]{
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a DESC, b DESC",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a ASC, b DESC",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a NULLS LAST, b",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b NULLS LAST LIMIT 20) ORDER BY a, b",
                    "SELECT timestamp_floor('1h', ts) h, b, v FROM (SELECT ts, b, v FROM o ORDER BY ts, b LIMIT 20) ORDER BY h, b",
                    "SELECT a::LONG al, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY al, b",
            }) {
                assertOuterSortDelivery(sql, false, false);
                assertSameRowsOnBothEngines(sql);
            }
        });
    }

    @Test
    public void testBatchDeliveredKeysEliminatesWindowSorts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ts TIMESTAMP, a INT, b INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                        ('2024-01-01T00:00:00.000000Z', 2, 1, 10),
                        ('2024-01-01T00:10:00.000000Z', 1, 2, 20),
                        ('2024-01-01T00:20:00.000000Z', 1, 1, 30),
                        ('2024-01-01T00:30:00.000000Z', NULL, 1, 40),
                        ('2024-01-01T01:00:00.000000Z', 1, NULL, 50),
                        ('2024-01-01T01:10:00.000000Z', 1, 1, 60),
                        ('2024-01-01T01:20:00.000000Z', 2, 2, 70),
                        ('2024-01-01T01:30:00.000000Z', 2, 1, 80)
                    """);
            execute("CREATE TABLE d (a INT, w LONG)");
            execute("INSERT INTO d VALUES (1, 100), (2, 200)");

            // Non-timestamp single-key and multi-key window orders delivered by an inner sort, pinned key, or join:
            // BATCH marks spec.isOrderDelivered() = true; LEGACY stays false.
            for (String sql : new String[]{
                    "SELECT a, v, sum(v) OVER (ORDER BY a) s, rank() OVER (ORDER BY a) r FROM (SELECT a, v FROM o ORDER BY a LIMIT 20)",
                    "SELECT a, b, v, sum(v) OVER (ORDER BY a, b) s, row_number() OVER (ORDER BY a, b) rn FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20)",
                    "SELECT a, b, v, dense_rank() OVER (ORDER BY a DESC, b ASC) dr FROM (SELECT a, b, v FROM o ORDER BY a DESC, b ASC, v LIMIT 20)",
                    "SELECT a, b, v, sum(v) OVER (ORDER BY b) s FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1",
                    "SELECT a, b, v, sum(v) OVER (PARTITION BY a ORDER BY a, b) s FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20)",
                    "SELECT l.a, l.b, r.w, sum(r.w) OVER (ORDER BY l.a, l.b) s FROM (SELECT a, b FROM o ORDER BY a, b LIMIT 20) l LEFT JOIN d r ON l.a = r.a",
            }) {
                assertWindowOrderDelivery(sql, false, true);
                assertSameRowsOnBothEngines(sql);
            }

            // Reversed or mismatched window orders MUST NOT be marked delivered on either engine.
            for (String sql : new String[]{
                    "SELECT a, v, sum(v) OVER (ORDER BY a DESC) s FROM (SELECT a, v FROM o ORDER BY a ASC LIMIT 20)",
                    "SELECT a, b, v, sum(v) OVER (ORDER BY a, b DESC) s FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20)",
                    "SELECT timestamp_floor('1h', ts) h, b, v, sum(v) OVER (ORDER BY h, b) s FROM (SELECT ts, b, v FROM o ORDER BY ts, b LIMIT 20)",
            }) {
                assertWindowOrderDelivery(sql, false, false);
                assertSameRowsOnBothEngines(sql);
            }
        });
    }

    @Test
    public void testBatchDeliveredWindowOrderMatchesLegacyFloatPeerComparison() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f (ts TIMESTAMP, p INT, d DOUBLE, f FLOAT, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO f VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, NULL, NULL, 1),
                        ('2024-01-01T00:01:00.000000Z', 1, -0.0, -0.0f, 2),
                        ('2024-01-01T00:02:00.000000Z', 1, 0.0, 0.0f, 3),
                        ('2024-01-01T00:03:00.000000Z', 1, 1.0, 1.0f, 4),
                        ('2024-01-01T00:04:00.000000Z', 1, 1.000000000001, 1.0f, 5),
                        ('2024-01-01T00:05:00.000000Z', 1, 1.0001, 1.0001f, 6),
                        ('2024-01-01T00:06:00.000000Z', 2, NULL, NULL, 7),
                        ('2024-01-01T00:07:00.000000Z', 2, -0.0, -0.0f, 8),
                        ('2024-01-01T00:08:00.000000Z', 2, 0.0, 0.0f, 9),
                        ('2024-01-01T00:09:00.000000Z', 2, 1.0, 1.0f, 10),
                        ('2024-01-01T00:10:00.000000Z', 2, 1.000000000001, 1.0000001f, 11),
                        ('2024-01-01T00:11:00.000000Z', 2, 2.0, 2.0f, 12)
                    """);
            // On BATCH, the inner ORDER BY delivers the window order, while LEGACY runs CACHED and compares
            // floating-point peers with SQL tolerance (-0.0 == +0.0, |a - b| <= 1e-10, NaN/Inf).
            // For ORDER BY d, k / ORDER BY f, k, LEGACY sorts -0.0 < +0.0 (Double/Float.compare: k = 2, 8, 3, 9),
            // whereas BATCH follows SQL-standard -0.0 == +0.0 and breaks ties by k (k = 2, 3, 8, 9) while preserving
            // raw sign bits and identical window peer values (see AdaptiveWindowTest#testMixedWindowAndExactPeersParity).
            for (String sql : new String[]{
                    "SELECT k, d, rank() OVER (ORDER BY d) r, dense_rank() OVER (ORDER BY d) dr FROM (SELECT k, d FROM f ORDER BY d, k LIMIT 20)",
                    "SELECT k, f, rank() OVER (ORDER BY f) r, dense_rank() OVER (ORDER BY f) dr FROM (SELECT k, f FROM f ORDER BY f, k LIMIT 20)",
                    "SELECT k, p, d, rank() OVER (PARTITION BY p ORDER BY d) r, dense_rank() OVER (PARTITION BY p ORDER BY d) dr FROM (SELECT k, p, d FROM f ORDER BY d, k LIMIT 20)",
                    "SELECT k, p, f, rank() OVER (PARTITION BY p ORDER BY f) r, dense_rank() OVER (PARTITION BY p ORDER BY f) dr FROM (SELECT k, p, f FROM f ORDER BY f, k LIMIT 20)",
            }) {
                assertWindowOrderDelivery(sql, false, true);
                final String legacyCanonical = canonicalizeSignedZeroWindowSql(sql);
                assertSameRowsCanonicalSignedZero(sql, legacyCanonical, true);
            }
            // Running sum uses a ROWS frame, so its tie accumulation order follows the sort key (-0.0 == +0.0 on BATCH,
            // breaking ties by k as k = 2, 3, 8, 9 -> s = 10, 13, 21, 30, matching LEGACY with canonicalized +0.0).
            final String runningSumSql = "SELECT k, d, rank() OVER (ORDER BY d) r, sum(k) OVER (ORDER BY d) s FROM (SELECT k, d FROM f ORDER BY d, k LIMIT 20)";
            assertWindowOrderDelivery(runningSumSql, false, true);
            assertSameRowsCanonicalSignedZero(runningSumSql, canonicalizeSignedZeroWindowSql(runningSumSql), false);
            for (String sql : new String[]{
                    "SELECT k, p, d, rank() OVER (ORDER BY p, d) r, dense_rank() OVER (ORDER BY p, d) dr FROM (SELECT k, p, d FROM f ORDER BY p, d, k LIMIT 20)",
                    "SELECT k, d, rank() OVER (ORDER BY d) r, dense_rank() OVER (ORDER BY d) dr FROM ("
                            + "SELECT k, CASE WHEN k = 1 THEN NULL WHEN k = 2 THEN -1.0/0.0 WHEN k = 3 THEN 1.0/0.0 ELSE d END d FROM f ORDER BY d, k LIMIT 20)",
            }) {
                assertWindowOrderDelivery(sql, false, true);
                assertSameRowsOnBothEngines(sql);
            }
            // StorageOrder on DOUBLE delivers order on BATCH alone (OrderSource.BATCH_INPUT), so both engines use
            // tolerant comparison; designated timestamp delivers on both engines (OrderSource.INPUT).
            execute("CREATE TABLE fs (k INT, d DOUBLE)");
            execute("INSERT INTO fs VALUES (1, NULL), (2, -0.0), (3, 0.0), (4, 1.0), (5, 1.000000000001), (6, 2.0)");
            engine.setStorageOrderOverride((token, table, order) -> {
                if (token.getTableName().equals("fs")) {
                    order.clear();
                    order.add(table.getColumnIndex("d"), false);
                    order.setGlobal(true);
                }
            });
            try {
                for (String sql : new String[]{
                        "SELECT k, d, rank() OVER (ORDER BY d) r, dense_rank() OVER (ORDER BY d) dr FROM fs ORDER BY d",
                        "SELECT k, d, rank() OVER (ORDER BY d) r, dense_rank() OVER (ORDER BY d) dr FROM fs",
                }) {
                    assertWindowOrderDelivery(sql, false, true);
                    assertSameRowsOnBothEngines(sql);
                }
            } finally {
                engine.setStorageOrderOverride(null);
            }
            final String tsDeliveredSql = "SELECT k, ts, rank() OVER (ORDER BY ts) r, dense_rank() OVER (ORDER BY ts) dr FROM f";
            assertWindowOrderDelivery(tsDeliveredSql, true, true);
            assertSameRowsOnBothEngines(tsDeliveredSql);
        });
    }

    @Test
    public void testBatchOrderKeysAcrossPlanNodesAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ts TIMESTAMP, s SYMBOL INDEX, a INT, b INT, d DOUBLE, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x', 2, 1, 1.0, 10),
                        ('2024-01-01T00:10:00.000000Z', 'y', 1, 2, 1.0, 20),
                        ('2024-01-01T00:20:00.000000Z', 'x', 1, 1, 2.0, 30),
                        ('2024-01-01T01:00:00.000000Z', 'y', 1, 1, 2.0, 40),
                        ('2024-01-01T01:10:00.000000Z', 'x', 2, 2, 3.0, 50),
                        ('2024-01-02T00:00:00.000000Z', 'z', 2, 1, 3.0, 60)
                    """);
            execute("CREATE TABLE r (ts TIMESTAMP, a INT, w LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO r VALUES
                        ('2024-01-01T00:05:00.000000Z', 1, 100),
                        ('2024-01-01T00:25:00.000000Z', 2, 200),
                        ('2024-01-01T01:05:00.000000Z', 1, 300),
                        ('2024-01-02T00:05:00.000000Z', 3, 400)
                    """);
            execute("CREATE TABLE d (a INT, w LONG)");
            execute("INSERT INTO d VALUES (1, 100), (2, 200)");

            // GuardedReadPlan: OrderKeys walks both open and filtered branches via pooled scratch without allocation.
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-01T00:15:00.000000Z");
            final String guardedSql = "SELECT l.ts, l.a, rr.w FROM o l LEFT JOIN r rr ON l.a = rr.a WHERE rr.ts >= $1 ORDER BY l.ts";
            assertSameRowsOnBothEngines(guardedSql);
            final String guardedRightSql = "SELECT l.a, rr.ts, rr.w FROM d l LEFT JOIN r rr ON l.a = rr.a WHERE rr.ts >= $1 ORDER BY l.a, rr.ts";
            assertPlanned(engine, sqlExecutionContext, guardedRightSql, GuardedReadPlan.class, guarded -> {
                final int tsId = guarded.getOutput().getTimestampColumnId();
                Assert.assertTrue(tsId >= 0);
                final IntList colIds = new IntList(2);
                colIds.add(tsId);
                final ObjList<SortDirection> asc = new ObjList<>(2);
                asc.add(SortDirection.ASCENDING);
                final ObjList<SortDirection> desc = new ObjList<>(1);
                desc.add(SortDirection.DESCENDING);
                // Directly exercise PhysicalProperties.deliveredKeys -> case GuardedReadPlan -> OrderKeys.scratch(depth + 1).
                Assert.assertEquals(1, PhysicalProperties.deliveredKeys(guarded, colIds, asc, OrderProof.NONE));
                Assert.assertEquals(-1, PhysicalProperties.deliveredKeys(guarded, colIds, desc, OrderProof.NONE));
                final int otherColId = guarded.getOutput().getColumnId(guarded.getOutput().getTimestampIndex() == 0 ? 1 : 0);
                colIds.add(otherColId);
                asc.add(SortDirection.ASCENDING);
                Assert.assertEquals(1, PhysicalProperties.deliveredKeys(guarded, colIds, asc, OrderProof.NONE));
            });
            assertSameRowsOnBothEngines(guardedRightSql);

            // Trailing PINNED key after monotone computed expression (Finding #15): LIMIT keeps WHERE b = 1 above the
            // ProjectPlan so b is pinned when OrderKeys.moveThrough(ProjectPlan) truncates after timestamp_floor; BATCH drops outer sort.
            final String trailingPinnedSql = "SELECT h, b, v FROM (SELECT timestamp_floor('1h', ts) h, b, v FROM o LIMIT 20) WHERE b = 1 ORDER BY h, b";
            assertOuterSortDelivery(trailingPinnedSql, false, true);
            assertSameRowsOnBothEngines(trailingPinnedSql);

            // Duplicate sort keys: OrderBinder collapses ORDER BY a, a to single-key (both engines deliver), while
            // aliased duplicate columns (a, a2) stay separate until pinned (safe conservative non-delivery when unpinned).
            final String duplicateKeySql = "SELECT a, v FROM (SELECT a, v FROM o ORDER BY a LIMIT 20) ORDER BY a, a";
            assertOuterSortDelivery(duplicateKeySql, true, true);
            assertSameRowsOnBothEngines(duplicateKeySql);
            final String duplicateMultiKeySql = "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a, b, a";
            assertOuterSortDelivery(duplicateMultiKeySql, false, true);
            assertSameRowsOnBothEngines(duplicateMultiKeySql);
            final String aliasedDuplicateSql = "SELECT a, a a2 FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY a, a2";
            assertOuterSortDelivery(aliasedDuplicateSql, false, false);
            assertSameRowsOnBothEngines(aliasedDuplicateSql);
            final String pinnedAliasedDuplicateSql = "SELECT a, a a2, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 ORDER BY a, a2";
            assertOuterSortDelivery(pinnedAliasedDuplicateSql, false, true);
            assertSameRowsOnBothEngines("SELECT a, a a2 FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 ORDER BY a, a2");

            // WindowPlan preserves delivered order to outer ORDER BY on BATCH.
            final String overWindowSql = "SELECT a, b, v, s FROM (SELECT a, b, v, sum(v) OVER (ORDER BY a) s FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20)) ORDER BY a, b";
            assertOuterSortDelivery(overWindowSql, false, true);
            assertSameRowsOnBothEngines(overWindowSql);

            // DistinctPlan, SampleByPlan, FillPlan, LatestByPlan, HorizonJoinPlan, and INNER/RIGHT/FULL/SPLICE joins.
            for (String sql : new String[]{
                    "SELECT ts, a FROM (SELECT DISTINCT ts, a FROM o) ORDER BY ts",
                    "SELECT ts, a FROM (SELECT DISTINCT ts, a FROM o ORDER BY ts, a LIMIT 20) ORDER BY ts, a",
                    "SELECT ts, count() c FROM (SELECT ts, count() c FROM o SAMPLE BY 1h) ORDER BY ts",
                    "SELECT ts, c FROM (SELECT ts, count() c FROM o SAMPLE BY 1h FILL(PREV)) ORDER BY ts",
                    "SELECT ts, s, v FROM (SELECT ts, s, v FROM o LATEST ON ts PARTITION BY s) ORDER BY ts",
                    "SELECT l.ts, l.a, rr.w FROM (SELECT ts, a FROM o ORDER BY ts, a LIMIT 20) l INNER JOIN d rr ON l.a = rr.a ORDER BY l.ts, l.a",
                    "SELECT l.a, rr.ts, rr.w FROM d l RIGHT JOIN r rr ON l.a = rr.a ORDER BY rr.ts",
                    "SELECT l.a, rr.a ra, rr.w FROM o l FULL JOIN d rr ON l.a = rr.a ORDER BY l.a, ra",
                    "SELECT l.ts, l.a, rr.w FROM o l SPLICE JOIN r rr ON l.a = rr.a ORDER BY l.ts",
                    "SELECT l.ts, sum(rr.w) s FROM o l HORIZON JOIN r rr ON l.a = rr.a RANGE FROM 0s TO 1h STEP 1h AS h ORDER BY l.ts",
            }) {
                assertSameRowsOnBothEngines(sql);
            }

            // Non-exact equalities and type-changing casts MUST NOT pin keys or bypass sort on either engine.
            for (String sql : new String[]{
                    "SELECT d, a, v FROM (SELECT d, a, v FROM o ORDER BY d, a LIMIT 20) WHERE d = 1.0 ORDER BY a, v",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a::LONG = 1 ORDER BY b, v",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = b ORDER BY b, v",
                    "SELECT a, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 OR a = 2 ORDER BY b, v",
                    "SELECT a::SHORT as1, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY as1, b",
                    "SELECT d::REAL df, b, v FROM (SELECT d, b, v FROM o ORDER BY d, b LIMIT 20) ORDER BY df, b",
            }) {
                assertOuterSortDelivery(sql, false, false);
                assertSameRowsOnBothEngines(sql);
            }
            // Same-type no-op cast a::INT is folded to an uncast pass-through by the binder, so BATCH delivers (ai, b).
            final String sameTypeCastSql = "SELECT a::INT ai, b, v FROM (SELECT a, b, v FROM o ORDER BY a, b LIMIT 20) ORDER BY ai, b";
            assertOuterSortDelivery(sameTypeCastSql, false, true);
            assertSameRowsOnBothEngines(sameTypeCastSql);
            // Single-key outer ORDER BY b over non-exact equalities MUST NOT bypass sort either.
            for (String sql : new String[]{
                    "SELECT a FROM (SELECT d, a FROM o ORDER BY d, a LIMIT 20) WHERE d = 1.0 ORDER BY a",
                    "SELECT b FROM (SELECT a, b FROM o ORDER BY a, b LIMIT 20) WHERE a::LONG = 1 ORDER BY b",
                    "SELECT b FROM (SELECT a, b FROM o ORDER BY a, b LIMIT 20) WHERE a = b ORDER BY b",
                    "SELECT b FROM (SELECT a, b FROM o ORDER BY a, b LIMIT 20) WHERE a = 1 OR a = 2 ORDER BY b",
            }) {
                assertOuterSortDelivery(sql, false, false);
                assertSameRowsOnBothEngines(sql);
            }
        });
    }

    @Test
    public void testBatchMultiKeyTimestampDescReadsBackward() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ts TIMESTAMP, s SYMBOL INDEX, a INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x', 2, 1),
                        ('2024-01-01T00:00:00.000000Z', 'x', 1, 2),
                        ('2024-01-01T00:00:00.000000Z', 'x', 1, 3),
                        ('2024-01-01T01:00:00.000000Z', 'y', 3, 4),
                        ('2024-01-01T01:00:00.000000Z', 'x', 2, 5),
                        ('2024-01-02T00:00:00.000000Z', 'x', 1, 6),
                        ('2024-01-02T00:00:00.000000Z', 'x', 1, 7)
                    """);

            // Without a LIMIT, BATCH scans backward under ORDER BY ts DESC, a (including indexed SYMBOL filters,
            // stripped NULL placement on non-null designated timestamp, or NULL placement on the second key) while
            // LEGACY scans forward.
            for (String sql : new String[]{
                    "SELECT ts, a, v FROM o ORDER BY ts DESC, a",
                    "SELECT ts, a, v FROM o WHERE v > 1 ORDER BY ts DESC, a",
                    "SELECT ts, a, v FROM o WHERE s = 'x' ORDER BY ts DESC, a",
                    "SELECT ts, a, v FROM o ORDER BY ts DESC NULLS FIRST, a",
                    "SELECT ts, a, v FROM o ORDER BY ts DESC, a NULLS FIRST",
            }) {
                assertScanDirection(sql, QueryEngine.LEGACY, SortDirection.ASCENDING);
                assertScanDirection(sql, QueryEngine.BATCH, SortDirection.DESCENDING);
                assertSameRowsOnBothEngines(sql);
            }

            // A pinned timestamp, non-timestamp leading key, or redesignated TIMESTAMP(ts2) keeps forward scan on both engines.
            execute("CREATE TABLE o2 (ts TIMESTAMP, ts2 TIMESTAMP, a INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o2 VALUES
                        ('2024-01-01T00:00:00.000000Z', '2024-02-01T00:00:00.000000Z', 1, 1),
                        ('2024-01-01T00:00:00.000000Z', '2024-02-01T00:00:00.000000Z', 1, 2),
                        ('2024-01-01T01:00:00.000000Z', '2024-02-01T01:00:00.000000Z', 2, 3),
                        ('2024-01-02T00:00:00.000000Z', '2024-02-02T00:00:00.000000Z', 1, 4),
                        ('2024-01-02T00:00:00.000000Z', '2024-02-02T00:00:00.000000Z', 1, 5)
                    """);
            for (String sql : new String[]{
                    "SELECT ts, a, v FROM o WHERE ts = '2024-01-01T00:00:00.000000Z'::TIMESTAMP ORDER BY ts DESC, a",
                    "SELECT ts, a, v FROM o ORDER BY a DESC NULLS FIRST, ts",
                    "SELECT ts, ts2, a, v FROM (SELECT ts, ts2, a, v FROM o2 TIMESTAMP(ts2)) ORDER BY ts DESC, a",
                    "SELECT ts, ts2, a, v FROM (SELECT ts, ts2, a, v FROM o2 TIMESTAMP(ts2)) ORDER BY ts2 DESC, a",
            }) {
                assertScanDirection(sql, QueryEngine.LEGACY, SortDirection.ASCENDING);
                assertScanDirection(sql, QueryEngine.BATCH, SortDirection.ASCENDING);
                assertSameRowsOnBothEngines(sql);
            }
        });
    }

    private static void assertOuterSortDelivery(String sql, boolean expectedLegacy, boolean expectedBatch) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class,
                    sort -> Assert.assertEquals("LEGACY: " + sql, expectedLegacy, sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder()));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class,
                    sort -> Assert.assertEquals("BATCH: " + sql, expectedBatch, sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder()));
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static void assertWindowOrderDelivery(String sql, boolean expectedLegacy, boolean expectedBatch) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertPlanned(engine, sqlExecutionContext, sql, WindowPlan.class, window -> {
                for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
                    Assert.assertEquals("LEGACY: " + sql, expectedLegacy, window.getSpecs().getQuick(i).isOrderDelivered());
                }
            });
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertPlanned(engine, sqlExecutionContext, sql, WindowPlan.class, window -> {
                for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
                    Assert.assertEquals("BATCH: " + sql, expectedBatch, window.getSpecs().getQuick(i).isOrderDelivered());
                }
            });
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static void assertScanDirection(String sql, QueryEngine queryEngine, SortDirection expected) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(queryEngine);
            assertPlanned(engine, sqlExecutionContext, sql, ScanPlan.class,
                    scan -> Assert.assertEquals(queryEngine + ": " + sql, expected, scan.getScanDirection()));
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static String canonicalizeSignedZeroWindowSql(String sql) {
        if (sql.contains("ORDER BY f, k")) {
            return sql
                    .replace("ORDER BY f)", "ORDER BY zkey)")
                    .replace("FROM f ORDER BY f, k", ", CASE WHEN f = 0.0f THEN 0.0f ELSE f END zkey FROM f ORDER BY zkey, k");
        }
        return sql
                .replace("ORDER BY d)", "ORDER BY zkey)")
                .replace("FROM f ORDER BY d, k", ", CASE WHEN d = 0.0 THEN 0.0 ELSE d END zkey FROM f ORDER BY zkey, k");
    }

    private static void assertSameRowsCanonicalSignedZero(String sql, String legacyCanonicalSql, boolean isUnorderedLegacyChecked) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String legacyCanonical = printToString(legacyCanonicalSql);
            final String legacy = isUnorderedLegacyChecked ? printToString(sql) : null;
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String batch = printToString(sql);
            TestUtils.assertEquals(sql, legacyCanonical, batch);
            if (isUnorderedLegacyChecked) {
                assertSameRowsUnordered(sql, legacy, batch);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static void assertSameRowsUnordered(String sql, String expected, String actual) {
        final ObjList<String> expectedLines = splitLines(expected);
        final ObjList<String> actualLines = splitLines(actual);
        Assert.assertEquals(sql, expectedLines.size(), actualLines.size());
        Assert.assertEquals(sql, expectedLines.getQuick(0), actualLines.getQuick(0));
        expectedLines.sort(1, expectedLines.size(), String::compareTo);
        actualLines.sort(1, actualLines.size(), String::compareTo);
        for (int i = 1, n = expectedLines.size(); i < n; i++) {
            Assert.assertEquals(sql + " row " + i, expectedLines.getQuick(i), actualLines.getQuick(i));
        }
    }

    private static ObjList<String> splitLines(String text) {
        final ObjList<String> lines = new ObjList<>();
        int start = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            if (text.charAt(i) == '\n') {
                lines.add(text.substring(start, i));
                start = i + 1;
            }
        }
        if (start < text.length()) {
            lines.add(text.substring(start));
        }
        return lines;
    }

    private static void assertSameRowsOnBothEngines(String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String legacy = printToString(sql);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String batch = printToString(sql);
            TestUtils.assertEquals(sql, legacy, batch);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static String printToString(String sql) throws Exception {
        sink.clear();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        return sink.toString();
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
        if (isBatchEngine()) {
            // BATCH sorts rows with RECORD columns via KeptRecords (PlanToFactoryRules.isBatchRecordCopy).
            final boolean desc = sql.contains("ORDER BY x DESC") || sql.contains("ORDER BY y DESC");
            final String keyName = sql.contains("ORDER BY y") ? "y" : "x";
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final int keyIdx = factory.getMetadata().getColumnIndex(keyName);
                final int recordIdx = factory.getMetadata().getColumnIndex("r");
                final Record record = cursor.getRecord();
                long prev = desc ? Long.MAX_VALUE : Long.MIN_VALUE;
                long rows = 0;
                while (cursor.hasNext()) {
                    final long val = record.getLong(keyIdx);
                    if (desc) {
                        Assert.assertTrue(sql + ": expected descending " + keyName, val <= prev);
                    } else {
                        Assert.assertTrue(sql + ": expected ascending " + keyName, val >= prev);
                    }
                    prev = val;
                    Assert.assertNotNull(sql + ": expected RECORD value", record.getRecord(recordIdx));
                    rows++;
                }
                Assert.assertTrue(sql + ": expected sorted rows", rows > 0);
            }
            return;
        }
        assertException(sql, sql.indexOf("pg_catalog"), "cannot sort rows with a RECORD column [column=r]");
    }

    private void assertSwappableJoinTableMatchesBatch() throws Exception {
        // TableWriter O3-sorts swapped-join rows on ts with unstable intra-timestamp tie order for v.
        assertQuery("SELECT ts, k FROM c")
                .timestamp("ts")
                .expectSize()
                .returns("""
                        ts\tk
                        1970-01-01T00:00:01.000000Z\t2
                        1970-01-01T00:00:01.000000Z\t2
                        1970-01-01T00:00:01.000000Z\t2
                        1970-01-01T00:00:01.000000Z\t2
                        1970-01-01T00:00:01.000000Z\t2
                        1970-01-01T00:00:02.000000Z\t1
                        1970-01-01T00:00:02.000000Z\t1
                        1970-01-01T00:00:02.000000Z\t1
                        1970-01-01T00:00:02.000000Z\t1
                        1970-01-01T00:00:02.000000Z\t1
                        1970-01-01T00:00:03.000000Z\t2
                        1970-01-01T00:00:03.000000Z\t2
                        1970-01-01T00:00:03.000000Z\t2
                        1970-01-01T00:00:03.000000Z\t2
                        1970-01-01T00:00:03.000000Z\t2
                        1970-01-01T00:00:04.000000Z\t1
                        1970-01-01T00:00:04.000000Z\t1
                        1970-01-01T00:00:04.000000Z\t1
                        1970-01-01T00:00:04.000000Z\t1
                        1970-01-01T00:00:04.000000Z\t1
                        """);
        assertQuery("SELECT * FROM c ORDER BY ts, v")
                .timestamp("ts")
                .expectSize()
                .returns(BATCH_FIXED_JOIN_ROWS);
    }

    private static void assertSortAlgorithm(SortPlan.Algorithm expected, String sql) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, SortPlan.class, sort -> Assert.assertEquals(expected, sort.getAlgorithm()));
        PlanShape.assertSameRows(engine, sqlExecutionContext, sql);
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

    @Test
    public void testStreamGroupByOverDescendingInputsPreservesIntraGroupOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, v INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:01.000000Z', 1, 10, 'a'),
                        ('2024-01-01T00:00:01.000000Z', 1, 20, 'b'),
                        ('2024-01-01T00:00:01.000000Z', 1, 30, 'c'),
                        ('2024-01-01T00:00:02.000000Z', 2, 40, 'd'),
                        ('2024-01-01T00:00:02.000000Z', 2, 50, 'e'),
                        ('2024-01-01T00:00:02.000000Z', 2, 60, 'f'),
                        ('2024-01-01T00:00:03.000000Z', 3, 70, 'g'),
                        ('2024-01-01T00:00:03.000000Z', 3, 80, 'h')
                    """);
            // Descending sort with ascending intra-group tie-breaker: stream arrives backward, NOT reversed by reverseScan,
            // so first()/last()/string_agg() must preserve the sorted intra-group order rather than reversing it.
            final String descAsc = "SELECT ts, first(v) fv, last(v) lv, string_agg(s, ',') sa"
                    + " FROM (SELECT ts, v, s FROM t ORDER BY ts DESC, v ASC) GROUP BY ts";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertPlanned(engine, sqlExecutionContext, descAsc, AggregatePlan.class, aggregate -> {
                    Assert.assertTrue(aggregate.isStreamBackward());
                    Assert.assertFalse(aggregate.isStreamInputReversed());
                });
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
            assertQuery(descAsc)
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withBatchPlanContaining("Stream Group By")
                    .returns("""
                            ts\tfv\tlv\tsa
                            2024-01-01T00:00:03.000000Z\t70\t80\tg,h
                            2024-01-01T00:00:02.000000Z\t40\t60\td,e,f
                            2024-01-01T00:00:01.000000Z\t10\t30\ta,b,c
                            """);

            // Descending sort with descending intra-group tie-breaker must also keep exact sorted intra-group order.
            assertQuery("SELECT ts, first(v) fv, last(v) lv, string_agg(s, ',') sa"
                    + " FROM (SELECT ts, v, s FROM t ORDER BY ts DESC, v DESC) GROUP BY ts")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withBatchPlanContaining("Stream Group By")
                    .returns("""
                            ts\tfv\tlv\tsa
                            2024-01-01T00:00:03.000000Z\t80\t70\th,g
                            2024-01-01T00:00:02.000000Z\t60\t40\tf,e,d
                            2024-01-01T00:00:01.000000Z\t30\t10\tc,b,a
                            """);

            // Descending subquery without secondary sort key (backward scan feeds stream GROUP BY directly)
            assertQuery("SELECT ts, first(v) fv, last(v) lv, string_agg(s, ',') sa"
                    + " FROM (SELECT ts, v, s FROM t ORDER BY ts DESC) GROUP BY ts")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withBatchPlanContaining("Stream Group By")
                    .returns("""
                            ts\tfv\tlv\tsa
                            2024-01-01T00:00:03.000000Z\t80\t70\th,g
                            2024-01-01T00:00:02.000000Z\t60\t40\tf,e,d
                            2024-01-01T00:00:01.000000Z\t30\t10\tc,b,a
                            """);

            // Forward scan reversed by ORDER BY ts DESC on the GROUP BY: reverseScan flips the forward scan backward,
            // so isStreamInputReversed() is true and intra-group order is inverted back to forward table order.
            final String reversedScan = "SELECT ts, first(v) fv, last(v) lv, string_agg(s, ',') sa"
                    + " FROM t GROUP BY ts ORDER BY ts DESC";
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertPlanned(engine, sqlExecutionContext, reversedScan, AggregatePlan.class, aggregate -> {
                    Assert.assertTrue(aggregate.isStreamBackward());
                    Assert.assertTrue(aggregate.isStreamInputReversed());
                });
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
            assertBatchStreams(reversedScan, """
                    ts\tfv\tlv\tsa
                    2024-01-01T00:00:03.000000Z\t70\t80\tg,h
                    2024-01-01T00:00:02.000000Z\t40\t60\td,e,f
                    2024-01-01T00:00:01.000000Z\t10\t30\ta,b,c
                    """);
            assertBatchStreams(reversedScan + " LIMIT 2", """
                    ts\tfv\tlv\tsa
                    2024-01-01T00:00:03.000000Z\t70\t80\tg,h
                    2024-01-01T00:00:02.000000Z\t40\t60\td,e,f
                    """);
            assertQuery("SELECT ts, first(v) fv, last(v) lv, string_agg(s, ',') sa FROM t GROUP BY ts ORDER BY ts ASC LIMIT -2")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            ts\tfv\tlv\tsa
                            2024-01-01T00:00:02.000000Z\t40\t60\td,e,f
                            2024-01-01T00:00:03.000000Z\t70\t80\tg,h
                            """);

            // Non-timestamp descending stream key with ascending secondary order
            assertQuery("SELECT k, first(v) fv, last(v) lv, string_agg(s, ',') sa"
                    + " FROM (SELECT k, v, s FROM t ORDER BY k DESC, v ASC) GROUP BY k")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withBatchPlanContaining("Stream Group By")
                    .returns("""
                            k\tfv\tlv\tsa
                            3\t70\t80\tg,h
                            2\t40\t60\td,e,f
                            1\t10\t30\ta,b,c
                            """);
        });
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

    private void assertBatchReadsInOrder(String sql, String scan, String rows) throws Exception {
        assertQuery(sql).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary()
                .withBatchPlanContaining(scan).withBatchPlanNotContaining("Sort", "Top K").returns(rows);
    }

    /**
     * The query, which ends in ORDER BY ts DESC LIMIT, returns the rows on both engines, and the batch engine stops
     * after them without a sort.
     */
    private void assertBatchStreams(String sql, String rows) throws Exception {
        assertQuery(sql).noLeakCheck().timestampDesc("ts").inferRandomAccess().sizeMayVary()
                .withBatchPlanContaining("Stream Group By").withBatchPlanNotContaining("Sort", "Top K").returns(rows);
    }

    private void assertSubQueryOrderAtAnyDepth(String select, boolean supportsRandomAccess, String plan, String batchPlan, String rows) throws Exception {
        execute("CREATE VIEW v AS (" + select + ")");
        drainWalQueue();
        for (String sql : new String[]{select, "SELECT * FROM (" + select + ")", "SELECT * FROM v"}) {
            assertQuery(sql)
                    .noLeakCheck()
                    .supportsRandomAccess(supportsRandomAccess)
                    .expectSize()
                    .withPlan(plan)
                    .withBatchPlan(batchPlan)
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
                .withBatchPlanContaining(sql.contains(" LT JOIN ") ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup", "output ordered by ts")
                .returns(rows);
    }
}
