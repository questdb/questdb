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

import io.questdb.ParanoiaState;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.optimiser.PlanVerifier;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PhysicalProperties.Capability;
import io.questdb.griffin.plan.logical.PhysicalProperties.ScanDirection;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.Chars;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.PlanShape.assertPlanned;
import static io.questdb.test.griffin.PlanShape.find;

public class PhysicalPropertiesTest extends AbstractCairoTest {

    @Test
    public void testCoveringResidualFilterAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE c ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (price)");
            execute("""
                    INSERT INTO c VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 1.0),
                        ('2024-01-01T01:00:00.000000Z', 'b', 5.0),
                        ('2024-01-01T02:00:00.000000Z', 'a', 3.0),
                        ('2024-01-02T00:00:00.000000Z', 'a', 4.0)
                    """);
            final String sql = "SELECT sym, price FROM c WHERE sym = 'a' AND price > 1";
            assertResidualAlgorithm(FilterPlan.Algorithm.PARALLEL, Capability.YES, sql);
            bindVariableService.setStr("s", "a");
            assertResidualAlgorithm(FilterPlan.Algorithm.SERIAL, Capability.NO, "SELECT sym, price FROM c WHERE sym = :s AND price > 1");
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertResidualAlgorithm(FilterPlan.Algorithm.SERIAL, Capability.NO, sql);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
            assertQuery(sql)
                    .withPlanContaining("Async Filter")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Index Scan | c     |       1 |
                            -------------------------------------
                            
                              0 - keys: sym = 'a'
                                  covering index: sym
                                  filter: price > 1
                            """)
                    .returns("""
                            sym\tprice
                            a\t3.0
                            a\t4.0
                            """);
        });
    }

    @Test
    public void testFilterAlgorithmFollowsParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String fused = "SELECT ts, x FROM t WHERE x > 2";
            final String grouped = "SELECT * FROM (SELECT x, count() c FROM t GROUP BY x) WHERE c > 0 AND x > 2";
            assertResidualAlgorithm(FilterPlan.Algorithm.PARALLEL, Capability.YES, fused);
            assertFilterAlgorithm(FilterPlan.Algorithm.SERIAL, grouped);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertResidualAlgorithm(FilterPlan.Algorithm.SERIAL, Capability.YES, fused);
                assertFilterAlgorithm(FilterPlan.Algorithm.SERIAL, grouped);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
            assertQuery(fused)
                    .timestamp("ts")
                    .withPlanContaining("Async JIT Filter")
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Table Scan | t     |       1 |
                            -------------------------------------
                            
                              0 - filter: x > 2
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tx
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t4
                            """);
            assertQuery(grouped + " ORDER BY x")
                    .returns("""
                            x\tc
                            3\t1
                            4\t1
                            """);
        });
    }

    @Test
    public void testFilterShapeRecordedByPlanning() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String limited = "SELECT * FROM (SELECT x, count() c FROM t GROUP BY x ORDER BY x LIMIT 3) WHERE ";
            assertFilterAlgorithm(FilterPlan.Algorithm.FOLDED_FALSE, limited + "abs(-1) = 2");
            assertFilterAlgorithm(FilterPlan.Algorithm.GATE, limited + "now() > '2000-01-01'");
            assertFilterAlgorithm(FilterPlan.Algorithm.SERIAL, limited + "c > 0");
            assertResidualAlgorithm(FilterPlan.Algorithm.GATE, Capability.YES, "SELECT ts, x FROM t WHERE now() > '2000-01-01'");
            assertPlanned(engine, sqlExecutionContext, limited + "abs(-1) = 2", FilterPlan.class, filter -> {
                Assert.assertEquals(Capability.YES, PhysicalProperties.supportsRandomAccess(filter));
                Assert.assertEquals(Capability.NO, PhysicalProperties.supportsLongTopK(filter, 0));
                Assert.assertEquals(Capability.NO, PhysicalProperties.supportsTimeFrameCursor(filter));
            });
            assertPlanned(engine, sqlExecutionContext, "SELECT * FROM t a JOIN t b ON a.x = b.x AND a.ts < b.ts", JoinPlan.class,
                    join -> Assert.assertEquals(FilterPlan.Algorithm.SERIAL, join.getOrderedInputs().getQuick(1).getFilterAlgorithm()));
            assertQuery(limited + "abs(-1) = 2")
                    .expectSize()
                    .withPlan("""
                            Empty table
                            """)
                    .withBatchPlan("""
                            -----------------------------
                            | Id | Operation  | Workers |
                            -----------------------------
                            |  0 | Empty Scan |       1 |
                            -----------------------------
                            """)
                    .returns("x\tc\n");
            assertQuery(limited + "now() > '2000-01-01' ORDER BY x")
                    .expectSize()
                    .returns("""
                            x\tc
                            1\t1
                            2\t1
                            3\t1
                            """);
        });
    }

    @Test
    public void testFoldedConstantPredicatesKeepPropertiesKnown() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String[] truePredicates = {"length('abc') = 3", "1 IN (1, 2)", "CASE WHEN 1 = 2 THEN false ELSE true END", "'true'::boolean"};
            final String[] falsePredicates = {"abs(-1) = 2", "3 IN (1, 2)", "1::INT = 2::LONG AND 2 > 1", "coalesce(NULL, false)"};
            for (String predicate : truePredicates) {
                assertKnownProperties(predicate, JoinInput.Algorithm.TEMPORAL_TIME_FRAME);
            }
            for (String predicate : falsePredicates) {
                assertKnownProperties(predicate, null);
            }
            assertQuery("SELECT * FROM t WHERE 1 IN (1, 2) AND length('abc') = 3")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t4
                            """);
            assertQuery("SELECT * FROM (SELECT x, count() c FROM t GROUP BY x) WHERE abs(-1) = 2")
                    .returns("x\tc\n");
            assertQuery("SELECT t.x, s.x sx FROM t ASOF JOIN (SELECT * FROM t WHERE length('abc') = 3) s")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tsx
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            """);
        });
    }

    @Test
    public void testFullJoinHashesSmallerInputAtExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fm (k INT, a INT)");
            execute("CREATE TABLE fs (k INT, b INT)");
            execute("INSERT INTO fs VALUES (1, 10), (2, 20)");
            final String keyed = "SELECT fm.k mk, fm.a, fs.k sk, fs.b FROM fm FULL JOIN fs ON fm.k = fs.k ORDER BY sk, mk";
            final String filtered = "SELECT fm.k mk, fm.a, fs.k sk, fs.b FROM fm FULL JOIN fs ON fm.k = fs.k AND fm.a < fs.b ORDER BY sk, mk";
            for (String sql : new String[]{keyed, filtered}) {
                assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class, join -> {
                    final JoinInput step = join.getOrderedInputs().getQuick(1);
                    Assert.assertEquals(JoinInput.Algorithm.LIGHT_HASH, step.getAlgorithm());
                    Assert.assertEquals(BuildSide.SMALLER, step.getBuildSide());
                    Assert.assertFalse(step.isMasterOrderLost());
                });
            }
            final String emptyMaster = """
                    mk\ta\tsk\tb
                    null\tnull\t1\t10
                    null\tnull\t2\t20
                    """;
            assertQuery(keyed).returns(emptyMaster);
            assertQuery(filtered).returns(emptyMaster);
            execute("INSERT INTO fm VALUES (1, 5)");
            final String smallerMaster = """
                    mk\ta\tsk\tb
                    1\t5\t1\t10
                    null\tnull\t2\t20
                    """;
            assertQuery(keyed).returns(smallerMaster);
            assertQuery(filtered).returns(smallerMaster);
            execute("INSERT INTO fm VALUES (2, 50), (3, 7)");
            assertQuery(keyed).returns("""
                    mk\ta\tsk\tb
                    3\t7\tnull\tnull
                    1\t5\t1\t10
                    2\t50\t2\t20
                    """);
            assertQuery(filtered).returns("""
                    mk\ta\tsk\tb
                    2\t50\tnull\tnull
                    3\t7\tnull\tnull
                    1\t5\t1\t10
                    null\tnull\t2\t20
                    """);
        });
    }

    @Test
    public void testGenerateSeriesDirectionFollowsConstantStep() throws Exception {
        assertMemoryLeak(() -> {
            assertDirection(ScanDirection.FORWARD, "generate_series('2025-01-01', '2025-02-01', '1d')");
            assertDirection(ScanDirection.BACKWARD, "generate_series('2025-02-01', '2025-01-01', '-1d')");
            assertDirection(ScanDirection.BACKWARD, "generate_series('2025-01-01'::timestamp, '2025-02-01'::timestamp, -86_400_000_000)");
            bindVariableService.setStr("step", "1d");
            assertDirection(ScanDirection.OTHER, "generate_series('2025-01-01', '2025-02-01', :step)");
            assertQuery("SELECT * FROM generate_series('2025-01-03', '2025-01-01', '-1d') ORDER BY generate_series DESC")
                    .timestampDesc("generate_series")
                    .expectSize()
                    .returns("""
                            generate_series
                            2025-01-03T00:00:00.000000Z
                            2025-01-02T00:00:00.000000Z
                            2025-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testIndexAccessPathDeliversKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL INDEX, x LONG) TIMESTAMP(ts) PARTITION BY NONE");
            execute("INSERT INTO s VALUES ('2024-01-01T00:00:00.000000Z', 'b', 1), ('2024-01-01T01:00:00.000000Z', 'a', 2), ('2024-01-01T02:00:00.000000Z', 'b', 3)");
            final String sql = "SELECT * FROM s WHERE sym IN ('a', 'b') AND x > 0 ORDER BY sym";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan filter = find(compiler.getPlanForTesting(), FilterPlan.class);
                final ScanPlan scan = find(filter, ScanPlan.class);
                Assert.assertEquals(ScanPlan.AccessPath.SYMBOL_INDEX, scan.getAccessPath());
                Assert.assertEquals(ScanPlan.IndexRead.INDEX, scan.getIndexRead());
                Assert.assertEquals(IndexOrder.KEY, scan.getIndexOrder());
                Assert.assertTrue(scan.isRequestedOrderDelivered());
                Assert.assertEquals(Capability.YES, PhysicalProperties.followsOrderAdvice(filter));
                Assert.assertEquals(Capability.YES, PhysicalProperties.supportsRandomAccess(filter));
                Assert.assertEquals(-1, PhysicalProperties.timestampIndex(filter));
                Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
            }
            assertQuery(sql)
                    .returns("""
                            ts	sym	x
                            2024-01-01T01:00:00.000000Z	a	2
                            2024-01-01T00:00:00.000000Z	b	1
                            2024-01-01T02:00:00.000000Z	b	3
                            """);
        });
    }

    @Test
    public void testIntersectPassesLeftOrderAndRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // BATCH SetOperationLowering rewrites INTERSECT into a semi-join, eliminating SetOperationPlan.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(
                            "(SELECT ts, x FROM t ORDER BY ts DESC) INTERSECT (SELECT ts, x FROM t)", sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                Assert.assertTrue(plan instanceof SetOperationPlan);
                Assert.assertEquals(ScanDirection.BACKWARD, PhysicalProperties.scanDirection(plan));
                Assert.assertEquals(Capability.YES, PhysicalProperties.supportsRandomAccess(plan));
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
                Assert.assertTrue(factory.recordCursorSupportsRandomAccess());
                Assert.assertSame(((SetOperationPlan) plan).getLeft(), PhysicalProperties.randomAccessInput(plan));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIntrinsicallyFalseIntervalsPlanEmptyAccessPath() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String sql = "SELECT ts, x FROM t WHERE ts IN '2024-01-01' AND ts IN '2024-01-02'";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final ScanPlan scan = find(compiler.getPlanForTesting(), ScanPlan.class);
                Assert.assertEquals(ScanPlan.AccessPath.EMPTY, scan.getAccessPath());
            }
            assertQuery(sql)
                    .timestamp("ts")
                    .returns("ts\tx\n");
        });
    }

    @Test
    public void testKeepFlagFusionRecordedOnFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO s VALUES
                        (10.0, '2024-01-01T00:00:00.000000Z'),
                        (20.0, '2024-01-01T01:00:00.000000Z'),
                        (30.0, '2024-01-01T02:00:00.000000Z'),
                        (40.0, '2024-01-01T03:00:00.000000Z')
                    """);
            final String subsample = "SELECT price, ts FROM s SUBSAMPLE lttb(price, 2)";
            final String handWritten = "SELECT price, ts FROM (SELECT price, ts, lttb(ts, price, 2) OVER (ORDER BY ts) keep FROM s) WHERE keep";
            assertFilterAlgorithm(FilterPlan.Algorithm.WINDOW_KEEP_FLAG, subsample);
            assertFilterAlgorithm(FilterPlan.Algorithm.SERIAL, handWritten);
            final String expected = """
                    price\tts
                    10.0\t2024-01-01T00:00:00.000000Z
                    40.0\t2024-01-01T03:00:00.000000Z
                    """;
            assertQuery(subsample)
                    .timestamp("ts")
                    .withPlanContaining("CachedWindowLightSelect")
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Filter          |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | s     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [price, ts]
                              1 - filter: __keep_subsample
                              2 - functions: [lttb(ts, price, 2) AS __keep_subsample]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(expected);
            assertQuery(handWritten)
                    .timestamp("ts")
                    .withPlanContaining("Filter filter: keep")
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Filter          |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | s     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [price, ts]
                              1 - filter: keep
                              2 - functions: [lttb(ts, price, 2) AS keep]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(expected);
        });
    }

    @Test
    public void testLimitAbsorbedByParallelFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String sql = "SELECT ts, x FROM t WHERE x > 1 LIMIT 2";
            assertFilterLimit(sql, Capability.YES);
            sqlExecutionContext.setParallelFilterEnabled(false);
            assertFilterLimit(sql, Capability.NO);
            assertQuery(sql)
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2024-01-01T01:00:00.000000Z\t2
                            2024-01-01T02:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testMarkoutMasterRandomAccessAndOrderedSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::TIMESTAMP), (2, 1::TIMESTAMP)");
            final String sql = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs
                    """;
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final JoinPlan join = find(compiler.getPlanForTesting(), JoinPlan.class);
                final JoinInput master = join.getOrderedInputs().getQuick(0);
                final JoinInput slave = join.getOrderedInputs().getQuick(1);
                Assert.assertEquals(Capability.YES, PhysicalProperties.supportsRandomAccess(master.getInput()));
                Assert.assertEquals(JoinInput.Algorithm.MARKOUT, slave.getAlgorithm());
                Assert.assertTrue(PhysicalProperties.isMarkoutOffsetOrdered(slave, OrderProof.NONE));
                Assert.assertEquals(Capability.YES, PhysicalProperties.followsOrderAdvice(join));
                Assert.assertEquals(-1, PhysicalProperties.timestampIndex(join));
            }
            assertQuery(sql)
                    .noRandomAccess()
                    .expectSize()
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
    public void testMergedUnionAllFollowsRequestedOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(
                            "SELECT ts, x FROM (SELECT ts, x FROM t UNION ALL SELECT ts, x FROM t) ORDER BY ts DESC", sqlExecutionContext
                    ).getRecordCursorFactory()
            ) {
                final LogicalPlan union = find(compiler.getPlanForTesting(), SetOperationPlan.class);
                Assert.assertEquals(ScanDirection.BACKWARD, PhysicalProperties.scanDirection(union));
                Assert.assertEquals(Capability.YES, PhysicalProperties.followsOrderAdvice(union));
                Assert.assertEquals(Capability.NO, PhysicalProperties.supportsRandomAccess(union));
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
            }
        });
    }

    @Test
    public void testNestedJoinsDeriveEachInputOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (x INT)");
            execute("INSERT INTO n VALUES (1), (2), (3)");
            final StringBuilder sql = new StringBuilder("SELECT x FROM n");
            for (int i = 0; i < 40; i++) {
                sql.insert(0, "SELECT a.x FROM (").append(") a JOIN n b ON a.x = b.x");
            }
            assertQuery(sql.append(" ORDER BY 1").toString())
                    .noLeakCheck()
                    .returns("""
                            x
                            1
                            2
                            3
                            """);
        });
    }

    @Test
    public void testNullPaddingDeniesLongTopKOfPaddedColumns() {
        final GenericRecordMetadata baseMetadata = new GenericRecordMetadata();
        baseMetadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        baseMetadata.add(new TableColumnMetadata("c", ColumnType.LONG));
        final GenericRecordMetadata metadata = GenericRecordMetadata.copyOf(baseMetadata);
        metadata.add(new TableColumnMetadata("s", ColumnType.LONG));
        final RecordCursorFactory base = new AbstractRecordCursorFactory(baseMetadata) {
            @Override
            public boolean recordCursorSupportsLongTopK(int columnIndex) {
                return getMetadata().getColumnType(columnIndex) == ColumnType.LONG;
            }

            @Override
            public boolean recordCursorSupportsRandomAccess() {
                return true;
            }
        };
        try (RecordCursorFactory padded = new ExtraNullColumnCursorFactory(metadata, 2, base)) {
            Assert.assertTrue(padded.recordCursorSupportsLongTopK(0));
            Assert.assertTrue(padded.recordCursorSupportsLongTopK(1));
            Assert.assertFalse(padded.recordCursorSupportsLongTopK(2));
        }
    }

    @Test
    public void testOrderProofNoneOpensNoProof() {
        assertNoProof(OrderProof.NONE::open, "OrderProof.NONE records no decision");
        assertNoProof(OrderProof.NONE::clear, "OrderProof.NONE records no decision");
        assertNoProof(OrderProof.NONE::pin, "order proof is not open");
        assertNoProof(OrderProof.NONE::drop, "order proof is not open");
    }

    @Test
    public void testPassThroughProjectionOverJoinIsNotElided() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE u (ts2 TIMESTAMP, y LONG) TIMESTAMP(ts2) PARTITION BY DAY");
            execute("INSERT INTO u VALUES ('2024-01-01T00:30:00.000000Z', 10), ('2024-01-02T00:30:00.000000Z', 20)");
            final String sql = "SELECT * FROM t a ASOF JOIN u b";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final ProjectPlan project = find(compiler.getPlanForTesting(), ProjectPlan.class);
                Assert.assertTrue(project.getChild() instanceof JoinPlan);
                Assert.assertTrue(PhysicalProperties.isPassThroughProjection(project));
                // SelectedRecordCursorFactory is LEGACY's projection wrapper; BATCH runs through BatchRecordCursorFactory.
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    final RecordCursorFactory selection = factory.getBaseFactory();
                    Assert.assertTrue(selection instanceof SelectedRecordCursorFactory);
                    final RecordMetadata join = selection.getBaseFactory().getMetadata();
                    final int timestamp = PhysicalProperties.timestampIndex(project);
                    Assert.assertEquals(timestamp, join.getTimestampIndex());
                    Assert.assertFalse(PhysicalProperties.isPassThroughProjection(project, join, timestamp, join.getTimestampIndex()));
                    Assert.assertTrue(PhysicalProperties.isPassThroughProjection(project, selection.getMetadata(), timestamp, selection.getMetadata().getTimestampIndex()));
                }
            }
            assertQuery(sql)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tx\tts2\ty
                            2024-01-01T00:00:00.000000Z\t1\t\tnull
                            2024-01-01T01:00:00.000000Z\t2\t2024-01-01T00:30:00.000000Z\t10
                            2024-01-01T02:00:00.000000Z\t3\t2024-01-01T00:30:00.000000Z\t10
                            2024-01-02T00:00:00.000000Z\t4\t2024-01-01T00:30:00.000000Z\t10
                            """);
        });
    }

    @Test
    public void testPatternResidualFilterAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (s SYMBOL INDEX, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p SELECT (x % 12)::SYMBOL, x::INT, (x * 1_000_000)::TIMESTAMP FROM long_sequence(12)");
            final String sql = "SELECT s, x FROM p WHERE s LIKE '1%'";
            final String expected = """
                    s\tx
                    1\t1
                    10\t10
                    11\t11
                    """;
            assertResidualAlgorithm(FilterPlan.Algorithm.PARALLEL, Capability.YES, sql);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertResidualAlgorithm(FilterPlan.Algorithm.SERIAL, Capability.YES, sql);
                assertQuery(sql + " ORDER BY x")
                        .returns(expected);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
            assertQuery(sql + " ORDER BY x")
                    .returns(expected);
        });
    }

    @Test
    public void testProjectionFactoryFollowsInput() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE sl (ts TIMESTAMP, y LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String window = " FROM m WINDOW JOIN sl RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW";
            execute("CREATE TABLE m (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertProjectionFactory(PlanToFactoryRules.ProjectionFactory.SELECTION, "PageFrame", "Table Scan", "SELECT x, ts FROM t");
            assertProjectionFactory(PlanToFactoryRules.ProjectionFactory.VIRTUAL, "VirtualRecord", "Projection", "SELECT x + 1 y, ts FROM t");
            assertProjectionFactory(PlanToFactoryRules.ProjectionFactory.WINDOW, "CachedWindow", "Cached Window", "SELECT x, sum(x) OVER () s, ts FROM t");
            assertProjectionFactory(PlanToFactoryRules.ProjectionFactory.WINDOW_JOIN, "Async Window Join", "Window Join", "SELECT sum(sl.y) s, m.ts" + window);
            assertProjectionFactory(PlanToFactoryRules.ProjectionFactory.VIRTUAL, "VirtualRecord", "sum + 1 AS s", "SELECT m.ts, sum(sl.y) + 1 s" + window);
        });
    }

    @Test
    public void testProjectionRandomAccessDecidesHashJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertRandomAccess(Capability.YES, "SELECT x, x + 1 v FROM t");
            assertRandomAccess(Capability.NO, "SELECT x, timestamp_sequence(0, 1) v FROM t");
            assertQuery("SELECT a.ts, a.x, b.v FROM t a JOIN (SELECT x, x + 1 v FROM t) b ON a.x = b.x")
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                    Hash
                                        VirtualRecord
                                          functions: [x,x+1]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | t     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |  5 |       └─Table Scan | t     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.ts, a.x, b.v]
                              1 - condition: a.x = b.x
                              4 - columns: [x, x + 1 AS v]
                            """)
                    .returns("""
                            ts\tx\tv
                            2024-01-01T00:00:00.000000Z\t1\t2
                            2024-01-01T01:00:00.000000Z\t2\t3
                            2024-01-01T02:00:00.000000Z\t3\t4
                            2024-01-02T00:00:00.000000Z\t4\t5
                            """);
            assertQuery("SELECT a.ts, a.x, b.v FROM t a JOIN (SELECT x, timestamp_sequence(0, 1) v FROM t) b ON a.x = b.x")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Hash Join
                                  condition: b.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                    Hash
                                        VirtualRecord
                                          functions: [x,timestamp_sequence(0,1)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Table Scan     | t     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |  5 |       └─Table Scan | t     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.ts, a.x, b.v]
                              1 - condition: a.x = b.x
                              4 - columns: [x, timestamp_sequence(0, 1) AS v]
                            """)
                    .returns("""
                            ts\tx\tv
                            2024-01-01T00:00:00.000000Z\t1\t1970-01-01T00:00:00.000000Z
                            2024-01-01T01:00:00.000000Z\t2\t1970-01-01T00:00:00.000001Z
                            2024-01-01T02:00:00.000000Z\t3\t1970-01-01T00:00:00.000002Z
                            2024-01-02T00:00:00.000000Z\t4\t1970-01-01T00:00:00.000003Z
                            """);
        });
    }

    @Test
    public void testProjectionRandomAccessDecidesLimitedSort() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertRandomAccess(Capability.YES, "SELECT x, x + 1 r FROM t");
            assertRandomAccess(Capability.NO, "SELECT x, rnd_int() r FROM t");
            assertRandomAccess(Capability.NO, "SELECT x, timestamp_sequence(0, 1) r FROM t");
            assertQuery("SELECT * FROM (SELECT x, x + 1 r FROM t) ORDER BY x DESC LIMIT 1, 3")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 1 hi: 3
                              keys: [x desc]
                                VirtualRecord
                                  functions: [x,x+1]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Top K        |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - columns: [x, x + 1 AS r]
                              1 - keys: [x desc]
                                  limit: 1, 3
                            
                            Note
                              - operation 0 computes the rows the sort below it emits
                            """)
                    .returns("""
                            x\tr
                            3\t4
                            2\t3
                            """);
            assertQuery("SELECT * FROM (SELECT x, rnd_int() r FROM t) ORDER BY x DESC LIMIT 1, 3")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Top K          |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [x desc]
                                  limit: 1, 3
                              1 - columns: [x, rnd_int() AS r]
                            """)
                    .assertsPlan("""
                            Encode sort lo: 1 hi: 3
                              keys: [x desc]
                                VirtualRecord
                                  functions: [x,rnd_int()]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
            assertQuery("SELECT * FROM (SELECT x, timestamp_sequence(0, 1) r FROM t) ORDER BY x DESC LIMIT 1, 3")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 1 hi: 3
                              keys: [x desc]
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
                            |  0 | Top K          |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [x desc]
                                  limit: 1, 3
                              1 - columns: [x, timestamp_sequence(0, 1) AS r]
                            """)
                    .returns("""
                            x\tr
                            3\t1970-01-01T00:00:00.000002Z
                            2\t1970-01-01T00:00:00.000001Z
                            """);
        });
    }

    @Test
    public void testRandomAccessInputFollowsOperators() throws Exception {
        assertMemoryLeak(() -> {
            // PhysicalProperties.randomAccessInput models LEGACY random-access forwarding across
            // SetOperationPlan and LatestByPlan.MATERIALIZED; BATCH lowers set operations out of
            // SetOperationPlan and uses LatestByPlan.COPY.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try {
                createTable();
                execute("CREATE TABLE u (ts TIMESTAMP, k INT, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
                assertPlanned(engine, sqlExecutionContext, "SELECT ts, x FROM t WHERE x > 1", FilterPlan.class,
                        filter -> Assert.assertSame(filter.getChild(), PhysicalProperties.randomAccessInput(filter)));
                assertPlanned(engine, sqlExecutionContext, "SELECT x, x + 1 y FROM t", ProjectPlan.class,
                        project -> Assert.assertSame(project.getChild(), PhysicalProperties.randomAccessInput(project)));
                assertPlanned(engine, sqlExecutionContext, "SELECT x, rnd_long() r FROM t", ProjectPlan.class,
                        project -> Assert.assertNull(PhysicalProperties.randomAccessInput(project)));
                assertPlanned(engine, sqlExecutionContext, "SELECT * FROM t ORDER BY x", SortPlan.class,
                        sort -> Assert.assertNull(PhysicalProperties.randomAccessInput(sort)));
                assertPlanned(engine, sqlExecutionContext, "(SELECT ts, x FROM t) EXCEPT (SELECT ts, x FROM t WHERE x > 2)", SetOperationPlan.class,
                        operation -> Assert.assertSame(operation.getLeft(), PhysicalProperties.randomAccessInput(operation)));
                assertPlanned(engine, sqlExecutionContext, "(SELECT ts, x FROM t) UNION (SELECT ts, x FROM t WHERE x > 2)", SetOperationPlan.class,
                        operation -> Assert.assertNull(PhysicalProperties.randomAccessInput(operation)));
                assertPlanned(engine, sqlExecutionContext, "SELECT a.ts, b.x FROM t a CROSS JOIN t b", JoinPlan.class,
                        join -> Assert.assertNull(PhysicalProperties.randomAccessInput(join)));
                final String latest = "SELECT ts, k, x FROM (SELECT a.ts, a.k, b.x FROM u a CROSS JOIN t b) LATEST ON ts PARTITION BY k";
                assertPlanned(engine, sqlExecutionContext, latest, LatestByPlan.class, latestBy -> {
                    Assert.assertEquals(LatestByPlan.Algorithm.MATERIALIZED, latestBy.getAlgorithm());
                    Assert.assertSame(PlanToFactoryRules.latestByBase(latestBy), PhysicalProperties.randomAccessInput(latestBy));
                });
                assertPlanned(engine, sqlExecutionContext, "SELECT ts, k, x FROM u LATEST ON ts PARTITION BY k", LatestByPlan.class,
                        latestBy -> Assert.assertNull(PhysicalProperties.randomAccessInput(latestBy)));
                assertPlanned(engine, sqlExecutionContext, "SELECT ts, k, x FROM (SELECT * FROM u LIMIT 10) LATEST ON ts PARTITION BY k", LatestByPlan.class,
                        latestBy -> {
                            Assert.assertNull(PlanToFactoryRules.latestByScan(latestBy));
                            Assert.assertNotEquals(LatestByPlan.Algorithm.MATERIALIZED, latestBy.getAlgorithm());
                            Assert.assertNull(PhysicalProperties.randomAccessInput(latestBy));
                        });
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializedLatestByOverStreamGroupingAndFillOrdering() throws Exception {
        final boolean savedParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE metrics (ts TIMESTAMP, k INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO metrics VALUES
                            ('2024-01-01T00:00:00.000000Z', 1, 10.0),
                            ('2024-01-01T00:30:00.000000Z', 2, 20.0),
                            ('2024-01-01T01:00:00.000000Z', 1, 30.0),
                            ('2024-01-01T02:00:00.000000Z', 2, 40.0),
                            ('2024-01-01T02:15:00.000000Z', 3, 50.0)
                        """);

                final String latestOverSampleBy = """
                        SELECT ts, k, s
                        FROM (SELECT ts, k, sum(v) s FROM metrics SAMPLE BY 1h)
                        LATEST ON ts PARTITION BY k
                        """;
                // reading an input again that draws random values would give the winners other values than those that chose them
                final String latestOverRandom = "SELECT * FROM (SELECT ts, rnd_int(0, 5, 0) k, v FROM metrics) LATEST ON ts PARTITION BY k";
                final PlanShape.PlanAssertion<LatestByPlan> isCopied = latestBy -> {
                    Assert.assertEquals(LatestByPlan.Algorithm.COPY, latestBy.getAlgorithm());
                    Assert.assertNull(PhysicalProperties.randomAccessInput(latestBy));
                    Assert.assertEquals(PhysicalProperties.Capability.NO, PhysicalProperties.supportsRandomAccess(latestBy));
                    Assert.assertEquals(PlanToFactoryRules.InputAccess.ONCE, PlanToFactoryRules.inputAccess(latestBy, 0));
                    Assert.assertTrue(PlanToFactoryRules.isInputRowCopied(latestBy, 0));
                    Assert.assertFalse(PlanToFactoryRules.isRewoundInput(latestBy, 0));
                    Assert.assertNull(latestBy.getChild().getOutputCopy());
                };
                final QueryEngine saved = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    assertPlanned(engine, sqlExecutionContext, latestOverSampleBy, LatestByPlan.class, isCopied);
                    assertPlanned(engine, sqlExecutionContext, latestOverRandom, LatestByPlan.class, isCopied);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    assertPlanned(engine, sqlExecutionContext, latestOverRandom, LatestByPlan.class, isCopied);
                    assertPlanned(engine, sqlExecutionContext, latestOverSampleBy, LatestByPlan.class, latestBy -> {
                        Assert.assertEquals(LatestByPlan.Algorithm.MATERIALIZED, latestBy.getAlgorithm());
                        Assert.assertSame(PlanToFactoryRules.latestByBase(latestBy), PhysicalProperties.randomAccessInput(latestBy));
                        Assert.assertEquals(PlanToFactoryRules.InputAccess.REREAD, PlanToFactoryRules.inputAccess(latestBy, 0));
                        Assert.assertFalse(PlanToFactoryRules.isInputRowCopied(latestBy, 0));
                        Assert.assertTrue(PlanToFactoryRules.isRewoundInput(latestBy, 0));
                    });

                    // the cursor of LEGACY does not compute the buckets again on a rewind
                    try (RecordCursorFactory factory = select(latestOverSampleBy)) {
                        Assert.assertFalse(factory.isRewindRecomputing());
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int firstPass = 0;
                            while (cursor.hasNext()) {
                                firstPass++;
                            }
                            Assert.assertEquals(3, firstPass);
                            cursor.toTop();
                            int secondPass = 0;
                            while (cursor.hasNext()) {
                                secondPass++;
                            }
                            Assert.assertEquals(3, secondPass);
                        }
                    }

                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        assertQuery(latestOverSampleBy + " ORDER BY k")
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns("""
                                        ts\tk\ts
                                        2024-01-01T01:00:00.000000Z\t1\t30.0
                                        2024-01-01T02:00:00.000000Z\t2\t40.0
                                        2024-01-01T02:00:00.000000Z\t3\t50.0
                                        """);
                        assertQuery("SELECT ts, k, s FROM (" + latestOverSampleBy + ") LIMIT -2")
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .timestamp("ts")
                                .returns("""
                                        ts\tk\ts
                                        2024-01-01T02:00:00.000000Z\t2\t40.0
                                        2024-01-01T02:00:00.000000Z\t3\t50.0
                                        """);
                        assertQuery("SELECT ts, sum(v) s FROM metrics GROUP BY ts ORDER BY ts DESC")
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .timestampDesc("ts")
                                .returns("""
                                        ts\ts
                                        2024-01-01T02:15:00.000000Z\t50.0
                                        2024-01-01T02:00:00.000000Z\t40.0
                                        2024-01-01T01:00:00.000000Z\t30.0
                                        2024-01-01T00:30:00.000000Z\t20.0
                                        2024-01-01T00:00:00.000000Z\t10.0
                                        """);
                        assertQuery("SELECT ts, sum(v) s FROM metrics WHERE k = 1 SAMPLE BY 1h FILL(LINEAR) ORDER BY ts")
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .timestamp("ts")
                                .returns("""
                                        ts\ts
                                        2024-01-01T00:00:00.000000Z\t10.0
                                        2024-01-01T01:00:00.000000Z\t30.0
                                        """);
                        assertQuery("SELECT ts, sum(v) s FROM metrics WHERE k = 2 SAMPLE BY 1h FILL(PREV) ORDER BY ts")
                                .noLeakCheck()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .timestamp("ts")
                                .returns("""
                                        ts\ts
                                        2024-01-01T00:00:00.000000Z\t20.0
                                        2024-01-01T01:00:00.000000Z\t20.0
                                        2024-01-01T02:00:00.000000Z\t40.0
                                        """);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(saved);
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = savedParanoia;
        }
    }

    @Test
    public void testRowBoundFollowsInputsThatKeepOrDropRows() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertRowBound("SELECT * FROM t", "t", Long.MAX_VALUE);
            assertRowBound("SELECT ts, x + 1 y FROM t WHERE x > 1", "t", Long.MAX_VALUE);
            assertRowBound("SELECT x, count() FROM t GROUP BY x", "t", Long.MAX_VALUE);
            assertRowBound("SELECT DISTINCT x FROM t", "t", Long.MAX_VALUE);
            assertRowBound("SELECT * FROM (SELECT * FROM t LIMIT 3) LIMIT 2", "t", 2);
            assertRowBound("SELECT * FROM t LIMIT 1, 3", "t", 2);
            bindVariableService.setLong("n", 2);
            assertRowBound("SELECT * FROM t LIMIT :n", "t", Long.MAX_VALUE);
            assertRowBound("SELECT * FROM (SELECT * FROM t LIMIT :n) LIMIT 2", "t", 2);
            // a sort and a window return the rows of their input
            assertRowBound("SELECT * FROM (SELECT * FROM t ORDER BY x) LIMIT 2", "t", 2);
            assertRowBound("SELECT * FROM t ORDER BY x", "t", Long.MAX_VALUE);
            assertRowBound("SELECT ts, x, row_number() OVER (ORDER BY x DESC) n FROM t", "t", Long.MAX_VALUE);
            // a GROUP BY without keys returns a row for an empty input, and a set operation reads two inputs
            assertRowBound("SELECT count() FROM t", null, Long.MAX_VALUE);
            assertRowBound("SELECT * FROM (SELECT * FROM t UNION ALL SELECT * FROM t) LIMIT 2", null, 2);
            assertQuery("SELECT * FROM (SELECT * FROM t LIMIT 3) LIMIT 2")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T01:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testRowBoundLimitCountsRowsOfConstantBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lt AS (SELECT x FROM long_sequence(20))");
            assertLimitCount("3", 3, 3);
            assertLimitCount("-3", 3, 3);
            assertLimitCount("0", 0, 0);
            assertLimitCount("2, 5", 3, 3);
            assertLimitCount("5, 2", 3, 3);
            assertLimitCount("4, 4", 0, 0);
            assertLimitCount("-5, -2", 3, 3);
            assertLimitCount("-2, -5", 3, 3);
            assertLimitCount("-3, 0", 3, 3);
            assertLimitCount("2, -1", Long.MAX_VALUE, 17);
            assertLimitCount("0, -2", Long.MAX_VALUE, 18);
            assertLimitCount("NULL::LONG", Long.MAX_VALUE, 20);
            assertLimitCount("NULL::LONG, 5", 5, 5);
            assertLimitCount("NULL::LONG, -2", Long.MAX_VALUE, 18);
        });
    }

    @Test
    public void testRuntimeLimitsFollowBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setLong("n", 2);
            bindVariableService.setLong("m", 2);
            assertRuntimeLimits("SELECT a.x, b.x FROM t a JOIN t b ON a.x = b.x", true, true);
            assertRuntimeLimits("SELECT a.x, b.x FROM t a JOIN (SELECT * FROM t WHERE x > 1 LIMIT :n) b ON a.x = b.x", false, true);
            assertRuntimeLimits("SELECT a.x, b.x FROM (SELECT * FROM t LIMIT :n) a JOIN (SELECT * FROM (SELECT * FROM t LIMIT :n) LIMIT 2) b ON a.x = b.x", true, true);
            assertRuntimeLimits("SELECT a.x, b.x FROM (SELECT * FROM t LIMIT :n) a JOIN (SELECT * FROM t LIMIT :m) b ON a.x = b.x", false, false);
            assertRuntimeLimits("SELECT a.x, b.x FROM (SELECT * FROM t LIMIT :n) a JOIN (SELECT * FROM t LIMIT 1, :n) b ON a.x = b.x", false, false);
        });
    }

    @Test
    public void testSequencedUpdateRecordedAtBinding() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE nw (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertSequencedUpdate(true, "UPDATE w SET x = 2 WHERE x > 0");
            assertSequencedUpdate(false, "UPDATE nw SET x = 2 WHERE x > 0");
        });
    }

    @Test
    public void testSharedConsumerCountMakesSharedCursorsKnown() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String sql = """
                    SELECT o.x, o.s, r.y, d.z
                    FROM (SELECT x, string_agg(x::STRING, ',') s FROM t WHERE x <= 2 GROUP BY x) o
                    JOIN LATERAL (SELECT x y FROM t WHERE x <= o.x) r
                    JOIN LATERAL (SELECT x z FROM t WHERE x >= o.x + 2) d
                    ORDER BY o.x, r.y, d.z
                    """;
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final AggregatePlan source = find(compiler.getPlanForTesting(), AggregatePlan.class);
                Assert.assertEquals(AggregatePlan.Algorithm.SERIAL, source.getAlgorithm());
                Assert.assertEquals(2, source.getSharedConsumerCount());
                Assert.assertEquals(Capability.YES, PhysicalProperties.supportsSharedCursors(source));
            }
            assertQuery(sql)
                    .expectSize()
                    .withPlanContaining("(Shared)")
                    .withBatchPlanContaining("Shared Result #1", "Shared Read #1", "rows: stored for 3 readers")
                    .returns("""
                            x\ts\ty\tz
                            1\t1\t1\t3
                            1\t1\t1\t4
                            2\t2\t1\t4
                            2\t2\t2\t4
                            """);
        });
    }

    @Test
    public void testSourceReadRecordedOnDecorrelationDomain() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE u (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u VALUES ('2024-01-03T00:00:00.000000Z', 5)");
            final String lateral = " o JOIN LATERAL (SELECT x y FROM t WHERE x <= o.x) r ORDER BY o.x, r.y";
            assertSourceRead(ReadPlan.Algorithm.SHARED, null, "SELECT o.x, o.c, r.y FROM (SELECT x, count() c FROM t GROUP BY x)" + lateral);
            final String union = "SELECT o.x, r.c FROM (SELECT x, count() c FROM t GROUP BY x UNION SELECT x, count() c FROM u GROUP BY x) o"
                    + " CROSS JOIN LATERAL (SELECT count() c FROM t WHERE t.x > o.x) r ORDER BY o.x";
            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            // BATCH lowers UNION into a shareable pipeline, so the decorrelation domain reads it SHARED;
            // LEGACY keeps SetOperationPlan and falls back to REGENERATED.
            assertSourceRead(isBatch ? ReadPlan.Algorithm.SHARED : ReadPlan.Algorithm.REGENERATED, null, union);
            assertSourceRead(null, null, "SELECT o.x, r.y FROM (SELECT x FROM t UNION ALL SELECT x FROM u)" + lateral);
            final String groupingSets = "SELECT o.x, r.c FROM (SELECT x, count() n FROM t GROUP BY ROLLUP(x)) o"
                    + " CROSS JOIN LATERAL (SELECT count() c FROM t WHERE t.x > o.x) r ORDER BY o.x";
            // On BATCH, SubplanSharing keeps a REGENERATED SourceReadPlan for ROLLUP and count()
            // domains; LEGACY copies those sources directly without a SourceReadPlan.
            final ReadPlan.Algorithm nonSharedRead = isBatch ? ReadPlan.Algorithm.REGENERATED : null;
            assertSourceRead(nonSharedRead, null, groupingSets);
            final String counts = " CROSS JOIN LATERAL (SELECT count() c FROM t WHERE t.x > o.x) r ORDER BY o.x";
            final String countUnion = "SELECT o.x, r.c FROM (SELECT count() x FROM t UNION ALL SELECT count() x FROM u) o" + counts;
            // a count serves no shared cursor, so the domain copies a source it heads
            assertSourceRead(nonSharedRead, null, "SELECT o.x, r.c FROM (SELECT count() x FROM t) o" + counts);
            assertSourceRead(nonSharedRead, null, countUnion);
            assertSourceRead(null, null, "SELECT o.x, o.n, r.y FROM (SELECT x, rnd_int() n FROM t)" + lateral);
            assertSourceRead(ReadPlan.Algorithm.SHARED, RowCopy.SHARED, "SELECT o.x, o.n, r.y FROM (SELECT x + rnd_int(0, 1, 0) * 0 x, x n FROM t)" + lateral);
            // On BATCH, WidePayloadJoinDeferral prunes the unread unique LEFT JOIN l, simplifying o to a plain table scan (REGENERATED).
            assertSourceRead(isBatch ? ReadPlan.Algorithm.REGENERATED : ReadPlan.Algorithm.SHARED,
                    isBatch ? null : RowCopy.SHARED,
                    "SELECT o.x, r.y FROM (SELECT t.x, l.c FROM t CROSS JOIN LATERAL (SELECT count() c FROM u WHERE u.x > t.x) l)" + lateral);
            assertQuery(union)
                    .returns("""
                            x\tc
                            1\t3
                            2\t2
                            3\t1
                            4\t0
                            5\t0
                            """);
            assertQuery(countUnion)
                    .returns("""
                            x\tc
                            1\t3
                            4\t0
                            """);
            assertQuery(groupingSets)
                    .returns("""
                            x\tc
                            null\t0
                            1\t3
                            2\t2
                            3\t1
                            4\t0
                            """);
        });
    }

    @Test
    public void testSharedCursorsFollowGroupByAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY NONE");
            execute("INSERT INTO s VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1), ('2024-01-01T01:00:00.000000Z', 'b', 2), ('2024-01-01T02:00:00.000000Z', 'a', 3)");
            final String parallel = "SELECT x, count() c FROM t GROUP BY x";
            final String serial = "SELECT x, string_agg(x::string, ',') s FROM t GROUP BY x";
            // nothing else reads the rows, so the parallel and the serial one hold no functions for a shared cursor
            assertSharedCursors(AggregatePlan.Algorithm.PARALLEL, Capability.NO, parallel);
            assertSharedCursors(AggregatePlan.Algorithm.VECTORISED, Capability.YES, "SELECT sym, count() c FROM s GROUP BY sym");
            assertSharedCursors(AggregatePlan.Algorithm.SERIAL, Capability.NO, serial);
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertSharedCursors(AggregatePlan.Algorithm.SERIAL, Capability.NO, parallel);
                assertDomainServesSharedCursors(AggregatePlan.Algorithm.SERIAL);
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(true);
            }
            assertDomainServesSharedCursors(AggregatePlan.Algorithm.PARALLEL);
            assertQuery(parallel + " ORDER BY x")
                    .expectSize()
                    .withPlanContaining("Async Group By")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [x]
                              1 - keys: [x]
                                  values: [count() AS c]
                            """)
                    .returns("""
                            x\tc
                            1\t1
                            2\t1
                            3\t1
                            4\t1
                            """);
            assertQuery(serial + " ORDER BY x")
                    .expectSize()
                    .withPlanContaining("GroupBy")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [x]
                              1 - keys: [x]
                                  values: [string_agg(x::STRING, ',') AS s]
                            """)
                    .returns("""
                            x\ts
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            """);
        });
    }

    @Test
    public void testSymbolCallDeniesParallelGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, l LONG, l256 LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, 0x01),
                        ('2024-01-01T01:00:00.000000Z', 2, 0x02),
                        ('2024-01-01T02:00:00.000000Z', 3, 0x01)
                    """);
            assertQuery("SELECT l256::symbol k, count() c FROM t GROUP BY k ORDER BY k")
                    .expectSize()
                    .withPlanContaining("GroupBy")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                              1 - keys: [l256::SYMBOL AS k]
                                  values: [count() AS c]
                            """)
                    .returns("""
                            k\tc
                            1\t2
                            2\t1
                            """);
            assertQuery("SELECT length(l256::symbol) k, count() c FROM t GROUP BY k ORDER BY k")
                    .expectSize()
                    .withPlanContaining("GroupBy")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                              1 - keys: [length(l256::SYMBOL) AS k]
                                  values: [count() AS c]
                            """)
                    .returns("""
                            k\tc
                            1\t3
                            """);
            assertQuery("SELECT l256::string k, count() c FROM t GROUP BY k ORDER BY k")
                    .expectSize()
                    .withPlanContaining("Async Group By")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                              1 - keys: [l256::STRING AS k]
                                  values: [count() AS c]
                            """)
                    .returns("""
                            k\tc
                            0x01\t2
                            0x02\t1
                            """);
        });
    }

    @Test
    public void testSymbolSubqueryScanReadsForward() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL INDEX, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 1),
                        ('2024-01-01T01:00:00.000000Z', 'b', 2),
                        ('2024-01-02T00:00:00.000000Z', 'a', 3)
                    """);
            execute("CREATE TABLE k (sym SYMBOL)");
            execute("INSERT INTO k VALUES ('a')");
            final String sql = "SELECT * FROM s WHERE sym IN (SELECT sym FROM k)";
            assertPlanned(engine, sqlExecutionContext, sql + " ORDER BY ts DESC", ScanPlan.class, scan -> {
                Assert.assertEquals(ScanPlan.AccessPath.SYMBOL_SUBQUERY, scan.getAccessPath());
                // BATCH supports backward SYMBOL_SUBQUERY scans directly; LEGACY reads SYMBOL_SUBQUERY forward only.
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    Assert.assertEquals(SortDirection.DESCENDING, scan.getScanDirection());
                    Assert.assertEquals(ScanDirection.BACKWARD, PhysicalProperties.scanDirection(scan));
                } else {
                    Assert.assertEquals(SortDirection.ASCENDING, scan.getScanDirection());
                    Assert.assertEquals(ScanDirection.FORWARD, PhysicalProperties.scanDirection(scan));
                }
            });
            assertDirection(ScanDirection.FORWARD, sql);
            assertQuery(sql + " ORDER BY ts DESC")
                    .timestampDesc("ts")
                    .returns("""
                            ts\tsym\tx
                            2024-01-02T00:00:00.000000Z\ta\t3
                            2024-01-01T00:00:00.000000Z\ta\t1
                            """);
        });
    }

    @Test
    public void testTimeFrameCursorOverScans() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE s (ts TIMESTAMP, sym SYMBOL INDEX, x LONG) TIMESTAMP(ts) PARTITION BY NONE");
            execute("INSERT INTO s VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1), ('2024-01-01T01:00:00.000000Z', 'b', 2)");
            execute("CREATE TABLE n (ts TIMESTAMP, ts2 TIMESTAMP, x LONG)");
            execute("INSERT INTO n SELECT ts, ts, x FROM t");
            execute("CREATE TABLE r AS (SELECT * FROM n) TIMESTAMP(ts) PARTITION BY DAY");
            assertTimeFrame(Capability.YES, "SELECT ts, x FROM t");
            assertTimeFrame(Capability.YES, "SELECT ts, x FROM n TIMESTAMP(ts)");
            assertTimeFrame(Capability.YES, "SELECT ts2, x FROM n TIMESTAMP(ts2)");
            assertTimeFrame(Capability.NO, "SELECT ts, x FROM n");
            assertTimeFrame(Capability.NO, "SELECT ts2, x FROM r TIMESTAMP(ts2)");
            assertTimeFrame(Capability.YES, "SELECT ts, x FROM t WHERE ts IN '2024-01-01'");
            assertTimeFrame(Capability.NO, "SELECT ts, x FROM t WHERE x > 1");
            assertTimeFrame(Capability.NO, "SELECT x FROM t");
            assertTimeFrame(Capability.NO, "SELECT ts, x FROM t ORDER BY ts DESC");
            assertTimeFrame(Capability.NO, "SELECT ts, sym FROM s WHERE sym = 'a'");
            assertQuery("SELECT t.ts, t.x, s.sym FROM t ASOF JOIN s")
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |  1 | └─Asof Join Frame Lookup |       |       1 |
                            |  2 |   ├─Table Scan           | t     |       1 |
                            |  3 |   └─Table Scan           | s     |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [t.ts, t.x, s.sym]
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tx\tsym
                            2024-01-01T00:00:00.000000Z\t1\ta
                            2024-01-01T01:00:00.000000Z\t2\tb
                            2024-01-01T02:00:00.000000Z\t3\tb
                            2024-01-02T00:00:00.000000Z\t4\tb
                            """);
        });
    }

    @Test
    public void testUndecidedAccessPathKeepsScanTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile("SELECT ts, x FROM t", sqlExecutionContext).getRecordCursorFactory()
            ) {
                LogicalPlan plan = compiler.getPlanForTesting();
                while (!(plan instanceof ScanPlan)) {
                    plan = plan.inputAt(0);
                }
                final ScanPlan scan = (ScanPlan) plan;
                Assert.assertEquals(0, scan.getOutput().getTimestampIndex());
                Assert.assertEquals(0, PhysicalProperties.timestampIndex(scan));
                scan.clearAccessPath();
                Assert.assertEquals(0, PhysicalProperties.timestampIndex(scan));
            }
        });
    }

    @Test
    public void testWindowJoinAlgorithmFollowsAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sl (ts TIMESTAMP, y LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T01:00:00.000000Z', 2), ('2024-01-01T02:30:00.000000Z', 3)");
            execute("INSERT INTO sl VALUES ('2024-01-01T00:30:00.000000Z', 10), ('2024-01-01T01:30:00.000000Z', 20), ('2024-01-01T02:00:00.000000Z', 30)");
            final String parallel = "SELECT m.ts, sum(sl.y) s FROM m WINDOW JOIN sl RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW";
            final String serial = "SELECT m.ts, string_agg(sl.y::string, ',') s FROM m WINDOW JOIN sl RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW";
            assertWindowJoin(WindowJoinStep.Algorithm.PARALLEL, parallel);
            assertWindowJoin(WindowJoinStep.Algorithm.SERIAL, serial);
            assertQuery(parallel)
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Async Window Join")
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window Join  |       |       1 |
                            |  2 |   ├─Table Scan | m     |       1 |
                            |  3 |   └─Table Scan | sl    |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, s]
                              1 - range: between 1h preceding and current row
                                  prevailing: include
                                  values: [sum(y) AS s]
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\tnull
                            2024-01-01T01:00:00.000000Z\t10
                            2024-01-01T02:30:00.000000Z\t50
                            """);
            assertQuery(serial)
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Window Join
                              window lo: 3600000000 preceding (include prevailing)
                              window hi: current row
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: m
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: sl
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Projection     |       |       1 |
                            |  1 | └─Window Join  |       |       1 |
                            |  2 |   ├─Table Scan | m     |       1 |
                            |  3 |   └─Table Scan | sl    |       1 |
                            -----------------------------------------
                            
                              0 - columns: [ts, s]
                              1 - range: between 1h preceding and current row
                                  prevailing: include
                                  values: [string_agg(y::STRING, ',') AS s]
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\t
                            2024-01-01T01:00:00.000000Z\t10
                            2024-01-01T02:30:00.000000Z\t20,30
                            """);
        });
    }

    @Test
    public void testWindowPassCountDecidesLimitedSort() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertRandomAccess(Capability.YES, "SELECT ts, x, sum(x) OVER () s FROM t");
            assertRandomAccess(Capability.NO, "SELECT ts, x, sum(x) OVER (ORDER BY ts) s FROM t");
            assertQuery("SELECT * FROM (SELECT ts, x, sum(x) OVER () s FROM t) ORDER BY x DESC LIMIT 1, 3")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: 1 hi: 3
                              keys: [x desc]
                                CachedWindowLight
                                  unorderedFunctions: [sum(x) over ()]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Top K             |       |       1 |
                            |  1 | └─Projection      |       |       1 |
                            |  2 |   └─Cached Window |       |       1 |
                            |  3 |     └─Table Scan  | t     |       1 |
                            --------------------------------------------
                            
                              0 - keys: [x desc]
                                  limit: 1, 3
                              1 - columns: [ts, x, s]
                              2 - functions: [sum(x) AS s]
                                  frame: range between unbounded preceding and current row
                            """)
                    .returns("""
                            ts\tx\ts
                            2024-01-01T02:00:00.000000Z\t3\t10.0
                            2024-01-01T01:00:00.000000Z\t2\t10.0
                            """);
            assertQuery("SELECT * FROM (SELECT ts, x, sum(x) OVER (ORDER BY ts) s FROM t) ORDER BY x DESC LIMIT 1, 3")
                    .expectSize()
                    .withPlan("""
                            Encode sort lo: 1 hi: 3
                              keys: [x desc]
                                Window
                                  functions: [sum(x) over (rows between unbounded preceding and current row)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Top K            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - keys: [x desc]
                                  limit: 1, 3
                              1 - columns: [ts, x, s]
                              2 - functions: [sum(x) AS s]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                            """)
                    .returns("""
                            ts\tx\ts
                            2024-01-01T02:00:00.000000Z\t3\t6.0
                            2024-01-01T01:00:00.000000Z\t2\t3.0
                            """);
        });
    }

    private static void assertDirection(ScanDirection expected, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(expected, PhysicalProperties.scanDirection(compiler.getPlanForTesting()));
            Assert.assertEquals(expected, ScanDirection.of(factory.getScanDirection()));
        }
    }

    private static void assertDomainServesSharedCursors(AggregatePlan.Algorithm algorithm) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignore = compiler.compile("""
                        SELECT t.x, l.x FROM t JOIN LATERAL (
                            SELECT a.x FROM t a WHERE a.x = t.x AND a.ts >= t.ts
                            UNION ALL
                            SELECT b.x FROM t b WHERE b.x = t.x AND b.ts >= t.ts
                        ) l
                        """, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final DomainReadPlan read = find(compiler.getPlanForTesting(), DomainReadPlan.class);
            Assert.assertEquals(ReadPlan.Algorithm.SHARED, read.getAlgorithm());
            Assert.assertEquals(algorithm, read.getProducer().getAlgorithm());
            Assert.assertEquals(Capability.YES, PhysicalProperties.supportsSharedCursors(read.getProducer()));
        }
    }

    private static void assertFilterAlgorithm(FilterPlan.Algorithm expected, String sql) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, FilterPlan.class, filter -> Assert.assertEquals(expected, filter.getAlgorithm()));
    }

    private static void assertFilterLimit(String sql, Capability expected) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan filter = find(compiler.getPlanForTesting(), FilterPlan.class);
            Assert.assertEquals(expected, PhysicalProperties.implementsLimit(filter));
            Assert.assertEquals(Capability.YES, PhysicalProperties.implementsLimit(compiler.getPlanForTesting()));
            // BatchRecordCursorFactory does not override LEGACY RecordCursorFactory.implementsLimit().
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                Assert.assertTrue(factory.implementsLimit());
            }
        }
    }

    /**
     * Asserts that a folded constant predicate leaves every property the planner reads known, over a scan, over an
     * aggregate, in an ASOF slave and as a window join filter.
     */
    private static void assertKnownProperties(String predicate, JoinInput.Algorithm temporalAlgorithm) throws Exception {
        final String[] queries = {
                "SELECT * FROM t WHERE " + predicate,
                "SELECT * FROM (SELECT x, count() c FROM t GROUP BY x) WHERE " + predicate,
                "SELECT * FROM t ASOF JOIN (SELECT * FROM t WHERE " + predicate + ") s",
                "SELECT t.ts, sum(s.x) FROM t WINDOW JOIN t s ON " + predicate + " RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW"
        };
        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
        final PlanVerifier verifier = PlanVerifier.newStandalone();
        verifier.setBatchEngine(isBatch);
        for (String sql : queries) {
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final LogicalPlan plan = compiler.getPlanForTesting();
                verifier.verify(plan, PlanStage.PHYSICAL, "access path planning");
                final Capability isRandomAccess = PhysicalProperties.supportsRandomAccess(plan);
                final Capability isPageFrameSupported = PhysicalProperties.supportsPageFrameCursor(plan);
                final Capability isTimeFrameSupported = PhysicalProperties.supportsTimeFrameCursor(plan);
                Assert.assertNotEquals(sql, Capability.UNKNOWN, isRandomAccess);
                Assert.assertNotEquals(sql, Capability.UNKNOWN, isPageFrameSupported);
                Assert.assertNotEquals(sql, Capability.UNKNOWN, isTimeFrameSupported);
                // PhysicalProperties models LEGACY factory capabilities; BatchRecordCursorFactory reports false for these.
                if (!isBatch) {
                    Assert.assertEquals(sql, isRandomAccess == Capability.YES, factory.recordCursorSupportsRandomAccess());
                    Assert.assertEquals(sql, isPageFrameSupported == Capability.YES, factory.supportsPageFrameCursor());
                    Assert.assertEquals(sql, isTimeFrameSupported == Capability.YES, factory.supportsTimeFrameCursor());
                }
                final JoinPlan join = find(plan, JoinPlan.class);
                if (join != null && temporalAlgorithm != null) {
                    Assert.assertEquals(sql, temporalAlgorithm, join.getOrderedInputs().getQuick(1).getAlgorithm());
                }
            }
        }
    }

    private static void assertLimitCount(String limit, long bound, long expectedRowCount) throws Exception {
        final String sql = "SELECT * FROM lt LIMIT " + limit;
        assertRowBound(sql, "lt", bound);
        long rowCount = 0;
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                rowCount++;
            }
        }
        Assert.assertEquals(sql, expectedRowCount, rowCount);
    }

    private static void assertNoProof(Runnable call, String message) {
        AssertionError error = null;
        try {
            call.run();
        } catch (AssertionError e) {
            error = e;
        }
        Assert.assertNotNull(message, error);
        TestUtils.assertContains(error.getMessage(), message);
    }

    private static void assertRandomAccess(Capability expected, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(expected, PhysicalProperties.supportsRandomAccess(compiler.getPlanForTesting()));
            // BatchRecordCursorFactory does not support random access; verify LEGACY factory agreement.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                Assert.assertEquals(expected == Capability.YES, factory.recordCursorSupportsRandomAccess());
            }
        }
    }

    private static void assertResidualAlgorithm(FilterPlan.Algorithm expected, Capability isRandomAccess, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan filter = find(compiler.getPlanForTesting(), FilterPlan.class);
            Assert.assertNull(((FilterPlan) filter).getAlgorithm());
            Assert.assertEquals(expected, find(filter, ScanPlan.class).getResidualAlgorithm());
            Assert.assertEquals(isRandomAccess, PhysicalProperties.supportsRandomAccess(filter));
            // BatchRecordCursorFactory does not support random access; verify LEGACY factory agreement.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                Assert.assertEquals(isRandomAccess == Capability.YES, factory.recordCursorSupportsRandomAccess());
            }
        }
    }

    private static void assertSequencedUpdate(boolean expected, String sql) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (UpdateOperation ignore = compiler.compile(sql, sqlExecutionContext).getUpdateOperation()) {
                final FilterPlan filter = find(compiler.getPlanForTesting(), FilterPlan.class);
                Assert.assertEquals(expected, ((ScanPlan) filter.getChild()).isSequencedUpdate());
                Assert.assertEquals(!expected, PlanToFactoryRules.isFusedFilter(filter));
            }
        }
    }

    private static void assertSharedCursors(AggregatePlan.Algorithm algorithm, Capability expected, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final AggregatePlan aggregate = find(plan, AggregatePlan.class);
            Assert.assertEquals(algorithm, aggregate.getAlgorithm());
            Assert.assertEquals(expected, PhysicalProperties.supportsSharedCursors(aggregate));
            // factory.getBaseFactory() inspects LEGACY's aggregate factory; BATCH wraps execution in BatchRecordCursorFactory.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                Assert.assertEquals(expected == Capability.YES, factory.getBaseFactory().supportsSharedCursors());
            }
        }
    }

    private static void assertSourceRead(@Nullable ReadPlan.Algorithm expected, RowCopy expectedCopy, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final SourceReadPlan read = find(compiler.getPlanForTesting(), SourceReadPlan.class,
                    sourceRead -> Chars.equals("o", sourceRead.getSource().getBindingAlias()));
            if (expected == null) {
                Assert.assertNull(read);
                return;
            }
            Assert.assertNotNull(read);
            Assert.assertEquals(expected, read.getAlgorithm());
            Assert.assertEquals(expectedCopy, read.getSource().getInput().getOutputCopy());
        }
    }

    private static void assertTimeFrame(Capability expected, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(expected, PhysicalProperties.supportsTimeFrameCursor(compiler.getPlanForTesting()));
            // BatchRecordCursorFactory does not expose time-frame cursors; verify LEGACY factory agreement.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                Assert.assertEquals(expected == Capability.YES, factory.supportsTimeFrameCursor());
            }
        }
    }

    private static void assertWindowJoin(WindowJoinStep.Algorithm expected, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final WindowJoinPlan windowJoin = find(plan, WindowJoinPlan.class);
            Assert.assertEquals(expected, windowJoin.getSteps().getQuick(0).getAlgorithm());
            Assert.assertEquals(Capability.NO, PhysicalProperties.followsOrderAdvice(plan));
            Assert.assertFalse(factory.followedOrderByAdvice());
        }
    }

    private static void assertRowBound(String sql, String table, long limit) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, LogicalPlan.class, plan -> {
            final ScanPlan scan = PhysicalProperties.rowBoundScan(plan);
            if (table == null) {
                Assert.assertNull(sql, scan);
            } else {
                Assert.assertNotNull(sql, scan);
                Assert.assertEquals(sql, table, scan.getTableToken().getTableName());
            }
            Assert.assertEquals(sql, limit, PhysicalProperties.rowBoundLimit(plan));
        });
    }

    private static void assertRuntimeLimits(String sql, boolean isMasterBoundBySlaveLimits, boolean isSlaveBoundByMasterLimits) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class, join -> {
            final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
            final LogicalPlan slave = join.getOrderedInputs().getQuick(1).getInput();
            Assert.assertEquals(sql, isMasterBoundBySlaveLimits, PhysicalProperties.hasRuntimeLimitsOf(master, slave));
            Assert.assertEquals(sql, isSlaveBoundByMasterLimits, PhysicalProperties.hasRuntimeLimitsOf(slave, master));
        });
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T01:00:00.000000Z', 2),
                    ('2024-01-01T02:00:00.000000Z', 3),
                    ('2024-01-02T00:00:00.000000Z', 4)
                """);
    }

    private void assertProjectionFactory(PlanToFactoryRules.ProjectionFactory expected, String factory, String batchFragment, String sql) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignore = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.assertEquals(expected, PlanToFactoryRules.projectionFactory(find(compiler.getPlanForTesting(), ProjectPlan.class)));
        }
        assertQuery(sql).noLeakCheck().withBatchPlanContaining(batchFragment).assertsPlanContaining(factory);
    }
}
