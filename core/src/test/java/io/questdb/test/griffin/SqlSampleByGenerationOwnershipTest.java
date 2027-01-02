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
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.groupby.InterpolationGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.SampleByFirstLastRecordCursorFactory;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class SqlSampleByGenerationOwnershipTest extends AbstractCairoTest {
    @Test
    public void testConstructorFailureConsumesInputsAndPreservesPrimary() throws Exception {
        assertSampleBy((fixture, compiler) -> {
            fixture.table("ts", ColumnType.TIMESTAMP_MICRO, "k", ColumnType.INT, "v", ColumnType.LONG)
                    .timestamp(0).closeFailure = new RuntimeException("input close");
            fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext,
                    "SELECT ts, sum(v) FROM owned_table(0) SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION");
            fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext,
                    "SELECT ts, k, sum(v) FROM owned_table(0) SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION");
        });
    }

    @Test
    public void testFirstLastIndexBuildsMetadataWithoutGroupByFunctionsAndOwnsFailures() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE fl (
                                ts TIMESTAMP,
                                sym SYMBOL CAPACITY 16 CACHE INDEX,
                                tag SYMBOL CAPACITY 16 CACHE,
                                v DOUBLE,
                                s STRING
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            INSERT INTO fl VALUES
                                ('2024-01-01T00:05:00.000000Z', 'A', 't1', 10.0, 'a1'),
                                ('2024-01-01T00:50:00.000000Z', 'A', 't2', 20.0, 'a2'),
                                ('2024-01-01T01:10:00.000000Z', 'A', 't3', 30.0, 'a3'),
                                ('2024-01-01T01:40:00.000000Z', 'B', 't4', 40.0, 'b1')
                            """
            );
            final String sql = "SELECT ts bucket, sym k, first(v) fv, last(v) lv, first(tag) ft, last(tag) lt "
                    + "FROM fl WHERE sym = 'A' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            assertQuery(sql)
                    .timestamp("bucket")
                    .noRandomAccess()
                    .withPlanContaining("SampleByFirstLast")
                    .withBatchPlanContaining("Sample By", "Frame Scan", "align: first observation", "filter: sym = 'A'")
                    .returns(
                            """
                                    bucket\tk\tfv\tlv\tft\tlt
                                    2024-01-01T00:05:00.000000Z\tA\t10.0\t20.0\tt1\tt2
                                    2024-01-01T01:05:00.000000Z\tA\t30.0\t30.0\tt3\tt3
                                    """
                    );
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                // SampleByFirstLastRecordCursorFactory is a LEGACY-only factory; BATCH compiles to a BatchRecordCursorFactory.
                RecordCursorFactory firstLast = factory;
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    while (!(firstLast instanceof SampleByFirstLastRecordCursorFactory) && firstLast.getBaseFactory() != null) {
                        firstLast = firstLast.getBaseFactory();
                    }
                    Assert.assertTrue(firstLast instanceof SampleByFirstLastRecordCursorFactory);
                }
                LogicalPlan plan = compiler.getPlanForTesting();
                while (!(plan instanceof SampleByPlan) && plan.inputCount() == 1) {
                    plan = plan.inputAt(0);
                }
                Assert.assertTrue(plan instanceof SampleByPlan);
                Assert.assertEquals(SampleByPlan.Algorithm.FIRST_LAST_INDEX, ((SampleByPlan) plan).getAlgorithm());
                final RecordMetadata metadata = factory.getMetadata();
                final RecordMetadata innerMetadata = firstLast.getMetadata();
                Assert.assertEquals(6, metadata.getColumnCount());
                Assert.assertEquals(6, innerMetadata.getColumnCount());
                Assert.assertEquals(0, metadata.getTimestampIndex());
                Assert.assertEquals(0, innerMetadata.getTimestampIndex());
                Assert.assertEquals("bucket", metadata.getColumnName(0));
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, innerMetadata.getColumnType(0));
                Assert.assertEquals("k", metadata.getColumnName(1));
                Assert.assertEquals(ColumnType.SYMBOL, innerMetadata.getColumnType(1));
                Assert.assertTrue(innerMetadata.isSymbolTableStatic(1));
                Assert.assertEquals("fv", metadata.getColumnName(2));
                Assert.assertEquals(ColumnType.DOUBLE, innerMetadata.getColumnType(2));
                Assert.assertEquals("lv", metadata.getColumnName(3));
                Assert.assertEquals(ColumnType.DOUBLE, innerMetadata.getColumnType(3));
                Assert.assertEquals("ft", metadata.getColumnName(4));
                Assert.assertEquals(ColumnType.SYMBOL, innerMetadata.getColumnType(4));
                Assert.assertTrue(innerMetadata.isSymbolTableStatic(4));
                Assert.assertEquals("lt", metadata.getColumnName(5));
                Assert.assertEquals(ColumnType.SYMBOL, innerMetadata.getColumnType(5));
                Assert.assertTrue(innerMetadata.isSymbolTableStatic(5));
            }
            if (isBatchEngine()) {
                // BATCH supports first()/last() on STRING columns in SAMPLE BY
                assertQuery("SELECT ts, first(s) FROM fl WHERE sym = 'A' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tfirst
                                2024-01-01T00:05:00.000000Z\ta1
                                2024-01-01T01:05:00.000000Z\ta3
                                """);
            } else {
                // Unsupported column type fails inside SampleByFirstLastRecordCursorFactory without leaking base or bounds.
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final SqlException error = Assert.assertThrows(SqlException.class, () -> compiler.compile(
                            "SELECT ts, first(s) FROM fl WHERE sym = 'A' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                            sqlExecutionContext
                    ));
                    TestUtils.assertContains(error.getMessage(), "first(), last() is not supported on data type STRING");
                }
            }
        });
    }

    @Test
    public void testInterpolationForwardsAggregateLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            final TrackingAggregate aggregate = new TrackingAggregate();
            try (InterpolationGroupByFunction interpolation = InterpolationGroupByFunction.newInstance(aggregate)) {
                interpolation.setAllocator(null);
                for (int i = 0; i < 2; i++) {
                    interpolation.init(null, sqlExecutionContext);
                    interpolation.toTop();
                    interpolation.cursorClosed();
                    interpolation.clear();
                }
            }
            Assert.assertEquals(1, aggregate.allocatorCount);
            Assert.assertEquals(2, aggregate.initCount);
            Assert.assertEquals(2, aggregate.toTopCount);
            Assert.assertEquals(2, aggregate.cursorClosedCount);
            Assert.assertEquals(2, aggregate.clearCount);
            Assert.assertEquals(1, aggregate.closeCount);
        });
    }

    @Test
    public void testInterpolationRejectsUnsupportedTypeClosingAggregatesOnce() throws Exception {
        Overrides.assumeLegacyEngine("Tests legacy SqlCodeGenerator SAMPLE BY interpolation failure ownership");
        assertSampleBy((fixture, compiler) -> {
            fixture.table("ts", ColumnType.TIMESTAMP_MICRO, "v", ColumnType.LONG)
                    .timestamp(0).closeFailure = new RuntimeException("input close");
            fixture.assertCompileFails(compiler, sqlExecutionContext,
                    "SELECT ts, sum(owned_long(v)) s, first(make_geohash(owned_long(v)::DOUBLE, 0.0, 30)) f FROM owned_table(0) SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION",
                    "Unsupported interpolation type: GEOHASH(6c)");
            Assert.assertTrue(fixture.longCount() >= 2);
        });
    }

    @Test
    public void testMixedLinearFillOwnsArrayConstantOnSuccessAndFailure() throws Exception {
        Overrides.assumeLegacyEngine("Tests legacy SqlCodeGenerator SAMPLE BY OOM sweep ownership");
        assertSampleBy((fixture, compiler) -> {
            fixture.table("ts", ColumnType.TIMESTAMP_MICRO, "v", ColumnType.DOUBLE, "arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
                    .timestamp(0).closeFailure = new RuntimeException("input close");
            final String sql = "SELECT ts, sum(v), array_elem_sum(arr) FROM owned_table(0) SAMPLE BY 1h FILL(LINEAR, ARRAY[9.0]) ALIGN TO FIRST OBSERVATION";
            fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext, sql);
            fixture.assertCompileOomSweep(compiler, sqlExecutionContext, sql);
        });
    }

    @Test
    public void testMixedLinearFillOwnsWrappedAggregateOnSuccessAndFailure() throws Exception {
        assertSampleBy((fixture, compiler) -> {
            fixture.table("ts", ColumnType.TIMESTAMP_MICRO, "v", ColumnType.LONG).timestamp(0);
            try (RecordCursorFactory ignored = compiler.compile(
                    "SELECT ts, sum(v) a, max(v) b FROM owned_table(0) SAMPLE BY 1h FILL(LINEAR, PREV) ALIGN TO FIRST OBSERVATION",
                    sqlExecutionContext
            ).getRecordCursorFactory()) {
                fixture.assertNoneClosed();
            }
            fixture.assertAllClosedOnce();
            fixture.assertCompileFails(compiler, sqlExecutionContext,
                    "SELECT ts, sum(v) a, max(v) b FROM owned_table(0) SAMPLE BY 1h FILL(LINEAR, invalid) ALIGN TO FIRST OBSERVATION",
                    "invalid fill value: invalid");
        });
    }

    @Test
    public void testTypedEntryRequiresActualTimestampAndClosesFailedInput() throws Exception {
        assertSampleBy((fixture, compiler) -> {
            final OwnershipFixture.TableSpec backward = fixture.table("ts", ColumnType.TIMESTAMP_MICRO, "v", ColumnType.LONG).timestamp(0);
            backward.scanDirection = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
            backward.closeFailure = new RuntimeException("input close");
            fixture.assertCompileFails(compiler, sqlExecutionContext,
                    "SELECT ts, sum(v) FROM owned_table(0) SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "base query does not provide ASC order over designated TIMESTAMP column");
        });
    }

    private static void assertSampleBy(SampleByAssertion assertion) throws Exception {
        assertMemoryLeak(() -> {
            try (OwnershipFixture fixture = new OwnershipFixture(engine);
                 SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertion.run(fixture, compiler);
            }
        });
    }

    @FunctionalInterface
    private interface SampleByAssertion {
        void run(OwnershipFixture fixture, SqlCompilerImpl compiler) throws Exception;
    }

    private static final class TrackingAggregate extends SumLongGroupByFunction {
        private int allocatorCount;
        private int clearCount;
        private int closeCount;
        private int cursorClosedCount;
        private int initCount;
        private int toTopCount;

        private TrackingAggregate() {
            super(LongColumn.newInstance(1));
        }

        @Override
        public void clear() {
            clearCount++;
        }

        @Override
        public void close() {
            Assert.assertEquals(1, ++closeCount);
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public void init(SymbolTableSource source, SqlExecutionContext context) {
            initCount++;
        }

        @Override
        public void setAllocator(GroupByAllocator allocator) {
            allocatorCount++;
        }

        @Override
        public void toTop() {
            toTopCount++;
        }
    }
}
