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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.groupby.CountGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountIntGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountIntGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountLongConstGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MaxDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MaxFloatGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxFloatGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MinFloatGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinFloatGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumIntGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumIntGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.math.MulLongFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class BatchAggregateOverrideTest extends AbstractCairoTest {
    private static final String GROUPED = "select sum(i+1) from t group by k";

    @Test
    public void testAggregateArgumentReadsTheRecordSuppliedByItsFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE values_in AS (SELECT x::INT i, x::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts)");
            final FunctionFactory factory = new SumIntGroupByFunctionFactory() {
                @Override
                public int getGroupByFlags(ObjList<BoundExpression> args, BindCallContext bindContext) {
                    return super.getGroupByFlags(args, bindContext) | BoundExpression.NO_PARALLELISM;
                }

                @Override
                public PartialMerge getPartialMerge() {
                    return PartialMerge.NONE;
                }

                @Override
                public boolean isArgumentReadForEveryRow() {
                    return true;
                }

                @Override
                public boolean isArgumentSum() {
                    return false;
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                    return new SumIntGroupByFunction(args.getQuick(0)) {
                        private Record input;
                        private final Record offset = new Record() {
                            @Override
                            public int getInt(int columnIndex) {
                                return input.getInt(columnIndex) + 1;
                            }
                        };

                        @Override
                        public void computeFirst(MapValue mapValue, Record record, long rowId) {
                            input = record;
                            super.computeFirst(mapValue, offset, rowId);
                        }

                        @Override
                        public void computeNext(MapValue mapValue, Record record, long rowId) {
                            input = record;
                            super.computeNext(mapValue, offset, rowId);
                        }

                        @Override
                        public boolean supportsParallelism() {
                            return false;
                        }
                    };
                }

                @Override
                public boolean supportsParallelism() {
                    return false;
                }
            };
            final String[] queries = {"SELECT sum(i + 1) FROM values_in",
                    "SELECT ts, sum(i + 1) FROM values_in SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                    "SELECT m.ts, sum(s.i + m.i) FROM values_in m WINDOW JOIN values_in s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"};
            final long[][] expected = {{18}, {7, 11}, {4, 11, 15, 19}};
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setParallelGroupByEnabled(false);
                withReplacement("sum", factory, () -> {
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(mode);
                        for (int q = 0; q < queries.length; q++) {
                            try (RecordCursorFactory cursorFactory = select(queries[q], context)) {
                                for (int pass = 0; pass < 2; pass++) {
                                    try (RecordCursor cursor = cursorFactory.getCursor(context)) {
                                        final int column = cursorFactory.getMetadata().getColumnCount() - 1;
                                        for (long value : expected[q]) {
                                            Assert.assertTrue(queries[q], cursor.hasNext());
                                            Assert.assertEquals(queries[q], value, cursor.getRecord().getLong(column));
                                        }
                                        Assert.assertFalse(queries[q], cursor.hasNext());
                                    }
                                }
                            }
                        }
                    }
                });
            }
        });
    }

    @Test
    public void testAggregateChecksRestartabilityForEachCursorOwner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items AS (SELECT x::INT i, x::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts)");
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String argument = "CASE WHEN i <= $1 OR wait_wal_table('waiting') THEN i END";
            final String[] queries = {
                    "SELECT sum(" + argument + ") FROM items",
                    "SELECT ts, sum(" + argument + ") FROM items SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                    "SELECT m.ts, sum(CASE WHEN m.i <= $1 OR wait_wal_table('waiting') THEN s.i END) FROM items m WINDOW JOIN items s "
                            + "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"
            };
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(configuration), 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("sum", new CursorLocalSum(), () -> {
                    final long[] expectedValues = {10, 3, 1};
                    for (int i = 0; i < queries.length; i++) {
                        final String sql = queries[i];
                        context.getBindVariableService().setInt(0, 1);
                        try (RecordCursorFactory factory = select(sql, context); RecordCursor first = factory.getCursor(context)) {
                            context.getBindVariableService().setInt(0, -1);
                            try (RecordCursor ignored = factory.getCursor(context)) {
                                Assert.fail("opened a cursor with a non-restartable aggregate: " + sql);
                            } catch (SqlException expected) {
                                Assert.assertEquals(sql, sql.indexOf("sum("), expected.getPosition());
                                TestUtils.assertContains(expected.getFlyweightMessage(), "aggregates that cannot repeat a call that waits");
                            }
                            context.getBindVariableService().setInt(0, 1);
                            final int column = factory.getMetadata().getColumnCount() - 1;
                            Assert.assertTrue(sql, first.hasNext());
                            Assert.assertEquals(sql, expectedValues[i], first.getRecord().getLong(column));
                            try (RecordCursor second = factory.getCursor(context)) {
                                Assert.assertTrue(sql, second.hasNext());
                                Assert.assertEquals(sql, expectedValues[i], second.getRecord().getLong(column));
                            }
                        }
                    }
                });
            }
        });
    }

    @Test
    public void testWindowJoinUsesTheAggregateStateSizeOfEachCursorOwner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items AS (SELECT x::INT i, x::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts)");
            final String sql = "SELECT m.ts, sum(s.i + $1) FROM items m WINDOW JOIN items s "
                    + "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(configuration), 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("sum", new CursorLocalSum(), () -> {
                    final int columns = 16_384;
                    context.getBindVariableService().setInt(0, columns);
                    final long beforeWide = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FAST_MAP);
                    try (RecordCursorFactory factory = select(sql, context); RecordCursor wide = factory.getCursor(context)) {
                        Assert.assertTrue(wide.hasNext());
                        Assert.assertEquals(columns + 1L, wide.getRecord().getLong(1));
                        final long beforeNarrow = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FAST_MAP);
                        final long wideBytes = beforeNarrow - beforeWide;
                        context.getBindVariableService().setInt(0, 1);
                        try (RecordCursor narrow = factory.getCursor(context)) {
                            Assert.assertTrue(narrow.hasNext());
                            Assert.assertEquals(2, narrow.getRecord().getLong(1));
                            final long narrowBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FAST_MAP) - beforeNarrow;
                            Assert.assertTrue("wide=" + wideBytes + ", narrow=" + narrowBytes, narrowBytes < wideBytes / 2);
                        }
                        context.getBindVariableService().setInt(0, columns);
                        Assert.assertTrue(wide.hasNext());
                        Assert.assertEquals(2L * columns + 3, wide.getRecord().getLong(1));
                    }
                });
            }
        });
    }

    @Test
    public void testGroupingSetMasksWithAggregateReplacement() throws Exception {
        assertMemoryLeak(() -> {
            createInput();
            final String query = "SELECT grouping_id(k, i) a, grouping_id(i, k) b, sum(i) n FROM t %s "
                    + "GROUP BY GROUPING SETS ((k), (i), (), ()) ORDER BY a, b, n";
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setParallelGroupByEnabled(false);
                withReplacement("sum", new CountInsteadOfSum(), () -> {
                    final StringSink actual = new StringSink();
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(mode);
                        TestUtils.printSql(engine, context, String.format(query, ""), actual);
                        TestUtils.assertEquals("a\tb\tn\n1\t2\t4\n2\t1\t1\n2\t1\t1\n2\t1\t1\n2\t1\t1\n3\t3\t4\n3\t3\t4\n", actual);
                        TestUtils.printSql(engine, context, String.format(query, "WHERE i < 0"), actual);
                        TestUtils.assertEquals("a\tb\tn\n3\t3\t0\n3\t3\t0\n", actual);
                    }
                });
            }
        });
    }

    @Test
    public void testAggregateReplacementRetainsItsSemantics() throws Exception {
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink plan = new StringSink();
                TestUtils.printSql(engine, sqlExecutionContext, "explain " + GROUPED, plan);
                TestUtils.assertContains(plan, "GroupBy vectorized: true");
                TestUtils.assertContains(plan, "sum+COUNT*1");
                for (QueryEngine driver : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(driver);
                    assertValue(14, GROUPED);
                }
                withReplacement("sum", new CountInsteadOfSum(), () -> {
                    for (QueryEngine driver : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(driver);
                        assertValue(4, "select sum(i) from t");
                        assertValue(4, "select sum(i+1) from t");
                        assertValue(4, "select sum(i) from t group by k");
                        assertValue(4, GROUPED);
                    }
                });
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testCorrelatedAggregateOnlySetsEmptyForAMissingGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table a (i int,k int)");
            execute("insert into a values (4,1),(5,1),(7,2)");
            execute("create table matched (k int)");
            execute("insert into matched values (1),(2)");
            execute("create table all_keys (k int)");
            execute("insert into all_keys values (1),(2),(3),(3)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final NullableCount custom = new NullableCount();
            try {
                withReplacement("sum", custom, () -> {
                    for (QueryEngine driver : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(driver);
                        for (String table : new String[]{"matched", "all_keys"}) {
                            final boolean missing = "all_keys".equals(table);
                            final String sql = "select l.v from " + table + " m join lateral "
                                    + "(select sum(i) v from a where a.k=m.k) l on true order by m.k";
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int pass = 0; pass < 2; pass++) {
                                    custom.emptyValue = 71 + pass;
                                    custom.emptyCalls = 0;
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        assertNext(cursor, 2);
                                        assertNext(cursor, Numbers.LONG_NULL);
                                        if (missing) {
                                            assertNext(cursor, custom.emptyValue);
                                            assertNext(cursor, custom.emptyValue);
                                        }
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                    Assert.assertEquals(missing ? 1 : 0, custom.emptyCalls);
                                }
                            }
                        }
                    }
                });
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testRowCountAndTimestampEndpointUseTheSelectedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp) timestamp(ts) partition by day");
            execute("insert into t values (1),(2),(3),(4)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine driver : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(driver);
                    assertValue(4, "select count() from t");
                    withReplacement("count", new BiasedRowCount(), () -> assertValue(14, "select count() from t"));
                    assertValue(4, "select max(ts)::long from t");
                    withReplacement("max", new MinimumInsteadOfMaximum(), () -> assertValue(1, "select max(ts)::long from t"));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testSerialGlobalAggregateKeepsFloatingPointAccumulationOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x v, case x % 4 when 1 then 1.0e16 when 2 then 1.0 "
                    + "when 3 then -1.0e16 else 1.0 end d from long_sequence(5004))");
            final ObservedSum sum = new ObservedSum();
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("sum", sum, () -> {
                    try (RecordCursorFactory factory = select("select sum(v), sum(d), avg(d) from t", context);
                         RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        final Record row = cursor.getRecord();
                        Assert.assertEquals(12_522_510, row.getLong(0));
                        Assert.assertEquals(1.0, row.getDouble(1), 0.0);
                        Assert.assertEquals(1.0 / 5004, row.getDouble(2), 0.0);
                        Assert.assertEquals(0, sum.rows);
                    }
                });
            }
        });
    }

    @Test
    public void testSerialGlobalAggregateUsesContiguousBatchesInOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select case when x in (1,5001) then null::long else x end v from long_sequence(5001))");
            final ObservedSum sum = new ObservedSum();
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("sum", sum, () -> {
                    final String query = "select sum(v), count(v), min(v), max(v), first(v), last(v), "
                            + "first_not_null(v), last_not_null(v) from t";
                    try (RecordCursorFactory factory = select(query, context)) {
                        for (int pass = 0; pass < 2; pass++) {
                            sum.rows = 0;
                            sum.batches = 0;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                final Record row = cursor.getRecord();
                                Assert.assertEquals(12_502_499, row.getLong(0));
                                Assert.assertEquals(4_999, row.getLong(1));
                                Assert.assertEquals(2, row.getLong(2));
                                Assert.assertEquals(5_000, row.getLong(3));
                                Assert.assertEquals(Numbers.LONG_NULL, row.getLong(4));
                                Assert.assertEquals(Numbers.LONG_NULL, row.getLong(5));
                                Assert.assertEquals(2, row.getLong(6));
                                Assert.assertEquals(5_000, row.getLong(7));
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertEquals(5_001, sum.rows);
                            Assert.assertTrue(sum.batches > 1);
                        }
                    }
                    // The slice starts inside the first physical batch.
                    sum.rows = 0;
                    try (RecordCursorFactory factory = select("select sum(v) from (select v from t limit 2, 100)", context);
                         RecordCursor cursor = factory.getCursor(context)) {
                        assertNext(cursor, 5_047);
                        Assert.assertEquals(98, sum.rows);
                    }
                    // Alternate a dense prefix, sparse batches and a dense suffix containing NULL.
                    final String mixed = "select sum(v),first(v),last(v),last_not_null(v) from ("
                            + "(select v from t limit 2) union all (select v from t where v % 2 = 0) "
                            + "union all (select v from t limit -1))";
                    try (RecordCursorFactory factory = select(mixed, context);
                         RecordCursor cursor = factory.getCursor(context)) {
                        assertNext(cursor, 6_252_502);
                        Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getLong(1));
                        Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getLong(2));
                        Assert.assertEquals(5_000, cursor.getRecord().getLong(3));
                    }
                });
            }
        });
    }

    @Test
    public void testSerialTimestampExtremesUseContiguousBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select case when x in (1, 4_000, 5_001) then null else (x * 1_000)::timestamp end ts from long_sequence(5_001))");
            final ObservedTimestampExtreme min = new ObservedTimestampExtreme(false);
            final ObservedTimestampExtreme max = new ObservedTimestampExtreme(true);
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("min", min, () -> withReplacement("max", max, () -> {
                    try (RecordCursorFactory factory = select("select min(ts)::long, max(ts)::long from t", context)) {
                        for (int pass = 0; pass < 2; pass++) {
                            min.reset();
                            max.reset();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(2_000, cursor.getRecord().getLong(0));
                                Assert.assertEquals(5_000_000, cursor.getRecord().getLong(1));
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertEquals(5_001, min.batchRows);
                            Assert.assertEquals(5_001, max.batchRows);
                            Assert.assertEquals(0, min.rows + max.rows);
                        }
                    }
                    // a sparse middle part goes row by row between dense parts, in order
                    final String mixed = "select min(ts)::long, max(ts)::long from ((select ts from t limit 3) "
                            + "union all (select ts from t where ts::long % 7_000 = 0) union all (select ts from t limit -2))";
                    try (RecordCursorFactory factory = select(mixed, context); RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2_000, cursor.getRecord().getLong(0));
                        Assert.assertEquals(5_000_000, cursor.getRecord().getLong(1));
                    }
                    try (RecordCursorFactory factory = select("select min(ts), max(ts) from t where ts is null", context);
                         RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(0));
                        Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(1));
                    }
                }));
            }
        });
    }

    @Test
    public void testSerialFloatingExtremesUseContiguousBatches() throws Exception {
        // the contiguous batches skip NULL, NaN and the infinities the way the rows do: x * 1.5 for x from 4 to 5_001
        // without 4_000, so the extremes are 6.0 and 7_501.5
        assertMemoryLeak(() -> {
            execute("""
                    create table t as (
                        select d, d::real f from (
                            select case when x in (1, 4_000) then null when x = 2 then x * 1e308 * 10 when x = 3 then -x * 1e308 * 10
                                else x * 1.5 end d
                            from long_sequence(5_001)
                        )
                    )
                    """);
            final ObservedRows minDouble = new ObservedRows();
            final ObservedRows maxDouble = new ObservedRows();
            final ObservedRows minFloat = new ObservedRows();
            final ObservedRows maxFloat = new ObservedRows();
            try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                context.setQueryEngine(QueryEngine.BATCH);
                withReplacement("min", new MinDoubleGroupByFunctionFactory() {
                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                        return new MinDoubleGroupByFunction(args.getQuick(0)) {
                            @Override
                            public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                                minDouble.batchRows += rowCount;
                                super.computeBatch(value, address, rowCount, startRowId);
                            }

                            @Override
                            public void computeNext(MapValue value, Record record, long rowId) {
                                minDouble.rows++;
                                super.computeNext(value, record, rowId);
                            }
                        };
                    }
                }, () -> withReplacement("max", new MaxDoubleGroupByFunctionFactory() {
                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                        return new MaxDoubleGroupByFunction(args.getQuick(0)) {
                            @Override
                            public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                                maxDouble.batchRows += rowCount;
                                super.computeBatch(value, address, rowCount, startRowId);
                            }

                            @Override
                            public void computeNext(MapValue value, Record record, long rowId) {
                                maxDouble.rows++;
                                super.computeNext(value, record, rowId);
                            }
                        };
                    }
                }, () -> withReplacement("min", new MinFloatGroupByFunctionFactory() {
                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                        return new MinFloatGroupByFunction(args.getQuick(0)) {
                            @Override
                            public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                                minFloat.batchRows += rowCount;
                                super.computeBatch(value, address, rowCount, startRowId);
                            }

                            @Override
                            public void computeNext(MapValue value, Record record, long rowId) {
                                minFloat.rows++;
                                super.computeNext(value, record, rowId);
                            }
                        };
                    }
                }, () -> withReplacement("max", new MaxFloatGroupByFunctionFactory() {
                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
                        return new MaxFloatGroupByFunction(args.getQuick(0)) {
                            @Override
                            public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                                maxFloat.batchRows += rowCount;
                                super.computeBatch(value, address, rowCount, startRowId);
                            }

                            @Override
                            public void computeNext(MapValue value, Record record, long rowId) {
                                maxFloat.rows++;
                                super.computeNext(value, record, rowId);
                            }
                        };
                    }
                }, () -> {
                    try (RecordCursorFactory factory = select("select min(d), max(d), min(f), max(f) from t", context)) {
                        for (int pass = 0; pass < 2; pass++) {
                            for (ObservedRows observed : new ObservedRows[]{minDouble, maxDouble, minFloat, maxFloat}) {
                                observed.batchRows = 0;
                                observed.rows = 0;
                            }
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(6.0, cursor.getRecord().getDouble(0), 0);
                                Assert.assertEquals(7_501.5, cursor.getRecord().getDouble(1), 0);
                                Assert.assertEquals(6.0f, cursor.getRecord().getFloat(2), 0);
                                Assert.assertEquals(7_501.5f, cursor.getRecord().getFloat(3), 0);
                                Assert.assertFalse(cursor.hasNext());
                            }
                            for (ObservedRows observed : new ObservedRows[]{minDouble, maxDouble, minFloat, maxFloat}) {
                                Assert.assertEquals(5_001, observed.batchRows);
                                Assert.assertEquals(0, observed.rows);
                            }
                        }
                    }
                }))));
            }
        });
    }

    @Test
    public void testCompensatedScalarKeepsInnerRowOrder() throws Exception {
        // first() declares no value over no rows here, so decorrelation gives the outer keys without inner rows an
        // empty group, which it joins to the inner rows; each group must still read its rows in table order. b holds
        // v = x and k = x % 3 for x from 1 to 5_000: the first rows of keys 1, 2 and 0 hold 1, 2 and 3, their last rows
        // 4_999, 5_000 and 4_998, and key 3 has no row
        assertMemoryLeak(() -> {
            execute("create table a as (select (x - 1)::int k from long_sequence(4))");
            execute("create table b as (select (x % 3)::int k, x::double v, x::timestamp ts from long_sequence(5_000)) timestamp(ts)");
            withReplacement("first", new FirstDoubleGroupByFunctionFactory() {
                @Override
                public EmptyInputResult getEmptyInputResult() {
                    return EmptyInputResult.UNKNOWN;
                }
            }, () -> {
                final QueryEngine saved = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine queryEngine : QueryEngine.values()) {
                        sqlExecutionContext.setQueryEngine(queryEngine);
                        assertQuery("SELECT a.k, l.f, l.g FROM a CROSS JOIN LATERAL (SELECT first(v) f, last(v) g FROM b WHERE b.k = a.k) l ORDER BY a.k")
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns("""
                                        k\tf\tg
                                        0\t3.0\t4998.0
                                        1\t1.0\t4999.0
                                        2\t2.0\t5000.0
                                        3\tnull\tnull
                                        """);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(saved);
                }
            });
        });
    }

    @Test
    public void testSumOnlyUsesIntrinsicHelpers() throws Exception {
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine driver : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(driver);
                    withReplacement("count", new UnusedCount(), () -> assertValue(14, GROUPED));
                    withReplacement("*", new UnusedProduct(), () -> assertValue(14, GROUPED));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private static void assertNext(RecordCursor cursor, long expected) {
        Assert.assertTrue(cursor.hasNext());
        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
    }

    private static void assertValue(long expected, String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        }
    }

    private static void createInput() throws Exception {
        execute("create table t (i int, k int)");
        execute("insert into t values (1,0),(2,0),(3,0),(4,0)");
    }

    private static void withReplacement(String name, FunctionFactory factory, TestUtils.LeakProneCode code) throws Exception {
        final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList(name);
        for (int i = 0; i < overloads.size(); i++) {
            final FunctionFactoryDescriptor original = overloads.getQuick(i);
            if (factory.getSignature().equals(original.getFactory().getSignature())) {
                overloads.setQuick(i, new FunctionFactoryDescriptor(factory));
                try {
                    code.run();
                } finally {
                    overloads.setQuick(i, original);
                }
                return;
            }
        }
        Assert.fail(factory.getSignature());
    }

    private static class BiasedRowCount extends CountGroupByFunctionFactory {
        @Override
        public EmptyGroupValue getEmptyGroupValue() {
            return EmptyGroupValue.NULL;
        }

        @Override
        public PartialMerge getPartialMerge() {
            return PartialMerge.NONE;
        }

        @Override
        public boolean isNonNullRowCount() {
            return false;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new CountLongConstGroupByFunction() {
                @Override
                public long getLong(Record record) {
                    return 10 + super.getLong(record);
                }

                @Override
                public boolean hasNonNullEmptyValue() {
                    return false;
                }

                @Override
                public boolean isRowCount() {
                    return false;
                }
            };
        }
    }

    private static class CountInsteadOfSum extends SumIntGroupByFunctionFactory {
        @Override
        public EmptyGroupValue getEmptyGroupValue() {
            return EmptyGroupValue.ZERO;
        }

        @Override
        public PartialMerge getPartialMerge() {
            return PartialMerge.NONE;
        }

        @Override
        public boolean isArgumentSum() {
            return false;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new CountIntGroupByFunction(args.getQuick(0)) {
            };
        }
    }

    private static class CursorLocalSum extends SumIntGroupByFunctionFactory {
        @Override
        public boolean isArgumentReadForEveryRow() {
            return true;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final int columns = context.getBindVariableService().getFunction(0).getInt(null);
            return new SumIntGroupByFunction(args.getQuick(0)) {
                @Override
                public void initValueTypes(ArrayColumnTypes types) {
                    super.initValueTypes(types);
                    for (int i = 0; i < columns; i++) {
                        types.add(ColumnType.INT);
                    }
                }

                @Override
                public boolean isRestartable() {
                    return columns >= 0;
                }
            };
        }
    }

    private static class MinimumInsteadOfMaximum extends MinTimestampGroupByFunctionFactory {
        @Override
        public String getSignature() {
            return "max(N)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new MinTimestampGroupByFunction(args.getQuick(0), ColumnType.getTimestampType(args.getQuick(0).getType())) {
            };
        }
    }

    private static class NullableCount extends SumIntGroupByFunctionFactory {
        private int emptyCalls;
        private int emptyValue;

        @Override
        public PartialMerge getPartialMerge() {
            return PartialMerge.NONE;
        }

        @Override
        public boolean isArgumentSum() {
            return false;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new CountIntGroupByFunction(args.getQuick(0)) {
                private int empty;

                @Override
                public long getLong(Record record) {
                    final long value = super.getLong(record);
                    if (value == 0) {
                        return empty;
                    }
                    return value == 1 ? Numbers.LONG_NULL : value;
                }

                @Override
                public boolean hasNonNullEmptyValue() {
                    return false;
                }

                @Override
                public void init(SymbolTableSource source, SqlExecutionContext executionContext) throws SqlException {
                    super.init(source, executionContext);
                    empty = emptyValue;
                }

                @Override
                public void setEmpty(MapValue value) {
                    emptyCalls++;
                    super.setEmpty(value);
                }
            };
        }
    }

    private static class ObservedSum extends SumLongGroupByFunctionFactory {
        private int batches;
        private int rows;

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new SumLongGroupByFunction(args.getQuick(0)) {
                @Override
                public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                    rows += rowCount;
                    batches++;
                    super.computeBatch(value, address, rowCount, startRowId);
                }
            };
        }
    }

    private static class ObservedRows {
        private int batchRows;
        private int rows;
    }

    private static class ObservedTimestampExtreme extends MinTimestampGroupByFunctionFactory {
        private final boolean isMax;
        private int batchRows;
        private int rows;

        private ObservedTimestampExtreme(boolean isMax) {
            this.isMax = isMax;
        }

        @Override
        public EndpointRow getEndpointRow() {
            return isMax ? EndpointRow.LAST : EndpointRow.FIRST;
        }

        @Override
        public PartialMerge getPartialMerge() {
            return isMax ? PartialMerge.MAX : PartialMerge.MIN;
        }

        @Override
        public String getSignature() {
            return isMax ? "max(N)" : "min(N)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            if (isMax) {
                return new MaxTimestampGroupByFunction(arg, arg.getType()) {
                    @Override
                    public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                        batchRows += rowCount;
                        super.computeBatch(value, address, rowCount, startRowId);
                    }

                    @Override
                    public void computeNext(MapValue value, Record record, long rowId) {
                        rows++;
                        super.computeNext(value, record, rowId);
                    }
                };
            }
            return new MinTimestampGroupByFunction(arg, arg.getType()) {
                @Override
                public void computeBatch(MapValue value, long address, int rowCount, long startRowId) {
                    batchRows += rowCount;
                    super.computeBatch(value, address, rowCount, startRowId);
                }

                @Override
                public void computeNext(MapValue value, Record record, long rowId) {
                    rows++;
                    super.computeNext(value, record, rowId);
                }
            };
        }

        private void reset() {
            batchRows = 0;
            rows = 0;
        }
    }

    private static class UnusedCount extends CountIntGroupByFunctionFactory {
        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            throw new AssertionError("unexpected count");
        }
    }

    private static class UnusedProduct extends MulLongFunctionFactory {
        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            throw new AssertionError("unexpected multiplication");
        }
    }
}
