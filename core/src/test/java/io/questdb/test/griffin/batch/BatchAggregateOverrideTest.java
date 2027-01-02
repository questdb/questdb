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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.groupby.CountGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountIntGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountIntGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountLongConstGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.SumIntGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.math.MulLongFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class BatchAggregateOverrideTest extends AbstractCairoTest {
    private static final String GROUPED = "select sum(i+1) from t group by k";

    @Test
    public void testBatchRefusesAReplacedAggregate() throws Exception {
        // the kernels compute the built-in aggregates alone: the batch engine refuses a function that takes the place of one,
        // wherever a query calls it, rather than answer with the kernel or with a count of rows or the ends of a table that
        // the built-in function allows; legacy calls the replacement
        assertMemoryLeak(() -> {
            createInput();
            execute("CREATE TABLE ticks AS (SELECT x::INT i, x::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE a (i INT, k INT)");
            execute("INSERT INTO a VALUES (4, 1), (5, 1), (7, 2)");
            execute("CREATE TABLE all_keys (k INT)");
            execute("INSERT INTO all_keys VALUES (1), (2), (3), (3)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                final FunctionFactory sum = new CountInsteadOfSum();
                assertReplaced("sum", sum, "SELECT sum(i) s FROM t", "s\n10\n", "s\n4\n");
                assertReplaced("sum", sum, "SELECT sum(i + 1) s FROM t", "s\n14\n", "s\n4\n");
                assertReplaced("sum", sum, "SELECT max(k) m, sum(i) s FROM t", "m\ts\n0\t10\n", "m\ts\n0\t4\n");
                assertReplaced("sum", sum, "SELECT k, sum(i) s FROM t", "k\ts\n0\t10\n", "k\ts\n0\t4\n");
                assertReplaced("sum", sum, "SELECT k, sum(i + 1) s FROM t GROUP BY k", "k\ts\n0\t14\n", "k\ts\n0\t4\n");
                assertReplaced("sum", sum, "SELECT sum(i) FILTER (WHERE i > 1) s FROM t", "s\n9\n", "s\n3\n");
                final String sets = "SELECT grouping_id(k, i) a, grouping_id(i, k) b, sum(i) n FROM t %s "
                        + "GROUP BY GROUPING SETS ((k), (i), (), ()) ORDER BY a, b, n";
                assertReplaced("sum", sum, sets.formatted(""),
                        "a\tb\tn\n1\t2\t10\n2\t1\t1\n2\t1\t2\n2\t1\t3\n2\t1\t4\n3\t3\t10\n3\t3\t10\n",
                        "a\tb\tn\n1\t2\t4\n2\t1\t1\n2\t1\t1\n2\t1\t1\n2\t1\t1\n3\t3\t4\n3\t3\t4\n");
                assertReplaced("sum", sum, sets.formatted("WHERE i < 0"), "a\tb\tn\n3\t3\tnull\n3\t3\tnull\n", "a\tb\tn\n3\t3\t0\n3\t3\t0\n");
                assertReplaced("sum", sum, "SELECT ts, sum(i) s FROM ticks SAMPLE BY 2U ALIGN TO FIRST OBSERVATION",
                        "ts\ts\n1970-01-01T00:00:00.000001Z\t3\n1970-01-01T00:00:00.000003Z\t7\n",
                        "ts\ts\n1970-01-01T00:00:00.000001Z\t2\n1970-01-01T00:00:00.000003Z\t2\n");
                assertReplaced("sum", sum, "SELECT m.i, sum(s.i) s FROM ticks m WINDOW JOIN ticks s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                        "i\ts\n1\t1\n2\t3\n3\t5\n4\t7\n", "i\ts\n1\t1\n2\t2\n3\t2\n4\t2\n");
                assertReplaced("sum", sum, "SELECT m.k, l.v FROM all_keys m JOIN LATERAL (SELECT sum(i) v FROM a WHERE a.k = m.k) l ON TRUE ORDER BY m.k",
                        "k\tv\n1\t9\n2\t7\n3\tnull\n3\tnull\n", "k\tv\n1\t2\n2\t1\n3\t0\n3\t0\n");
                assertReplaced("count", new BiasedRowCount(), "SELECT count() c FROM ticks", "c\n4\n", "c\n14\n");
                assertReplaced("min", new MaximumInsteadOfMinimum(), "SELECT min(ts)::LONG m FROM ticks", "m\n1\n", "m\n4\n");
                assertReplaced("max", new MinimumInsteadOfMaximum(), "SELECT max(ts)::LONG m FROM ticks", "m\n4\n", "m\n1\n");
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
                    // legacy alone calls a replacement, see testBatchRefusesAReplacedAggregate()
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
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
                });
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testAggregatesOverDenseAndSparseBatches() throws Exception {
        // whole batches of a column, a slice that starts inside of one, and a sparse part between dense ones, with NULL
        // at both ends; NULL, NaN and the infinities are no extremes
        assertMemoryLeak(() -> {
            execute("CREATE TABLE longs AS (SELECT CASE WHEN x IN (1, 5_001) THEN NULL::LONG ELSE x END v FROM long_sequence(5_001))");
            execute("CREATE TABLE times AS (SELECT CASE WHEN x IN (1, 4_000, 5_001) THEN NULL ELSE (x * 1_000)::TIMESTAMP END ts FROM long_sequence(5_001))");
            execute("""
                    CREATE TABLE doubles AS (
                        SELECT d, d::REAL f FROM (
                            SELECT CASE WHEN x IN (1, 4_000) THEN NULL WHEN x = 2 THEN x * 1e308 * 10 WHEN x = 3 THEN -x * 1e308 * 10
                                ELSE x * 1.5 END d
                            FROM long_sequence(5_001)
                        )
                    )
                    """);
            for (String[] query : new String[][]{
                    {
                            "SELECT sum(v) a, count(v) b, min(v) c, max(v) d, first(v) e, last(v) f, first_not_null(v) g, last_not_null(v) h FROM longs",
                            "a\tb\tc\td\te\tf\tg\th\n12502499\t4999\t2\t5000\tnull\tnull\t2\t5000\n"
                    },
                    {"SELECT sum(v) a FROM (SELECT v FROM longs LIMIT 2, 100)", "a\n5047\n"},
                    {
                            "SELECT sum(v) a, first(v) b, last(v) c, last_not_null(v) d FROM ((SELECT v FROM longs LIMIT 2) "
                                    + "UNION ALL (SELECT v FROM longs WHERE v % 2 = 0) UNION ALL (SELECT v FROM longs LIMIT -1))",
                            "a\tb\tc\td\n6252502\tnull\tnull\t5000\n"
                    },
                    {"SELECT min(ts)::LONG a, max(ts)::LONG b FROM times", "a\tb\n2000\t5000000\n"},
                    {
                            "SELECT min(ts)::LONG a, max(ts)::LONG b FROM ((SELECT ts FROM times LIMIT 3) "
                                    + "UNION ALL (SELECT ts FROM times WHERE ts::LONG % 7_000 = 0) UNION ALL (SELECT ts FROM times LIMIT -2))",
                            "a\tb\n2000\t5000000\n"
                    },
                    {"SELECT min(ts) a, max(ts) b FROM times WHERE ts IS NULL", "a\tb\n\t\n"},
                    {"SELECT min(d) a, max(d) b, min(f) c, max(f) d FROM doubles", "a\tb\tc\td\n6.0\t7501.5\t6.0\t7501.5\n"}
            }) {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    assertRows(mode, query[0], query[1]);
                }
            }
        });
    }

    @Test
    public void testCallsWithSeveralConditions() throws Exception {
        // calls that read the same rows take them together, whatever stands between them; the conditions keep many
        // rows, few, all and none, and the keys come in a random order, in runs, and nearly each once
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_int(0, 4, 0) few, x / 300 runs, x % 3_000 many, x % 11 = 0 rare, x % 3 > 0 often,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE x * 104_729 % 100_003 END v
                        FROM long_sequence(10_000)
                    )
                    """);
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(engine);
                    for (String key : new String[]{"few", "runs", "many"}) {
                        assertSqlCursors("SELECT " + key + """
                                , sum(CASE WHEN rare THEN v END) a, sum(CASE WHEN often THEN v END) b, sum(v) c,
                                    max(CASE WHEN rare THEN v END) d, sum(v) e, NULL::LONG f, min(CASE WHEN often THEN v END) g,
                                    sum(CASE WHEN rare THEN 1 ELSE 0 END) h
                                FROM t ORDER BY 1
                                """, "SELECT " + key + """
                                , sum(v) FILTER (WHERE rare) a, sum(v) FILTER (WHERE often) b, sum(v) c,
                                    max(v) FILTER (WHERE rare) d, sum(v) FILTER (WHERE few < 5) e, min(v) FILTER (WHERE few > 5) f,
                                    min(v) FILTER (WHERE often) g, count(*) FILTER (WHERE rare) h
                                FROM t ORDER BY 1
                                """);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testCompensatedScalarKeepsInnerRowOrder() throws Exception {
        // the groups of a decorrelated aggregate read their rows in table order: b holds v = x and k = x % 3 for x from 1
        // to 5_000, so the first rows of keys 1, 2 and 0 hold 1, 2 and 3, their last rows 4_999, 5_000 and 4_998, and key
        // 3 has no row. The replaced first() declares no value over no rows, so decorrelation gives the outer keys without
        // inner rows an empty group, which it joins to the inner rows; only legacy calls such a function
        assertMemoryLeak(() -> {
            execute("create table a as (select (x - 1)::int k from long_sequence(4))");
            execute("create table b as (select (x % 3)::int k, x::double v, x::timestamp ts from long_sequence(5_000)) timestamp(ts)");
            final String sql = "SELECT a.k, l.f, l.g FROM a CROSS JOIN LATERAL (SELECT first(v) f, last(v) g FROM b WHERE b.k = a.k) l ORDER BY a.k";
            final String rows = "k\tf\tg\n0\t3.0\t4998.0\n1\t1.0\t4999.0\n2\t2.0\t5000.0\n3\tnull\tnull\n";
            assertReplaced("first", new FirstDoubleGroupByFunctionFactory() {
                @Override
                public EmptyInputResult getEmptyInputResult() {
                    return EmptyInputResult.UNKNOWN;
                }
            }, sql, rows, rows);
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

    /**
     * Asserts that both engines return {@code builtin} for {@code sql}, and with {@code factory} in place of its aggregate
     * {@code name} legacy returns {@code replaced} and the batch engine refuses the call.
     */
    private static void assertReplaced(String name, FunctionFactory factory, String sql, String builtin, String replaced) throws Exception {
        assertRows(QueryEngine.LEGACY, sql, builtin);
        assertRows(QueryEngine.BATCH, sql, builtin);
        withReplacement(name, factory, () -> {
            assertRows(QueryEngine.LEGACY, sql, replaced);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final SqlException refusal = Assert.assertThrows(sql, SqlException.class, () -> select(sql).close());
            Assert.assertEquals(sql, sql.indexOf(name + '('), refusal.getPosition());
            TestUtils.assertEquals(sql, "the batch engine has no kernel for the aggregate function " + factory.getSignature(), refusal.getFlyweightMessage());
        });
    }

    private static void assertRows(QueryEngine mode, String sql, String expected) throws Exception {
        final QueryEngine saved = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(mode);
        try {
            final StringSink rows = new StringSink();
            printSql(sql, rows);
            TestUtils.assertEquals(sql, expected, rows);
        } finally {
            sqlExecutionContext.setQueryEngine(saved);
        }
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

    private static class MaximumInsteadOfMinimum extends MaxTimestampGroupByFunctionFactory {
        @Override
        public String getSignature() {
            return "min(N)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                    CairoConfiguration configuration, SqlExecutionContext context) {
            return new MaxTimestampGroupByFunction(args.getQuick(0), ColumnType.getTimestampType(args.getQuick(0).getType())) {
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
