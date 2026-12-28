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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactory.EmptyGroupValue;
import io.questdb.griffin.FunctionFactory.EndpointRow;
import io.questdb.griffin.FunctionFactory.OrderDependence;
import io.questdb.griffin.FunctionFactory.PartialMerge;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

/**
 * Checks what group by factories declare an aggregate reports over a group of no rows, see
 * {@link FunctionFactory#getEmptyGroupValue()}, against what the functions they build report.
 */
public class EmptyGroupValueTest extends AbstractCairoTest {

    @Test
    public void testEveryGroupByFunctionReportsTheDeclaredValueOverNoRows() throws Exception {
        Assert.assertTrue("the check that a built function agrees with its factory needs -ea", FunctionParser.class.desiredAssertionStatus());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            final FunctionFactoryCache cache = engine.getFunctionFactoryCache();
            final HashMap<String, EmptyGroupValue> declared = declaredValues(cache);
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(cache, "", FunctionFactory::isGroupBy, calls, functionNames);
            final TreeSet<String> builtFunctionNames = new TreeSet<>();
            int nonNullCount = 0;
            for (String call : calls) {
                final String name = call.substring(0, call.indexOf('('));
                final EmptyGroupValue value = declared.get(name);
                try (
                        RecordCursorFactory factory = select("SELECT " + call + " v FROM czw_prices WHERE sym = 'z'");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    builtFunctionNames.add(name);
                    if (value == EmptyGroupValue.NULL) {
                        continue;
                    }
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(call, cursor.hasNext());
                    final int type = factory.getMetadata().getColumnType(0);
                    switch (value) {
                        case ZERO -> {
                            if (ColumnType.tagOf(type) == ColumnType.DOUBLE) {
                                Assert.assertEquals(call, 0.0, record.getDouble(0), 0.0);
                            } else {
                                Assert.assertEquals(call, ColumnType.LONG, ColumnType.tagOf(type));
                                Assert.assertEquals(call, 0, record.getLong(0));
                            }
                        }
                        case TRUE -> {
                            Assert.assertEquals(call, ColumnType.BOOLEAN, ColumnType.tagOf(type));
                            Assert.assertTrue(call, record.getBool(0));
                        }
                    }
                    Assert.assertFalse(call, cursor.hasNext());
                    nonNullCount++;
                } catch (SqlException e) {
                    // the aggregate rejects these arguments, or needs a context this query does not give it
                }
            }
            // grouping() and grouping_id() need GROUPING SETS, ROLLUP or CUBE.
            functionNames.removeAll(builtFunctionNames);
            Assert.assertEquals("[grouping, grouping_id]", functionNames.toString());
            Assert.assertTrue("too few calls of aggregates with a value other than NULL over no rows: " + nonNullCount, nonNullCount >= 40);
        });
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresOneEndpointRow() {
        Assert.assertEquals(
                "{first=FIRST, first_not_null=FIRST, last=LAST, last_not_null=LAST, max=LAST, min=FIRST}",
                declared(engine.getFunctionFactoryCache(), FunctionFactory::getEndpointRow, EndpointRow.NONE).toString()
        );
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresWhetherItReadsTableOrder() {
        Assert.assertEquals(
                "{array_agg=true, first=true, first_not_null=true, last=true, last_not_null=true, sparkline=true, twap=true}",
                declared(engine.getFunctionFactoryCache(), factory -> factory.getOrderDependence() == OrderDependence.TABLE_ORDER, false).toString()
        );
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresOnePartialMerge() {
        Assert.assertEquals(
                "{avg=AVERAGE, count=SUM, first=FIRST, last=LAST, max=MAX, min=MIN, sum=SUM}",
                declared(engine.getFunctionFactoryCache(), FunctionFactory::getPartialMerge, PartialMerge.NONE).toString()
        );
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresOneValue() {
        final TreeMap<String, EmptyGroupValue> nonNull = new TreeMap<>();
        declaredValues(engine.getFunctionFactoryCache()).forEach((name, value) -> {
            if (value != EmptyGroupValue.NULL) {
                nonNull.put(name, value);
            }
        });
        Assert.assertEquals(
                "{approx_count_distinct=ZERO, count=ZERO, count_distinct=ZERO, haversine_dist_deg=ZERO, isOrdered=TRUE}",
                nonNull.toString()
        );
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresWhetherItCountsNonNullRows() {
        final FunctionFactoryCache cache = engine.getFunctionFactoryCache();
        Assert.assertEquals("{count=true}", declared(cache, FunctionFactory::isNonNullRowCount, false, FunctionFactory::isGroupBy, FunctionFactory::isWindow).toString());
        // the binder classifies a window count by the window overload it binds to
        Assert.assertEquals("{count=true}", declared(cache, FunctionFactory::isNonNullRowCount, false, FunctionFactory::isWindow, FunctionFactory::isGroupBy).toString());
    }

    @Test
    public void testEveryGroupByOverloadOfANameDeclaresWhetherItSumsItsArgument() {
        Assert.assertEquals(
                "{sum=true}",
                declared(engine.getFunctionFactoryCache(), FunctionFactory::isArgumentSum, false).toString()
        );
    }

    @Test
    public void testEveryEndpointRowAggregateReportsThatRowOfAscendingRows() throws Exception {
        // a parallel GROUP BY over the page frames of a table that ascends by the argument and holds no NULL in it
        // reports the argument at the first or the last row, which a serial scan reads
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4), (engine, compiler, context) -> {
            createTraitRows(compiler, context);
            final TreeMap<String, EndpointRow> endpointRows = declared(engine.getFunctionFactoryCache(), FunctionFactory::getEndpointRow, EndpointRow.NONE);
            final TreeSet<String> calls = new TreeSet<>();
            GroupByCallSweep.collectCalls(engine.getFunctionFactoryCache(), "", f -> f.isGroupBy() && f.getEndpointRow() != EndpointRow.NONE, calls, new TreeSet<>());
            final HashMap<String, Boolean> isAscendingTable = new HashMap<>();
            final TreeSet<String> checkedNames = new TreeSet<>();
            int checked = 0;
            for (String call : calls) {
                final String argument = firstArgument(call);
                final String table = "czw_asc_" + argument;
                if (!isAscendingTable.containsKey(argument)) {
                    try {
                        execute(compiler, "CREATE TABLE " + table + " AS (SELECT * FROM czw_traits WHERE " + argument + " IS NOT NULL ORDER BY " + argument + ')', context);
                        isAscendingTable.put(argument, true);
                    } catch (SqlException e) {
                        // ORDER BY sorts no BINARY or array, so no rows ascend by one
                        isAscendingTable.put(argument, false);
                    }
                }
                if (!isAscendingTable.get(argument)) {
                    continue;
                }
                final String name = call.substring(0, call.indexOf('('));
                final String aggregate = "SELECT " + call + " v FROM " + table;
                final int type = assertParallel(compiler, context, aggregate);
                final String row = "SELECT " + castTo(argument, type) + " v FROM " + table
                        + (endpointRows.get(name) == EndpointRow.FIRST ? " LIMIT 1" : " LIMIT -1");
                assertSameRows(compiler, context, call, row, aggregate);
                checkedNames.add(name);
                checked++;
            }
            Assert.assertEquals("[first, first_not_null, last, last_not_null, max, min]", checkedNames.toString());
            Assert.assertTrue("too few endpoint row calls: " + checked, checked >= 80);
        }, configuration, LOG));
    }

    @Test
    public void testEveryPartialMergeMergesTheValuesOverThePartsOfAGroup() throws Exception {
        // a parallel GROUP BY over several page frames merges what its workers computed over parts of the rows; its
        // value must be what the declared merge of the values over consecutive parts gives, computed by a serial merge
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4), (engine, compiler, context) -> {
            createTraitRows(compiler, context);
            final TreeMap<String, PartialMerge> merges = declared(engine.getFunctionFactoryCache(), FunctionFactory::getPartialMerge, PartialMerge.NONE);
            final TreeSet<String> calls = new TreeSet<>();
            GroupByCallSweep.collectCalls(engine.getFunctionFactoryCache(), "", f -> f.isGroupBy() && f.getPartialMerge() != PartialMerge.NONE, calls, new TreeSet<>());
            final TreeSet<String> checkedNames = new TreeSet<>();
            int checked = 0;
            for (String call : calls) {
                final String name = call.substring(0, call.indexOf('('));
                final PartialMerge merge = merges.get(name);
                final String argument = firstArgument(call);
                final String aggregate = "SELECT " + call + " v FROM czw_traits";
                final String parts = "SELECT p, " + call + " v FROM czw_traits";
                final int type;
                try {
                    type = assertParallel(compiler, context, aggregate);
                } catch (SqlException e) {
                    // the aggregate rejects these arguments
                    continue;
                }
                final String mergeName = switch (merge) {
                    case MIN -> "min";
                    case MAX -> "max";
                    default -> "sum";
                };
                switch (merge) {
                    case SUM, MIN, MAX -> assertSameRows(compiler, context, call,
                            "SELECT " + castTo(mergeName + "(v)", type) + " v FROM (" + parts + ')', aggregate);
                    case AVERAGE -> {
                        final String value = argument.equals("b") ? "CASE WHEN b THEN 1.0 ELSE 0.0 END" : argument + "::DOUBLE";
                        assertSameRows(compiler, context, call,
                                "SELECT " + mergeName + "(s) / " + mergeName + "(c) v FROM (SELECT p, sum(" + value + ") s,"
                                        + " sum(CASE WHEN " + argument + " IS NULL THEN 0.0 ELSE 1.0 END) c FROM czw_traits)",
                                "SELECT v::DOUBLE v FROM (" + aggregate + ')');
                    }
                    case FIRST, LAST -> {
                        final String direction = merge == PartialMerge.FIRST ? "" : " DESC";
                        assertSameRows(compiler, context, call, "SELECT v FROM (" + parts + ") ORDER BY p" + direction + " LIMIT 1", aggregate);
                        // the value is the argument at the first or the last row alone
                        assertSameRows(compiler, context, call,
                                "SELECT " + castTo(argument, type) + " v FROM czw_traits LIMIT " + (merge == PartialMerge.FIRST ? "1" : "-1"),
                                aggregate);
                    }
                    default -> throw new AssertionError(merge);
                }
                checkedNames.add(name);
                checked++;
            }
            Assert.assertEquals("[avg, count, first, last, max, min, sum]", checkedNames.toString());
            Assert.assertTrue("too few partial merge calls: " + checked, checked >= 100);
        }, configuration, LOG));
    }

    @Test
    public void testEveryNonNullRowCountCountsTheRowsWhoseArgumentIsNotNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            execute("INSERT INTO czw_prices (ts) VALUES ('2024-01-02')");
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(engine.getFunctionFactoryCache(), "", FunctionFactory::isNonNullRowCount, calls, functionNames);
            Assert.assertEquals("[count]", functionNames.toString());
            Assert.assertTrue("too few calls of non-null row counts: " + calls.size(), calls.size() >= 20);
            for (String call : calls) {
                final String argument = call.substring(call.indexOf('(') + 1, call.length() - 1);
                if (argument.isEmpty()) {
                    assertQuery("SELECT " + call + " v FROM czw_prices").noRandomAccess().expectSize().returns("v\n4\n");
                } else {
                    assertSqlCursors("SELECT count() v FROM czw_prices WHERE " + argument + " IS NOT NULL", "SELECT " + call + " v FROM czw_prices");
                    assertQuery("SELECT " + call + " v FROM czw_prices WHERE ts = '2024-01-02'").noRandomAccess().expectSize().returns("v\n0\n");
                }
            }
        });
    }

    @Test
    public void testOnlyANonNullRowCountWithoutArgumentsCountsEveryRow() {
        final TreeSet<String> rowCounts = new TreeSet<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, descriptors) -> {
            for (int i = 0, n = descriptors.size(); i < n; i++) {
                final FunctionFactoryDescriptor descriptor = descriptors.getQuick(i);
                if (descriptor.isRowCount()) {
                    rowCounts.add(descriptor.getFactory().getSignature());
                }
            }
        });
        Assert.assertEquals("[count()]", rowCounts.toString());
    }

    @Test
    public void testZeroArgumentAggregateCountsEveryRowOnlyWhenItCountsNonNullRows() throws SqlException {
        Assert.assertFalse(new FunctionFactoryDescriptor(zeroArgumentAggregate(false)).isRowCount());
        Assert.assertTrue(new FunctionFactoryDescriptor(zeroArgumentAggregate(true)).isRowCount());
    }

    // Asserts that the aggregate runs as a parallel GROUP BY, or reads one row as a timestamp endpoint, and returns the
    // type of its value.
    private static int assertParallel(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        if (context.getQueryEngine() == QueryEngine.BATCH) {
            // BATCH EXPLAIN reports worker count in the tabular Workers column and executes count()/timestamp endpoints via Group By.
            Assert.assertTrue(sql + '\n' + plan, Chars.contains(plan, "|       4 |") || Chars.contains(plan, "Group By"));
        } else {
            Assert.assertTrue(sql + '\n' + plan, Chars.contains(plan, "workers: 4") || Chars.contains(plan, "Timestamp Endpoint")
                    || Chars.equals(plan, "QUERY PLAN\nCount\n    PageFrame\n        Row forward scan\n        Frame forward scan on: czw_traits\n"));
        }
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return factory.getMetadata().getColumnType(0);
        }
    }

    private static void assertSameRows(SqlCompiler compiler, SqlExecutionContext context, String call, String expected, String actual) throws SqlException {
        try {
            TestUtils.assertSqlCursors(compiler, context, expected, actual, LOG);
        } catch (AssertionError e) {
            throw new AssertionError(call + ": " + expected + " vs " + actual + ": " + e.getMessage(), e);
        }
    }

    // CAST rather than ::, which reads FLOAT as DOUBLE
    private static String castTo(String expression, int type) {
        return "CAST(" + expression + " AS " + ColumnType.nameOf(type) + ')';
    }

    // 2_700 rows in two partitions of many page frames, a seventh of their nullable values NULL, with a part p of
    // 900 consecutive rows; every key of the decimal columns occurs as often, so their average is exact.

    /**
     * Creates czw_traits of 2_700 rows over three parts, by p, whose nullable columns hold NULL in every seventh row and
     * in the first and the last row of each part, so that a first or last row tells first() from first_not_null(). The
     * rnd_* columns read a seeded, printed random.
     */
    private static void createTraitRows(SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        context.setRandom(TestUtils.generateRandom(LOG));
        execute(compiler, "CREATE TABLE czw_traits (" + GroupByCallSweep.PRICES_COLUMNS + ", p INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
        execute(compiler, """
                INSERT INTO czw_traits SELECT
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE 'k' || (x % 5) END, x % 2 = 0, (x % 100)::BYTE, (x % 1000)::SHORT, rnd_char(),
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (x % 1000)::INT END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE x * 3 END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (x % 1000)::FLOAT END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (x % 1000)::DOUBLE END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (1_704_067_200_000 + (x % 100) * 86_400_000)::DATE END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (1_704_067_200_000_000 + x * 1_000_000)::TIMESTAMP END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (1_704_067_200_000_000_000 + x * 1_000)::TIMESTAMP_NS END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE 's' || (x % 100) END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE ('v' || (x % 100))::VARCHAR END,
                    CASE WHEN x % 7 = 0 OR x % 900 IN (0, 1) THEN NULL ELSE (x % 1000)::LONG256 END,
                    rnd_uuid4(), rnd_ipv4(), rnd_geohash(5), rnd_geohash(10), rnd_geohash(20), rnd_geohash(40), rnd_bin(4, 4, 0),
                    ARRAY[x::DOUBLE, 2.0],
                    (x % 9)::DECIMAL(2,1), (x % 9)::DECIMAL(4,1), (x % 9)::DECIMAL(9,2), (x % 9)::DECIMAL(18,2),
                    (x % 9)::DECIMAL(38,2), (x % 9)::DECIMAL(76,2),
                    ((x - 1) / 900)::INT, (1_704_067_200_000_000 + x * 2_000_000)::TIMESTAMP
                FROM long_sequence(2_700)
                """, context);
    }

    /**
     * Reads the property each aggregate name declares, other than {@code none}, checking that every group by overload
     * of the name declares the same one and that no other factory declares any value but {@code none}.
     */
    private static <T> TreeMap<String, T> declared(FunctionFactoryCache cache, java.util.function.Function<FunctionFactory, T> property, T none) {
        return declared(cache, property, none, FunctionFactory::isGroupBy, factory -> false);
    }

    /**
     * Reads the property each name of the factories of {@code family} declares, other than {@code none}, checking that
     * every overload of the name in the family declares the same one and that no factory but those of the family and
     * of {@code checkedElsewhere} declares any value but {@code none}.
     */
    private static <T> TreeMap<String, T> declared(
            FunctionFactoryCache cache,
            java.util.function.Function<FunctionFactory, T> property,
            T none,
            Predicate<FunctionFactory> family,
            Predicate<FunctionFactory> checkedElsewhere
    ) {
        final TreeMap<String, T> declared = new TreeMap<>();
        final TreeMap<String, T> groupBy = new TreeMap<>();
        cache.getFactories().forEach((name, descriptors) -> {
            for (int i = 0, n = descriptors.size(); i < n; i++) {
                final FunctionFactoryDescriptor descriptor = descriptors.getQuick(i);
                final FunctionFactory factory = descriptor.getFactory();
                final T value = property.apply(factory);
                if (!family.test(factory)) {
                    if (!checkedElsewhere.test(factory)) {
                        Assert.assertEquals(factory.getSignature(), none, value);
                    }
                    continue;
                }
                final T previous = groupBy.put(descriptor.getName(), value);
                Assert.assertTrue(factory.getSignature(), previous == null || previous.equals(value));
                if (!none.equals(value)) {
                    declared.put(descriptor.getName(), value);
                }
            }
        });
        return declared;
    }

    /**
     * Reads the value each aggregate name declares over no rows, checking that every group by overload of the name
     * declares the same one and that no other factory declares any value but NULL.
     */
    private static HashMap<String, EmptyGroupValue> declaredValues(FunctionFactoryCache cache) {
        final HashMap<String, EmptyGroupValue> declared = new HashMap<>();
        cache.getFactories().forEach((name, descriptors) -> {
            for (int i = 0, n = descriptors.size(); i < n; i++) {
                final FunctionFactoryDescriptor descriptor = descriptors.getQuick(i);
                final FunctionFactory factory = descriptor.getFactory();
                if (!factory.isGroupBy()) {
                    Assert.assertEquals(descriptor.getName(), EmptyGroupValue.NULL, factory.getEmptyGroupValue());
                    continue;
                }
                final EmptyGroupValue previous = declared.put(descriptor.getName(), factory.getEmptyGroupValue());
                Assert.assertTrue(factory.getSignature(), previous == null || previous == factory.getEmptyGroupValue());
            }
        });
        return declared;
    }

    private static String firstArgument(String call) {
        final int open = call.indexOf('(') + 1;
        final int comma = call.indexOf(',', open);
        return call.substring(open, comma < 0 ? call.length() - 1 : comma).trim();
    }

    private static FunctionFactory zeroArgumentAggregate(boolean isNonNullRowCount) {
        return new FunctionFactory() {
            @Override
            public String getSignature() {
                return "czw_rows()";
            }

            @Override
            public boolean isGroupBy() {
                return true;
            }

            @Override
            public boolean isNonNullRowCount() {
                return isNonNullRowCount;
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
