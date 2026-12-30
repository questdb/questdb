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
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.BuiltinFunctionLowerings;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.test.TestSumStringGroupByFunctionFactory;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.constantpool.PoolEntry;
import java.lang.classfile.constantpool.Utf8Entry;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Checks the aggregate declarations of the registered factories and their SQL results.
 */
public class AggregateLoweringTest extends AbstractCairoTest {
    // the tests that share the calls of the routed signatures, which run for minutes
    private static final int ROUTED_PARTS = 4;
    // a column of each physical type the routed signatures read, with NULL, zero, both signs, the extremes, one step
    // inside them, and the special values of the floating types, DECIMALs of each width at their extremes, SYMBOL and
    // text values with empty, non-ASCII and long values, a UUID and a LONG256 at their extremes and with few distinct
    // values, a DOUBLE array with NULL and empty values, and the designated timestamp, whose rows share timestamps; k
    // keys the rows into four groups. An infinite constant folds to NULL, so products that overflow at run time store
    // the infinities. The small value of l is 2, not 1: a partial sum of Long.MAX_VALUE + 1 is LONG_NULL, which legacy
    // takes for an empty group, see GroupByTest#testIntegerSumPassesThroughLongMin
    private static final String TYPES = """
            CREATE TABLE types AS (SELECT x id, (x % 4)::INT k,
            CASE x % 9 WHEN 0 THEN 0 WHEN 1 THEN 127 WHEN 2 THEN -128 WHEN 3 THEN 1 WHEN 4 THEN -1 ELSE rnd_byte() END b,
            CASE x % 8 WHEN 0 THEN 0 WHEN 1 THEN 32_767 WHEN 2 THEN -32_768 WHEN 3 THEN -32_767 ELSE rnd_short() END::SHORT e,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 'a' WHEN 2 THEN 'Z' ELSE rnd_char() END::CHAR a,
            CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN 2_147_483_647 WHEN 2 THEN -2_147_483_647 WHEN 3 THEN 0 WHEN 4 THEN -1 ELSE rnd_int() END i,
            CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN 9_223_372_036_854_775_807 WHEN 2 THEN -9_223_372_036_854_775_807 WHEN 3 THEN 2
              ELSE rnd_long() END l,
            CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN CAST(3.4028235e38 AS FLOAT) * CAST(x + 1 AS FLOAT) WHEN 2 THEN -CAST(3.4028235e38 AS FLOAT) * CAST(x + 1 AS FLOAT) WHEN 3 THEN -CAST(0.0 AS FLOAT) WHEN 4 THEN CAST(1.4e-45 AS FLOAT)
              ELSE rnd_float() * CAST(1_000 AS FLOAT) - CAST(500 AS FLOAT) END f,
            CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN -0.0 WHEN 4 THEN 4.9e-324
              WHEN 5 THEN 1e17 WHEN 6 THEN 1.7976931348623157e308 ELSE rnd_double() * 1_000 - 500 END d,
            x % 3 = 0 t,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_date('1950-01-01', '2050-01-01', 0) END m,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END n,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END::TIMESTAMP_NS nn,
            CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '255.255.255.255' WHEN 2 THEN '0.0.0.1' WHEN 3 THEN '128.0.0.0' ELSE rnd_ipv4() END::IPv4 x,
            CASE x % 5 WHEN 0 THEN NULL ELSE rnd_geohash(5) END g1,
            CASE x % 5 WHEN 0 THEN NULL ELSE rnd_geohash(15) END g2,
            CASE x % 5 WHEN 0 THEN NULL ELSE rnd_geohash(30) END g4,
            CASE x % 5 WHEN 0 THEN NULL ELSE rnd_geohash(60) END g8,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 9.9m WHEN 2 THEN -9.9m WHEN 3 THEN 0m ELSE rnd_decimal(2, 1, 0) END::DECIMAL(2, 1) d8,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 99.99m WHEN 2 THEN -99.99m WHEN 3 THEN 0m ELSE rnd_decimal(4, 2, 0) END::DECIMAL(4, 2) d16,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 999999.999m WHEN 2 THEN -999999.999m ELSE rnd_decimal(9, 3, 0) END::DECIMAL(9, 3) d32,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 99999999999999.9999m WHEN 2 THEN -99999999999999.9999m
              ELSE rnd_decimal(18, 4, 0) END::DECIMAL(18, 4) d64,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 999999999999999999999999999999999.99999m
              WHEN 2 THEN -999999999999999999999999999999999.99999m ELSE rnd_decimal(38, 5, 0) END::DECIMAL(38, 5) d128,
            CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN 0m WHEN 2 THEN -1m ELSE rnd_decimal(60, 6, 0) END::DECIMAL(76, 6) d256,
            rnd_symbol('a', 'b', 'ünï', 'dd', NULL) sy,
            CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞' WHEN 4 THEN 'a value past the inline part ' || (x % 40)
              ELSE rnd_str('a', 'b', 'B', 'ab') END st,
            CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞' WHEN 4 THEN 'a value past the inline part ' || (x % 40)
              ELSE rnd_str('a', 'b', 'B', 'ab') END::VARCHAR vc,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID WHEN 2 THEN '00000000-0000-0001-8000-000000000000'::UUID
              WHEN 3 THEN '00000000-0000-0001-7fff-ffffffffffff'::UUID ELSE rnd_uuid4() END u,
            CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN to_uuid(-9_223_372_036_854_775_807, -1) ELSE to_uuid(x % 13, x % 3 - 1) END uq,
            CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::LONG256
              ELSE rnd_long256() END h,
            CASE x % 8 WHEN 0 THEN NULL ELSE to_long256(x % 11, 0, x % 2, -1) END w,
            CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN ARRAY[1.5, NULL, 1.7976931348623157e308 * (x + 1)] WHEN 2 THEN '{}'::DOUBLE[] ELSE ARRAY[x * 1.0, -0.0] END ar,
            timestamp_sequence(0, (x % 3) * 1_000_000) ts
            FROM long_sequence(5_000)) TIMESTAMP(ts)""";

    @Test
    public void testGroupByDoesNotBindLegacyAggregateCallbacks() throws Exception {
        final String function = "io/questdb/griffin/engine/functions/GroupByFunction";
        final String updater = "io/questdb/griffin/engine/groupby/GroupByFunctionsUpdater";
        final String generator = updater + "Factory";
        for (String name : new String[]{
                "io.questdb.griffin.batch.agg.BatchDistinct",
                "io.questdb.griffin.batch.agg.GroupSpec",
                "io.questdb.griffin.batch.agg.HashGroupBy",
                "io.questdb.griffin.batch.agg.HashGroups",
                "io.questdb.griffin.batch.agg.StreamGroupBy",
                "io.questdb.griffin.batch.agg.StreamGroups"
        }) {
            assertNoAggregateDependency(Class.forName(name), function, updater, generator);
        }
    }

    @Test
    public void testWindowJoinDoesNotBindLegacyAggregateCallbacks() throws Exception {
        final String updater = "io/questdb/griffin/engine/groupby/GroupByFunctionsUpdater";
        assertNoAggregateDependency(Class.forName("io.questdb.griffin.batch.join.BatchWindowJoin"),
                "io/questdb/griffin/engine/functions/GroupByFunction", updater, updater + "Factory");
    }

    private static void assertNoAggregateDependency(Class<?> owner, String... forbidden) throws IOException {
        final String path = "/" + owner.getName().replace('.', '/') + ".class";
        try (InputStream input = owner.getResourceAsStream(path)) {
            Assert.assertNotNull(path, input);
            for (PoolEntry entry : ClassFile.of().parse(input.readAllBytes()).constantPool()) {
                if (entry instanceof Utf8Entry text) {
                    final String value = text.stringValue();
                    for (String name : forbidden) {
                        if (value.equals(name) || value.contains("L" + name + ";") || value.contains(name + "$")) {
                            Assert.fail(owner.getName() + " references " + name);
                        }
                    }
                }
            }
        }
        for (Class<?> member : owner.getDeclaredClasses()) {
            assertNoAggregateDependency(member, forbidden);
        }
    }

    @Test
    public void testRegisteredAggregatesHaveKernelsForTheirArgumentDemand() {
        final TreeSet<String> unrouted = new TreeSet<>();
        final TreeSet<String> unsupportedDemand = new TreeSet<>();
        // These kernels select an argument's rows themselves. GROUPING reads the grouping mask. All other production
        // signatures with arguments must allow their arguments to be read for every row of a group or join window.
        final EnumSet<AggregateLowering.Family> conditional = EnumSet.of(
                AggregateLowering.Family.ARG_MAX, AggregateLowering.Family.ARG_MIN, AggregateLowering.Family.BOOL_AND,
                AggregateLowering.Family.BOOL_OR, AggregateLowering.Family.FIRST, AggregateLowering.Family.GROUPING,
                AggregateLowering.Family.IS_ORDERED, AggregateLowering.Family.LAST
        );
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final String className = overload.getImplementation().getClass().getName();
                if (!overload.getFactory().isGroupBy()) {
                    continue;
                }
                final AggregateLowering.Family family = overload.getAggregateLowering();
                if (family == null) {
                    unrouted.add(overload.getFactory().getSignature() + " (" + className + ")");
                } else if (overload.getSigArgCount() > 0 && !overload.isArgumentReadForEveryRow() && !conditional.contains(family)) {
                    unsupportedDemand.add(overload.getFactory().getSignature() + " (" + className + ")");
                }
            }
        });
        // it reads its texts as numbers, adds these up and returns NULL, for the tests of LEGACY's row callbacks alone
        Assert.assertEquals("sum_t(S) (" + TestSumStringGroupByFunctionFactory.class.getName() + ")", String.join("\n", unrouted));
        Assert.assertEquals("", String.join("\n", unsupportedDemand));
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsAndMatchLegacyPart0() throws Exception {
        assertRoutedAggregates(0);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsAndMatchLegacyPart1() throws Exception {
        assertRoutedAggregates(1);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsAndMatchLegacyPart2() throws Exception {
        assertRoutedAggregates(2);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsAndMatchLegacyPart3() throws Exception {
        assertRoutedAggregates(3);
    }

    @Test
    public void testStringDistinctAggOfComputedSymbolCopiesOnlyItsTexts() throws Exception {
        // the kernel copies the texts of a computed SYMBOL, which has no files: those of the keys its rows hold, whatever
        // the other inputs and the rows a FILTER leaves out hold, and those of the keys that later batches add; a copy of
        // more keys passes the memory limit
        assertMemoryLeak(() -> {
            execute("CREATE TABLE keys AS (SELECT x v, x % 3 k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(9_000)) TIMESTAMP(ts)");
            final String call = "string_distinct_agg(('s' || v % 7_000)::SYMBOL, ',')";
            final StringSink expected = new StringSink();
            expected.put("d\n");
            for (int v = 1; v <= 7_000; v++) {
                expected.put(v > 1 ? "," : "").put('s').put(v % 7_000);
            }
            expected.put('\n');
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                TestUtils.assertEquals(expected, print("SELECT " + call + " d FROM keys", QueryEngine.BATCH));
                for (String sql : new String[]{
                        "SELECT k, " + call + " FROM keys",
                        "SELECT " + call + " FILTER (WHERE v % 5 = 2) FROM keys",
                        "SELECT k, " + call + " FILTER (WHERE v > 6_000) FROM keys",
                        "SELECT ts, " + call + " FROM keys SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, " + call + " FROM keys SAMPLE BY 1h ALIGN TO FIRST OBSERVATION"
                }) {
                    assertBatchMatchesLegacy(sql, false);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Runs each declared signature over its physical input types, computed arguments and execution parameters: each
     * accepted ordinary aggregate, SAMPLE BY and WINDOW JOIN must use kernels and match legacy's rows. A test runs every
     * {@link #ROUTED_PARTS}th call from call {@code part} on, so that the tests of all parts run every call.
     */
    private void assertRoutedAggregates(int part) throws Exception {
        assertMemoryLeak(() -> {
            execute(TYPES);
            execute("CREATE TABLE probes (probe_time TIMESTAMP) TIMESTAMP(probe_time)");
            // The first and last windows are empty, and the middle windows contain rows with duplicate timestamps.
            execute("INSERT INTO probes VALUES (0), (2000000), (8000000), (17000000), (35000000), (6000000000)");
            final AtomicInteger legacyCalls = new AtomicInteger();
            final BatchTestHooks hooks = engine.getBatchTestHooks();
            hooks.setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                }

                @Override
                public void onLegacyAggregate() {
                    legacyCalls.incrementAndGet();
                }
            });
            try (DirectArray percentiles = new DirectArray()) {
                percentiles.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                percentiles.setDimLen(0, 2);
                percentiles.applyShape();
                percentiles.putDouble(0, 0.75);
                percentiles.putDouble(1, 0.25);
                bindVariableService.setDouble(0, 0.25);
                bindVariableService.setArray(1, percentiles);
                final TreeMap<String, AggregateLowering.Family> calls = new TreeMap<>();
                engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
                    for (int i = 0, n = overloads.size(); i < n; i++) {
                        final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                        // the factories of the tests have parameters of their own
                        if (overload.getAggregateLowering() == null || overload.getFactory().getClass().getName().contains(".functions.test.")) {
                            continue;
                        }
                        if (overload.getSigArgCount() == 0) {
                            calls.put(name + "()", overload.getAggregateLowering());
                            continue;
                        }
                        // GROUPING() reads the grouping set of a group, see the grouping sets below
                        if (overload.getAggregateLowering() == AggregateLowering.Family.GROUPING) {
                            continue;
                        }
                        // each argument over each spelling of its kind, and each argument a row reads in turn computed, NULL
                        // at other rows than the other arguments
                        final ObjList<String[]> argumentLists = argumentLists(overload);
                        for (int l = 0, m = argumentLists.size(); l < m; l++) {
                            final String[] arguments = argumentLists.getQuick(l);
                            calls.put(name + "(" + String.join(", ", arguments) + ")", overload.getAggregateLowering());
                            for (int a = 0; a < arguments.length; a++) {
                                if (isRowArgument(overload, a)) {
                                    final String[] computed = arguments.clone();
                                    computed[a] = a == 0 ? computed(FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0)), arguments[0])
                                            : "CASE WHEN id % 5 > 0 THEN " + arguments[a] + " END";
                                    calls.put(name + "(" + String.join(", ", computed) + ")", overload.getAggregateLowering());
                                }
                            }
                        }
                    }
                });
                int index = 0;
                for (Map.Entry<String, AggregateLowering.Family> entry : calls.entrySet()) {
                    if (index++ % ROUTED_PARTS != part) {
                        continue;
                    }
                    final String call = entry.getKey();
                    for (String sql : new String[]{
                            "SELECT " + call + " FROM types",
                            "SELECT k, " + call + " FROM types",
                            "SELECT " + call + " FROM types WHERE id % 3 <> 1",
                            "SELECT k, " + call + " FROM types WHERE id % 3 <> 1",
                            "SELECT " + call + " FROM types WHERE id < 0",
                            "SELECT k, " + call + ", count() FROM types WHERE id < 3",
                            "SELECT ts, " + call + " FROM types WHERE id % 3 <> 1 SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                            "SELECT ts, k, " + call + " FROM types SAMPLE BY 3s ALIGN TO FIRST OBSERVATION"
                    }) {
                        legacyCalls.set(0);
                        assertBatchMatchesLegacy(sql, isAdding(entry.getValue()));
                        Assert.assertEquals(sql, 0, legacyCalls.get());
                    }
                    final String window = "SELECT probe_time, " + call + " q FROM probes WINDOW JOIN types "
                            + "RANGE BETWEEN 3 seconds PRECEDING AND 1 second PRECEDING EXCLUDE PREVAILING";
                    legacyCalls.set(0);
                    switch (entry.getValue()) {
                        case SPARKLINE ->
                                assertRejected(window, call, "sparkline() requires the base query to provide ascending designated timestamp order");
                        // A WINDOW JOIN designates the master's time. The aggregate takes the slave's timestamp.
                        case TWAP ->
                                assertRejected(window, call, "twap() requires the table's designated timestamp as the second argument");
                        default -> assertBatchMatchesLegacy(window, isAdding(entry.getValue()));
                    }
                    Assert.assertEquals(window, 0, legacyCalls.get());
                }
                // GROUPING() and GROUPING_ID() under each kind of grouping sets, over all rows and over none
                for (String sql : part != 0 ? new String[0] : new String[]{
                        "SELECT k, b, grouping(k) gk, grouping(b) gb, grouping_id(k, b) gkb, grouping_id(b, k) gbk, count() FROM types GROUP BY ROLLUP(k, b)",
                        "SELECT k, b, grouping_id(k, b) gkb, grouping(k) gk, sum(i) FROM types GROUP BY CUBE(k, b)",
                        "SELECT k, b, e, grouping_id(e, k, b) g, count() FROM types GROUP BY GROUPING SETS ((k, b), (e), ())",
                        "SELECT k, b, grouping_id(k, b) g, count() FROM types WHERE id < 0 GROUP BY ROLLUP(k, b)"
                }) {
                    legacyCalls.set(0);
                    assertBatchMatchesLegacy(sql, false);
                    Assert.assertEquals(sql, 0, legacyCalls.get());
                }
            } finally {
                hooks.setCompileObserver(null);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testAggregateParametersThatRequireConstants() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (v LONG, d DOUBLE, amount DECIMAL(8,2), s STRING, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE probes (probe_time TIMESTAMP) TIMESTAMP(probe_time)");
            bindVariableService.setInt(0, 4);
            bindVariableService.setChar(1, ',');
            bindVariableService.setDouble(2, 0.25);
            try {
                final String[][] cases = {
                        {"approx_count_distinct(v, $1)", "LONG, INT"},
                        {"approx_median(v, $1)", "LONG, INT"},
                        {"approx_percentile(v, 0.5, $1)", "LONG, DOUBLE, INT"},
                        {"approx_percentile(v, ARRAY[0.5], $1)", "LONG, DOUBLE[], INT"},
                        {"avg(amount, $1)", "DECIMAL(8,2), INT"},
                        {"string_agg(s, $2)", "STRING, CHAR"},
                        {"string_distinct_agg(s, $2)", "STRING, CHAR"},
                        {"sparkline(d, $3, 12.0, 8)", "DOUBLE, DOUBLE, DOUBLE, INT"},
                        {"sparkline(d, 0.0, $3, 8)", "DOUBLE, DOUBLE, DOUBLE, INT"},
                        {"sparkline(d, 0.0, 12.0, $1)", "DOUBLE, DOUBLE, DOUBLE, INT"}
                };
                for (String[] parameter : cases) {
                    final String call = parameter[0];
                    final String name = call.substring(0, call.indexOf('('));
                    final String message = "there is no matching function `" + name + "` with the argument types: (" + parameter[1] + ")";
                    for (String sql : new String[]{
                            "SELECT " + call + " FROM data",
                            "SELECT ts, " + call + " FROM data SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                            "SELECT probe_time, " + call + " FROM probes WINDOW JOIN data RANGE BETWEEN 1 PRECEDING AND CURRENT ROW"
                    }) {
                        assertRejected(sql, call, message);
                    }
                }
            } finally {
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testRegisteredFactoriesDeclareTheirFamily() {
        final EnumSet<AggregateLowering.Family> declared = EnumSet.noneOf(AggregateLowering.Family.class);
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final Class<?> implementation = overload.getImplementation().getClass();
                if (implementation.getPackage() == TestSumStringGroupByFunctionFactory.class.getPackage()) {
                    // the functions of the tests declare their family themselves
                    continue;
                }
                final AggregateLowering.Family lowering = BuiltinFunctionLowerings.aggregateLowering(implementation);
                final String signature = overload.getFactory().getSignature();
                Assert.assertEquals(signature, lowering, overload.getAggregateLowering());
                if (lowering != null) {
                    Assert.assertTrue(signature, overload.getFactory().isGroupBy());
                    Assert.assertNull(signature, overload.getScalarLowering());
                    declared.add(lowering);
                }
            }
        });
        Assert.assertEquals(EnumSet.allOf(AggregateLowering.Family.class), declared);
    }

    /**
     * Compares the batch rows with legacy's serial plan, which updates its functions row by row: its vectorized functions
     * sum otherwise, so they are no reference for the bits of a result. The kernels add a long run of rows of one
     * group in lanes, so a result of a function that is {@code isAdding} DOUBLE or FLOAT values may differ in its last
     * digits.
     */
    private static void assertBatchMatchesLegacy(String sql, boolean isAdding) throws Exception {
        final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
        sqlExecutionContext.setParallelGroupByEnabled(false);
        final String legacy;
        try {
            legacy = inGroupOrder(sql, printOrFailure(sql, QueryEngine.LEGACY));
        } finally {
            sqlExecutionContext.setParallelGroupByEnabled(isParallel);
        }
        final String batch = inGroupOrder(sql, printOrFailure(sql, QueryEngine.BATCH));
        if (!isAdding || !isSumOfOtherOrder(sql, legacy, batch)) {
            TestUtils.assertEquals(sql, legacy, batch);
        }
    }

    /**
     * The groups that {@code sql} printed as {@code rows}: a SAMPLE BY and a WINDOW JOIN put theirs out in the order of time, and
     * a GROUP BY its groups in any order, of which this is that of their text.
     */
    private static String inGroupOrder(String sql, String rows) {
        if (sql.contains("SAMPLE BY") || sql.contains("WINDOW JOIN")) {
            return rows;
        }
        final String[] lines = rows.split("\n", -1);
        Arrays.sort(lines, 1, Math.max(1, lines.length - 1));
        return String.join("\n", lines);
    }

    /**
     * Whether {@code family} adds up floating-point numbers, whose sum depends on the order of the additions.
     */
    private static boolean isAdding(AggregateLowering.Family family) {
        return switch (family) {
            case AVG, CORR, COVAR_POP, COVAR_SAMP, GEOMEAN, KSUM, KURTOSIS_POP, KURTOSIS_SAMP, NSUM, REGR_INTERCEPT,
                 REGR_R2, REGR_SLOPE,
                 SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG ->
                    true;
            default -> false;
        };
    }

    /**
     * Whether the rows of {@code legacy} and {@code batch} differ in nothing but the last digits of DOUBLE and FLOAT
     * values.
     */
    private static boolean isSumOfOtherOrder(String sql, String legacy, String batch) throws Exception {
        final String[] legacyRows = legacy.split("\n", -1);
        final String[] batchRows = batch.split("\n", -1);
        if (legacyRows.length != batchRows.length || !legacyRows[0].equals(batchRows[0])) {
            return false;
        }
        try (RecordCursorFactory factory = select(sql)) {
            final RecordMetadata metadata = factory.getMetadata();
            for (int row = 1; row < legacyRows.length; row++) {
                final String[] legacyCells = legacyRows[row].split("\t", -1);
                final String[] batchCells = batchRows[row].split("\t", -1);
                if (legacyCells.length != batchCells.length) {
                    return false;
                }
                for (int i = 0; i < legacyCells.length; i++) {
                    if (legacyCells[i].equals(batchCells[i])) {
                        continue;
                    }
                    final int type = ColumnType.tagOf(metadata.getColumnType(i));
                    if (type != ColumnType.DOUBLE && type != ColumnType.FLOAT || legacyCells[i].equals("null") || batchCells[i].equals("null")) {
                        return false;
                    }
                    final double expected = Double.parseDouble(legacyCells[i]);
                    final double error = Math.abs(expected) * (type == ColumnType.DOUBLE ? 1e-13 : 1e-5);
                    if (Math.abs(expected - Double.parseDouble(batchCells[i])) > error) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private static void assertRejected(String sql, String call, String message) {
        for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            final SqlException failure = Assert.assertThrows(sql, SqlException.class, () -> print(sql, mode));
            Assert.assertEquals(sql, sql.indexOf(call), failure.getPosition());
            TestUtils.assertEquals(sql, message, failure.getFlyweightMessage());
        }
    }

    /**
     * Whether argument {@code index} of {@code overload} is a value of each row, which the calls also take computed: a
     * value the call does not take as a constant of the call or of the execution, see {@link #spellings}.
     */
    private static boolean isRowArgument(FunctionFactoryDescriptor overload, int index) {
        final int flags = overload.getArgTypeWithFlags(index);
        return index == 0 || !FunctionFactoryDescriptor.isConstant(flags) && !isExecutionValue(overload, index);
    }

    /**
     * Whether argument {@code index} of {@code overload} is a value of the execution: the percentile of a percentile
     * family, alone or as an array, and the designated timestamp of twap().
     */
    private static boolean isExecutionValue(FunctionFactoryDescriptor overload, int index) {
        return index > 0 && switch (overload.getAggregateLowering()) {
            case APPROX_PERCENTILE, PERCENTILE_CONT, PERCENTILE_DISC, TWAP -> true;
            default -> false;
        };
    }

    /**
     * The spellings of argument {@code index} of {@code overload}: the first over each column of {@link #TYPES} of its
     * type, the arrays over the array column; a constant at the bounds of a precision and an inner value, both sides of
     * a histogram's turn to sparse counts included, the scales of avg(value, scale), no decimal places and the six
     * every DECIMAL column takes, the bounds of a range, and an ASCII and a non-ASCII delimiter; a value of the
     * execution, the bounds of a percentile and an inner one, alone or as an array, their bind variables and the designated timestamp; any
     * other value over each column of its type.
     */
    private static String[] spellings(FunctionFactoryDescriptor overload, int index) {
        final int flags = overload.getArgTypeWithFlags(index);
        final int type = FunctionFactoryDescriptor.toTypeTag(flags);
        if (index == 0) {
            return FunctionFactoryDescriptor.isArray(flags) ? new String[]{"ar"} : columns(type);
        }
        if (FunctionFactoryDescriptor.isConstant(flags)) {
            return switch (type) {
                case ColumnType.INT -> switch (overload.getAggregateLowering()) {
                    case APPROX_COUNT_DISTINCT -> new String[]{"4", "14", "18"};
                    case AVG_RESCALE -> new String[]{"0", "6"};
                    default -> new String[]{"0", "2", "3", "5"};
                };
                case ColumnType.CHAR -> new String[]{"','", "'é'"};
                case ColumnType.DOUBLE -> new String[]{"NULL", "100.0"};
                default -> throw new AssertionError(ColumnType.nameOf(type));
            };
        }
        if (isExecutionValue(overload, index)) {
            if (FunctionFactoryDescriptor.isArray(flags)) {
                Assert.assertEquals(overload.getFactory().getSignature(), ColumnType.DOUBLE, type);
                return new String[]{"ARRAY[0.0, 0.5, 1.0]", "$2"};
            }
            return switch (type) {
                case ColumnType.DOUBLE -> new String[]{"0.0", "0.5", "1.0", "$1"};
                case ColumnType.TIMESTAMP -> new String[]{"ts"};
                default -> throw new AssertionError(ColumnType.nameOf(type));
            };
        }
        return columns(type);
    }

    /**
     * The columns of {@link #TYPES} of a declared argument type.
     */
    private static String[] columns(int type) {
        return switch (type) {
            case ColumnType.BYTE -> new String[]{"b"};
            case ColumnType.SHORT -> new String[]{"e"};
            case ColumnType.CHAR -> new String[]{"a"};
            case ColumnType.INT -> new String[]{"i"};
            case ColumnType.LONG -> new String[]{"l"};
            case ColumnType.FLOAT -> new String[]{"f"};
            case ColumnType.DOUBLE -> new String[]{"d"};
            case ColumnType.BOOLEAN -> new String[]{"t"};
            case ColumnType.DATE -> new String[]{"m"};
            case ColumnType.TIMESTAMP -> new String[]{"n", "nn"};
            case ColumnType.IPv4 -> new String[]{"x"};
            case ColumnType.GEOHASH -> new String[]{"g1", "g2", "g4", "g8"};
            case ColumnType.DECIMAL -> new String[]{"d8", "d16", "d32", "d64", "d128", "d256"};
            case ColumnType.SYMBOL -> new String[]{"sy"};
            case ColumnType.STRING -> new String[]{"st"};
            case ColumnType.VARCHAR -> new String[]{"vc"};
            case ColumnType.UUID -> new String[]{"u", "uq"};
            case ColumnType.LONG256 -> new String[]{"h", "w"};
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * A value computed from {@code column} in its own type: a CASE over a SYMBOL is a STRING, which a cast turns into a
     * computed symbol.
     */
    private static String computed(int type, String column) {
        final String value = "CASE WHEN k > 0 THEN " + column + " END";
        return type == ColumnType.SYMBOL ? "(" + value + ")::SYMBOL" : value;
    }

    /**
     * The argument lists of a call of {@code overload}: each argument over each of its spellings, see
     * {@link #spellings}.
     */
    private static ObjList<String[]> argumentLists(FunctionFactoryDescriptor overload) {
        ObjList<String[]> lists = new ObjList<>();
        lists.add(new String[0]);
        for (int a = 0, n = overload.getSigArgCount(); a < n; a++) {
            final ObjList<String[]> longer = new ObjList<>();
            for (String spelling : spellings(overload, a)) {
                for (int i = 0, m = lists.size(); i < m; i++) {
                    final String[] list = Arrays.copyOf(lists.getQuick(i), a + 1);
                    list[a] = spelling;
                    longer.add(list);
                }
            }
            lists = longer;
        }
        return lists;
    }

    /**
     * The rows of {@code sql} on {@code queryEngine}, see {@link #print}, or the failure of a value that a signature
     * cannot aggregate, such as a negative value of a histogram.
     */
    private static String printOrFailure(String sql, QueryEngine queryEngine) throws Exception {
        try {
            return print(sql, queryEngine);
        } catch (CairoException e) {
            return "failure: " + e.getFlyweightMessage();
        }
    }

    /**
     * The rows of {@code sql} on {@code queryEngine}; a factory of the batch engine executes it twice, and both
     * executions return the same rows.
     */
    private static String print(String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink first = new StringSink();
            for (int execution = 0; execution < (queryEngine == QueryEngine.BATCH ? 2 : 1); execution++) {
                final StringSink sink = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
                }
                if (execution == 0) {
                    first.put(sink);
                } else {
                    TestUtils.assertEquals(sql, first, sink);
                }
            }
            return first.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }
}
