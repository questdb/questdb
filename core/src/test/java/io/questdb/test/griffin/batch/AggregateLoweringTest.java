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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Record;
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
import io.questdb.std.Numbers;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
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
    // the infinities. The small value of l is 2, not 1: a partial sum of Long.MAX_VALUE + 1 is LONG_NULL (the sentinel
    // for an empty group), see GroupByTest#testIntegerSumPassesThroughLongMin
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
    public void testRoutedAggregateFamiliesExactValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE exact_agg (
                        ts TIMESTAMP,
                        k INT,
                        i INT,
                        d DOUBLE,
                        dec DECIMAL(6, 2),
                        t BOOLEAN,
                        s VARCHAR
                    ) TIMESTAMP(ts)""");
            execute("""
                    INSERT INTO exact_agg VALUES
                        ('2024-01-01T00:00:00.000000Z', 1, NULL, NULL, NULL, true, NULL),
                        ('2024-01-01T00:00:02.000000Z', 1, 10, 10.0, 10.50m, true, 'b'),
                        ('2024-01-01T00:00:05.000000Z', 1, 20, 20.0, 20.50m, false, 'a'),
                        ('2024-01-01T00:00:06.000000Z', 1, 20, 30.0, 30.00m, true, 'b'),
                        ('2024-01-01T00:00:10.000000Z', 1, 30, 40.0, 40.00m, true, 'c')""");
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
            try {
                TestUtils.assertEquals(
                        """
                                c\tci\tcd\tsi\tai\tmini\tmaxi\tfi\tfni\tli\tlni\tba\tbo\tbx\tbla\tblo\tmd\tsa\tsda\tsdec\tadec\tad4\tamin\tamax\tpd\tpc\ttw
                                5\t4\t3\t80\t20.0\t10\t30\tnull\t10\t30\t30\t0\t30\t20\tfalse\ttrue\t20\tb,a,b,c\tb,a,c\t101.00\t25.25\t25.2500\tb\tc\t20.0\t25.0\t21.25
                                """,
                        printBatch("""
                                SELECT
                                    count() c,
                                    count(i) ci,
                                    count_distinct(i) cd,
                                    sum(i) si,
                                    avg(i) ai,
                                    min(i) mini,
                                    max(i) maxi,
                                    first(i) fi,
                                    first_not_null(i) fni,
                                    last(i) li,
                                    last_not_null(i) lni,
                                    bit_and(i) ba,
                                    bit_or(i) bo,
                                    bit_xor(i) bx,
                                    bool_and(t) bla,
                                    bool_or(t) blo,
                                    mode(i) md,
                                    string_agg(s, ',') sa,
                                    string_distinct_agg(s, ',') sda,
                                    sum(dec) sdec,
                                    avg(dec) adec,
                                    avg(dec, 4) ad4,
                                    arg_min(s, i) amin,
                                    arg_max(s, i) amax,
                                    percentile_disc(d, 0.5) pd,
                                    percentile_cont(d, 0.5) pc,
                                    twap(d, ts) tw
                                FROM exact_agg""")
                );
                TestUtils.assertEquals(
                        "ord\tba\n" + "true\t20\n",
                        printBatch("SELECT isOrdered(i) ord, bit_and(i) ba FROM exact_agg WHERE i > 15")
                );
                Assert.assertEquals(0, legacyCalls.get());
            } finally {
                hooks.setCompileObserver(null);
            }
        });
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsPart0() throws Exception {
        assertRoutedAggregates(0);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsPart1() throws Exception {
        assertRoutedAggregates(1);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsPart2() throws Exception {
        assertRoutedAggregates(2);
    }

    @Test
    public void testRoutedAggregatesRunOnKernelsPart3() throws Exception {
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
            final StringSink expectedAll = new StringSink();
            expectedAll.put("d\n");
            for (int v = 1; v <= 7_000; v++) {
                expectedAll.put(v > 1 ? "," : "").put('s').put(v % 7_000);
            }
            expectedAll.put('\n');

            // Independently compute expected outputs for all 5 query shapes from v = 1..9_000.
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] byKey = new LinkedHashSet[3];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] byKeyFiltered = new LinkedHashSet[3];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[][] byHourKey = new LinkedHashSet[3][3];
            for (int k = 0; k < 3; k++) {
                byKey[k] = new LinkedHashSet<>();
                byKeyFiltered[k] = new LinkedHashSet<>();
                for (int b = 0; b < 3; b++) {
                    byHourKey[b][k] = new LinkedHashSet<>();
                }
            }
            final LinkedHashSet<String> mod5Filtered = new LinkedHashSet<>();
            final StringSink expected1s = new StringSink();
            expected1s.put("ts\tstring_distinct_agg\n");
            for (int v = 1; v <= 9_000; v++) {
                final int k = v % 3;
                final String sym = "s" + (v % 7_000);
                byKey[k].add(sym);
                if (v % 5 == 2) {
                    mod5Filtered.add(sym);
                }
                if (v > 6_000) {
                    byKeyFiltered[k].add(sym);
                }
                MicrosTimestampDriver.INSTANCE.append(expected1s, v * 1_000_000L);
                expected1s.put('\t').put(sym).put('\n');
                final int hourBucket = (v - 1) / 3_600;
                byHourKey[hourBucket][k].add(sym);
            }

            final StringSink expectedByKey = new StringSink();
            expectedByKey.put("k\tstring_distinct_agg\n");
            final StringSink expectedByKeyFiltered = new StringSink();
            expectedByKeyFiltered.put("k\tstring_distinct_agg\n");
            for (int k = 0; k < 3; k++) {
                expectedByKey.put(k).put('\t').put(String.join(",", byKey[k])).put('\n');
                expectedByKeyFiltered.put(k).put('\t').put(String.join(",", byKeyFiltered[k])).put('\n');
            }
            final String expectedMod5 = "string_distinct_agg\n" + String.join(",", mod5Filtered) + "\n";

            final StringSink expected1h = new StringSink();
            expected1h.put("ts\tk\tstring_distinct_agg\n");
            for (int b = 0; b < 3; b++) {
                final long bucketTs = (1L + b * 3_600L) * 1_000_000L;
                for (int k = 0; k < 3; k++) {
                    MicrosTimestampDriver.INSTANCE.append(expected1h, bucketTs);
                    expected1h.put('\t').put(k).put('\t').put(String.join(",", byHourKey[b][k])).put('\n');
                }
            }

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            try {
                TestUtils.assertEquals(expectedAll, printBatch("SELECT " + call + " d FROM keys"));
                TestUtils.assertEquals(
                        expectedByKey,
                        sortDataRows(printBatch("SELECT k, " + call + " FROM keys"))
                );
                TestUtils.assertEquals(
                        expectedMod5,
                        printBatch("SELECT " + call + " FILTER (WHERE v % 5 = 2) FROM keys")
                );
                TestUtils.assertEquals(
                        expectedByKeyFiltered,
                        sortDataRows(printBatch("SELECT k, " + call + " FILTER (WHERE v > 6_000) FROM keys"))
                );
                TestUtils.assertEquals(
                        expected1s,
                        printBatch("SELECT ts, " + call + " FROM keys SAMPLE BY 1s ALIGN TO FIRST OBSERVATION")
                );
                final String actual1h = printBatch("SELECT ts, k, " + call + " FROM keys SAMPLE BY 1h ALIGN TO FIRST OBSERVATION");
                assertTimestampsNonDecreasing(actual1h);
                TestUtils.assertEquals(expected1h, sortDataRows(actual1h));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Runs each declared signature over its physical input types, computed arguments and execution parameters: each
     * accepted ordinary aggregate, SAMPLE BY and WINDOW JOIN must use kernels and produce consistent results across
     * HashGroupBy, StreamGroupBy, and WindowJoin. A test runs every {@link #ROUTED_PARTS}th call from call {@code part}
     * on, so that the tests of all parts run every call.
     */
    private void assertRoutedAggregates(int part) throws Exception {
        assertMemoryLeak(() -> {
            execute(TYPES);
            execute("CREATE TABLE probes (probe_time TIMESTAMP) TIMESTAMP(probe_time)");
            // The first and last windows are empty, and the middle windows contain rows with duplicate timestamps.
            execute("INSERT INTO probes VALUES (0), (2000000), (8000000), (17000000), (35000000), (6000000000)");
            final long[] probeTimes = {0L, 2_000_000L, 8_000_000L, 17_000_000L, 35_000_000L, 6_000_000_000L};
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
                    final boolean adding = isAdding(entry.getValue());

                    // 1. Ungrouped & keyed HashGroupBy vs 1-day single-bucket StreamGroupBy (all 5,000 rows span < 5,000s < 1d).
                    final String qAllSql = "SELECT " + call + " FROM types";
                    final String qAll = runBatchNoLegacy(qAllSql, legacyCalls);
                    final String qAllStream = runBatchNoLegacy(
                            "SELECT ts, " + call + " FROM types SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                            legacyCalls
                    );
                    assertBatchRowsEqual(qAllSql, qAll, dropFirstColumn(qAllStream), adding);

                    final String qKeyedSql = "SELECT k, " + call + " FROM types";
                    final String qKeyed = runBatchNoLegacy(qKeyedSql, legacyCalls);
                    final String qKeyedStream = runBatchNoLegacy(
                            "SELECT ts, k, " + call + " FROM types SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                            legacyCalls
                    );
                    assertBatchRowsEqual(
                            qKeyedSql,
                            sortDataRows(qKeyed),
                            sortDataRows(dropFirstColumn(qKeyedStream)),
                            adding
                    );

                    final String qFiltSql = "SELECT " + call + " FROM types WHERE id % 3 <> 1";
                    final String qFilt = runBatchNoLegacy(qFiltSql, legacyCalls);
                    final String qFiltStream = runBatchNoLegacy(
                            "SELECT ts, " + call + " FROM types WHERE id % 3 <> 1 SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                            legacyCalls
                    );
                    assertBatchRowsEqual(qFiltSql, qFilt, dropFirstColumn(qFiltStream), adding);

                    final String qFiltKeyedSql = "SELECT k, " + call + " FROM types WHERE id % 3 <> 1";
                    final String qFiltKeyed = runBatchNoLegacy(qFiltKeyedSql, legacyCalls);
                    final String qFiltKeyedStream = runBatchNoLegacy(
                            "SELECT ts, k, " + call + " FROM types WHERE id % 3 <> 1 SAMPLE BY 1d ALIGN TO FIRST OBSERVATION",
                            legacyCalls
                    );
                    assertBatchRowsEqual(
                            qFiltKeyedSql,
                            sortDataRows(qFiltKeyed),
                            sortDataRows(dropFirstColumn(qFiltKeyedStream)),
                            adding
                    );

                    // 2. Empty input (id < 0): must succeed or fail deterministically with 0 legacy calls and 1 output row when succeeding.
                    final String qEmptySql = "SELECT " + call + " FROM types WHERE id < 0";
                    final String qEmpty = runBatchNoLegacy(qEmptySql, legacyCalls);
                    if (!isFailure(qEmpty)) {
                        Assert.assertEquals(qEmptySql + ": expected 1 row on empty input", 1, dataRowCount(qEmpty));
                    }

                    // 3. Small 2-row keyed GROUP BY (id < 3: id=1 -> k=1, id=2 -> k=2) vs single-row ungrouped aggregates.
                    final String qSmallSql = "SELECT k, " + call + ", count() FROM types WHERE id < 3";
                    final String qSmall = runBatchNoLegacy(qSmallSql, legacyCalls);
                    final String single1 = runBatchNoLegacy("SELECT " + call + " FROM types WHERE id = 1", legacyCalls);
                    final String single2 = runBatchNoLegacy("SELECT " + call + " FROM types WHERE id = 2", legacyCalls);
                    if (isFailure(qSmall)) {
                        Assert.assertTrue(
                                qSmallSql + " failed with [" + qSmall + "] but single-row checks gave [" + single1 + "] / [" + single2 + "]",
                                qSmall.equals(single1) || qSmall.equals(single2)
                        );
                    } else {
                        final String[] s1Lines = single1.split("\n", -1);
                        final String[] s2Lines = single2.split("\n", -1);
                        final String aggHeader = s1Lines[0];
                        final String countHeader = "count".equals(aggHeader) ? "count1" : "count";
                        final String expectedSmall = "k\t" + aggHeader + "\t" + countHeader + "\n"
                                + "1\t" + s1Lines[1] + "\t1\n"
                                + "2\t" + s2Lines[1] + "\t1\n";
                        assertBatchRowsEqual(qSmallSql, expectedSmall, sortDataRows(qSmall), adding);
                    }

                    // 4. Filtered 1s SAMPLE BY (3,333 single-row buckets; first observation is id=2 at ts=1s).
                    final String qSample1sSql = "SELECT ts, " + call + " FROM types WHERE id % 3 <> 1 SAMPLE BY 1s ALIGN TO FIRST OBSERVATION";
                    final String qSample1s = runBatchNoLegacy(qSample1sSql, legacyCalls);
                    if (isFailure(qSample1s)) {
                        final String qSample1sHash = runBatchNoLegacy(
                                "SELECT -(ts::LONG) bucket_key, " + call + " FROM types WHERE id % 3 <> 1",
                                legacyCalls
                        );
                        TestUtils.assertEquals(qSample1sSql, qSample1sHash, qSample1s);
                    } else {
                        Assert.assertEquals(qSample1sSql + ": expected 3333 1s buckets", 3_333, dataRowCount(qSample1s));
                        final String[] sample1Lines = qSample1s.split("\n", -1);
                        final String[] s2Lines = single2.split("\n", -1);
                        TestUtils.assertEquals(
                                qSample1sSql + " (bucket 0)",
                                "1970-01-01T00:00:01.000000Z\t" + s2Lines[1],
                                sample1Lines[1]
                        );
                    }

                    // 5. Keyed 3s SAMPLE BY (5,000 rows: bucket 0 at ts=0 has k=1 (id=1) and k=2 (id=2), matching single1/single2).
                    final String qSample3sSql = "SELECT ts, k, " + call + " FROM types SAMPLE BY 3s ALIGN TO FIRST OBSERVATION";
                    final String qSample3s = runBatchNoLegacy(qSample3sSql, legacyCalls);
                    if (isFailure(qSample3s)) {
                        final String qSample3sHash = runBatchNoLegacy(
                                "SELECT -(ts::LONG / 3_000_000) bucket_key, k, " + call + " FROM types",
                                legacyCalls
                        );
                        TestUtils.assertEquals(qSample3sSql, qSample3sHash, qSample3s);
                    } else {
                        Assert.assertEquals(qSample3sSql + ": expected 5000 (bucket, k) rows", 5_000, dataRowCount(qSample3s));
                        final String[] sample3Lines = qSample3s.split("\n", -1);
                        final String[] s1Lines = single1.split("\n", -1);
                        final String[] s2Lines = single2.split("\n", -1);
                        final String[] bucket0Actual = {sample3Lines[1], sample3Lines[2]};
                        Arrays.sort(bucket0Actual);
                        final String[] bucket0Expected = {
                                "1970-01-01T00:00:00.000000Z\t1\t" + s1Lines[1],
                                "1970-01-01T00:00:00.000000Z\t2\t" + s2Lines[1]
                        };
                        TestUtils.assertEquals(
                                qSample3sSql + " (bucket 0)",
                                String.join("\n", bucket0Expected),
                                String.join("\n", bucket0Actual)
                        );
                    }

                    // 6. WINDOW JOIN over 6 probe timestamps compared probe-by-probe against plain WHERE range aggregates.
                    final String window = "SELECT probe_time, " + call + " q FROM probes WINDOW JOIN types "
                            + "RANGE BETWEEN 3 seconds PRECEDING AND 1 second PRECEDING EXCLUDE PREVAILING";
                    legacyCalls.set(0);
                    switch (entry.getValue()) {
                        case SPARKLINE ->
                                assertRejected(window, call, "sparkline() requires the base query to provide ascending designated timestamp order");
                        // A WINDOW JOIN designates the master's time. The aggregate takes the slave's timestamp.
                        case TWAP ->
                                assertRejected(window, call, "twap() requires the table's designated timestamp as the second argument");
                        default -> {
                            final String actualWindow = runBatchNoLegacy(window, legacyCalls);
                            final String expectedWindow = expectedWindowJoin(call, probeTimes, qEmpty, legacyCalls);
                            assertBatchRowsEqual(window, expectedWindow, actualWindow, adding);
                        }
                    }
                    Assert.assertEquals(window, 0, legacyCalls.get());
                }
                // GROUPING() and GROUPING_ID() under each kind of grouping sets, over all rows and over none,
                // verified against an independent plain-Java aggregation over the raw (k, b, e, i) columns.
                if (part == 0) {
                    assertGroupingSetsExact(legacyCalls);
                }
            } finally {
                hooks.setCompileObserver(null);
                bindVariableService.clear();
            }
        });
    }

    private static String expectedWindowJoin(
            String call,
            long[] probeTimes,
            String qEmpty,
            AtomicInteger legacyCalls
    ) throws Exception {
        final StringSink expected = new StringSink();
        expected.put("probe_time\tq\n");
        for (long probe : probeTimes) {
            final String probeResult;
            if (probe == 0L || probe == 6_000_000_000L) {
                probeResult = qEmpty;
            } else {
                final String probeSql = "SELECT " + call + " FROM types WHERE ts >= "
                        + (probe - 3_000_000L) + "::TIMESTAMP AND ts <= " + (probe - 1_000_000L) + "::TIMESTAMP";
                probeResult = runBatchNoLegacy(probeSql, legacyCalls);
            }
            if (isFailure(probeResult)) {
                return probeResult;
            }
            final String[] lines = probeResult.split("\n", -1);
            MicrosTimestampDriver.INSTANCE.append(expected, probe);
            expected.put('\t').put(lines[1]).put('\n');
        }
        return expected.toString();
    }

    private static void assertGroupingSetsExact(AtomicInteger legacyCalls) throws Exception {
        // Read raw (k, b, e, i) columns once so the grouping-sets reference model is independent of GROUP BY / ROLLUP / CUBE.
        final List<int[]> rawRows = new ArrayList<>(5_000);
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select("SELECT k, b, e, i FROM types");
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                rawRows.add(new int[]{rec.getInt(0), rec.getInt(1), rec.getShort(2), rec.getInt(3)});
            }
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }

        final Map<Long, Long> kbCount = new HashMap<>();
        final Map<Integer, Long> kCount = new HashMap<>();
        final Map<Integer, Long> eCount = new HashMap<>();
        final Map<Long, long[]> kbSum = new HashMap<>();
        final Map<Integer, long[]> kSum = new HashMap<>();
        final Map<Integer, long[]> bSum = new HashMap<>();
        final long[] totalSum = new long[2]; // [0] = sum, [1] = nonNullCount

        for (int[] row : rawRows) {
            final int k = row[0];
            final int b = row[1];
            final int e = row[2];
            final int i = row[3];
            final long kb = (((long) k) << 32) | (b & 0xFFFFFFFFL);
            kbCount.merge(kb, 1L, Long::sum);
            kCount.merge(k, 1L, Long::sum);
            eCount.merge(e, 1L, Long::sum);
            accumulateSum(kbSum.computeIfAbsent(kb, ignored -> new long[2]), i);
            accumulateSum(kSum.computeIfAbsent(k, ignored -> new long[2]), i);
            accumulateSum(bSum.computeIfAbsent(b, ignored -> new long[2]), i);
            accumulateSum(totalSum, i);
        }

        // 1. ROLLUP(k, b): sets (k, b), (k), ()
        final StringSink rollupExpected = new StringSink();
        rollupExpected.put("k\tb\tgk\tgb\tgkb\tgbk\tcount\n");
        for (Map.Entry<Long, Long> entry : kbCount.entrySet()) {
            final int k = (int) (entry.getKey() >> 32);
            final int b = (int) (long) entry.getKey();
            rollupExpected.put(k).put('\t').put(b).put("\t0\t0\t0\t0\t").put(entry.getValue()).put('\n');
        }
        for (Map.Entry<Integer, Long> entry : kCount.entrySet()) {
            rollupExpected.put(entry.getKey()).put("\tnull\t0\t1\t1\t2\t").put(entry.getValue()).put('\n');
        }
        rollupExpected.put("null\tnull\t1\t1\t3\t3\t").put(rawRows.size()).put('\n');
        final String rollupSql = "SELECT k, b, grouping(k) gk, grouping(b) gb, grouping_id(k, b) gkb, grouping_id(b, k) gbk, count() FROM types GROUP BY ROLLUP(k, b)";
        TestUtils.assertEquals(rollupSql, sortDataRows(rollupExpected.toString()), sortDataRows(runBatchNoLegacy(rollupSql, legacyCalls)));

        // 2. CUBE(k, b): sets (k, b), (k), (b), ()
        final StringSink cubeExpected = new StringSink();
        cubeExpected.put("k\tb\tgkb\tgk\tsum\n");
        for (Map.Entry<Long, long[]> entry : kbSum.entrySet()) {
            final int k = (int) (entry.getKey() >> 32);
            final int b = (int) (long) entry.getKey();
            cubeExpected.put(k).put('\t').put(b).put("\t0\t0\t");
            appendSum(cubeExpected, entry.getValue());
        }
        for (Map.Entry<Integer, long[]> entry : kSum.entrySet()) {
            cubeExpected.put(entry.getKey()).put("\tnull\t1\t0\t");
            appendSum(cubeExpected, entry.getValue());
        }
        for (Map.Entry<Integer, long[]> entry : bSum.entrySet()) {
            cubeExpected.put("null\t").put(entry.getKey()).put("\t2\t1\t");
            appendSum(cubeExpected, entry.getValue());
        }
        cubeExpected.put("null\tnull\t3\t1\t");
        appendSum(cubeExpected, totalSum);
        final String cubeSql = "SELECT k, b, grouping_id(k, b) gkb, grouping(k) gk, sum(i) FROM types GROUP BY CUBE(k, b)";
        TestUtils.assertEquals(cubeSql, sortDataRows(cubeExpected.toString()), sortDataRows(runBatchNoLegacy(cubeSql, legacyCalls)));

        // 3. GROUPING SETS ((k, b), (e), ())
        final StringSink setsExpected = new StringSink();
        setsExpected.put("k\tb\te\tg\tcount\n");
        for (Map.Entry<Long, Long> entry : kbCount.entrySet()) {
            final int k = (int) (entry.getKey() >> 32);
            final int b = (int) (long) entry.getKey();
            setsExpected.put(k).put('\t').put(b).put("\t0\t4\t").put(entry.getValue()).put('\n');
        }
        for (Map.Entry<Integer, Long> entry : eCount.entrySet()) {
            setsExpected.put("null\tnull\t").put(entry.getKey()).put("\t3\t").put(entry.getValue()).put('\n');
        }
        setsExpected.put("null\tnull\t0\t7\t").put(rawRows.size()).put('\n');
        final String setsSql = "SELECT k, b, e, grouping_id(e, k, b) g, count() FROM types GROUP BY GROUPING SETS ((k, b), (e), ())";
        TestUtils.assertEquals(setsSql, sortDataRows(setsExpected.toString()), sortDataRows(runBatchNoLegacy(setsSql, legacyCalls)));

        // 4. Empty input under ROLLUP(k, b) emits the single grand-total row.
        final String emptyRollupSql = "SELECT k, b, grouping_id(k, b) g, count() FROM types WHERE id < 0 GROUP BY ROLLUP(k, b)";
        TestUtils.assertEquals(emptyRollupSql, "k\tb\tg\tcount\nnull\tnull\t3\t0\n", runBatchNoLegacy(emptyRollupSql, legacyCalls));
    }

    private static void accumulateSum(long[] acc, int i) {
        if (i != Numbers.INT_NULL) {
            acc[0] += i;
            acc[1]++;
        }
    }

    private static void appendSum(StringSink sink, long[] acc) {
        if (acc[1] == 0) {
            sink.put("null\n");
        } else {
            sink.put(acc[0]).put('\n');
        }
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

    private static String runBatchNoLegacy(String sql, AtomicInteger legacyCalls) throws Exception {
        legacyCalls.set(0);
        final String result = printBatchOrFailure(sql);
        Assert.assertEquals(sql, 0, legacyCalls.get());
        return result;
    }

    private static void assertBatchRowsEqual(String sql, String expected, String actual, boolean isAdding) throws Exception {
        if (!isAdding || !isSumOfOtherOrder(sql, expected, actual)) {
            TestUtils.assertEquals(sql, expected, actual);
        }
    }

    private static boolean isFailure(String result) {
        return result.startsWith("failure: ");
    }

    private static int dataRowCount(String rows) {
        final String[] lines = rows.split("\n", -1);
        return Math.max(0, lines.length - 2);
    }

    private static String dropFirstColumn(String rows) {
        if (isFailure(rows)) {
            return rows;
        }
        final String[] lines = rows.split("\n", -1);
        final StringSink sink = new StringSink();
        for (int i = 0; i < lines.length - 1; i++) {
            final int tab = lines[i].indexOf('\t');
            Assert.assertTrue("expected tab in line: " + lines[i], tab >= 0);
            sink.put(lines[i], tab + 1, lines[i].length()).put('\n');
        }
        return sink.toString();
    }

    private static void assertTimestampsNonDecreasing(String rows) {
        final String[] lines = rows.split("\n", -1);
        String prevTs = null;
        for (int i = 1; i < lines.length - 1; i++) {
            final int tab = lines[i].indexOf('\t');
            Assert.assertTrue("expected tab in line: " + lines[i], tab > 0);
            final String ts = lines[i].substring(0, tab);
            if (prevTs != null) {
                Assert.assertTrue("timestamps not monotonic: " + prevTs + " > " + ts, prevTs.compareTo(ts) <= 0);
            }
            prevTs = ts;
        }
    }

    /**
     * Sorts the data lines of {@code rows} (preserving header line 0 and trailing newline).
     */
    private static String sortDataRows(String rows) {
        if (isFailure(rows)) {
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
     * Whether the rows of {@code expected} and {@code actual} differ in nothing but the last digits of DOUBLE and FLOAT
     * values.
     */
    private static boolean isSumOfOtherOrder(String sql, String expected, String actual) throws Exception {
        final String[] expectedRows = expected.split("\n", -1);
        final String[] actualRows = actual.split("\n", -1);
        if (expectedRows.length != actualRows.length || !expectedRows[0].equals(actualRows[0])) {
            return false;
        }
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final RecordMetadata metadata = factory.getMetadata();
            for (int row = 1; row < expectedRows.length; row++) {
                final String[] expectedCells = expectedRows[row].split("\t", -1);
                final String[] actualCells = actualRows[row].split("\t", -1);
                if (expectedCells.length != actualCells.length) {
                    return false;
                }
                for (int i = 0; i < expectedCells.length; i++) {
                    if (expectedCells[i].equals(actualCells[i])) {
                        continue;
                    }
                    final int type = ColumnType.tagOf(metadata.getColumnType(i));
                    if (type != ColumnType.DOUBLE && type != ColumnType.FLOAT || expectedCells[i].equals("null") || actualCells[i].equals("null")) {
                        return false;
                    }
                    final double exp = Double.parseDouble(expectedCells[i]);
                    final double error = Math.abs(exp) * (type == ColumnType.DOUBLE ? 1e-13 : 1e-5);
                    if (Math.abs(exp - Double.parseDouble(actualCells[i])) > error) {
                        return false;
                    }
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
        return true;
    }

    private static void assertRejected(String sql, String call, String message) {
        final SqlException failure = Assert.assertThrows(sql, SqlException.class, () -> printBatch(sql));
        Assert.assertEquals(sql, sql.indexOf(call), failure.getPosition());
        TestUtils.assertEquals(sql, message, failure.getFlyweightMessage());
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
     * The rows of {@code sql} on the batch engine, see {@link #printBatch}, or the failure of a value that a signature
     * cannot aggregate, such as a negative value of a histogram.
     */
    private static String printBatchOrFailure(String sql) throws Exception {
        try {
            return printBatch(sql);
        } catch (CairoException e) {
            return "failure: " + e.getFlyweightMessage();
        }
    }

    /**
     * The rows of {@code sql} on the batch engine; the compiled factory executes it twice, and both
     * executions must return the same rows.
     */
    private static String printBatch(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink first = new StringSink();
            for (int execution = 0; execution < 2; execution++) {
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
