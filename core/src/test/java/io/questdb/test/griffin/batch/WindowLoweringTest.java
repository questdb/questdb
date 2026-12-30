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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.BuiltinFunctionLowerings;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.constantpool.PoolEntry;
import java.lang.classfile.constantpool.Utf8Entry;
import java.util.EnumSet;
import java.util.TreeSet;

/**
 * The registry sweep of the window families: every registered window factory declares its family, which binds the batch
 * engine's kernel to it, but for the test factories in {@link #PENDING}, whose calls the engine rejects.
 */
public class WindowLoweringTest extends AbstractCairoTest {
    // the window factories under io.questdb.griffin.engine.functions that have no kernel; only test factories, see
    // testNoProductionWindowIsPending
    private static final String PENDING = """
            test.TestCountWindowFunctionFactory
            """;
    // a column of each physical type the routed signatures read, with NULL, zero, both signs, the extremes, one step
    // inside them and the special values of the floating types, whose infinities products that overflow at run time
    // store, since an infinite constant folds to NULL, text values with empty, non-ASCII and long values; k
    // partitions the rows, ts and g order them with ties;
    // the DECIMAL256 values have 70 digits, whose sums over the table fit the 76 digits of a sum, see
    // BatchEngineTest#testWindowFollowupDecimalOverflowFailsLikeLegacy
    private static final String TYPES = """
            CREATE TABLE types AS (SELECT x id, (x % 4)::INT k, (x % 5)::INT g,
            CASE x % 9 WHEN 0 THEN 0 WHEN 1 THEN 127 WHEN 2 THEN -128 WHEN 3 THEN 1 WHEN 4 THEN -1 ELSE rnd_byte() END b,
            CASE x % 8 WHEN 0 THEN 0 WHEN 1 THEN 32_767 WHEN 2 THEN -32_768 WHEN 3 THEN -32_767 ELSE rnd_short() END::SHORT e,
            CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN 2_147_483_647 WHEN 2 THEN -2_147_483_647 WHEN 3 THEN 0 WHEN 4 THEN -1 ELSE rnd_int() END i,
            CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN 9_223_372_036_854_775_807 WHEN 2 THEN -9_223_372_036_854_775_807 WHEN 3 THEN 1
              ELSE rnd_long() END l,
            CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN CAST(3.4028235e38 AS FLOAT) * CAST(x + 1 AS FLOAT) WHEN 2 THEN -CAST(3.4028235e38 AS FLOAT) * CAST(x + 1 AS FLOAT) WHEN 3 THEN -CAST(0.0 AS FLOAT) WHEN 4 THEN CAST(1.4e-45 AS FLOAT)
              ELSE rnd_float() * CAST(1_000 AS FLOAT) - CAST(500 AS FLOAT) END f,
            CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN -0.0 WHEN 4 THEN 4.9e-324
              WHEN 5 THEN 1e17 WHEN 6 THEN 1.7976931348623157e308 ELSE rnd_double() * 1_000 - 500 END d,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_date('1950-01-01', '2050-01-01', 0) END m,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END n,
            CASE x % 7 WHEN 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END::TIMESTAMP_NS nn,
            rnd_decimal(2, 1, 4) e8, rnd_decimal(4, 2, 4) e16, rnd_decimal(9, 3, 4) e32, rnd_decimal(18, 4, 4) e64,
            rnd_decimal(38, 5, 4) e128, rnd_decimal(70, 6, 4)::DECIMAL(76, 6) e256, rnd_symbol('p', 'q', 'r', NULL) y,
            CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞' WHEN 4 THEN 'a value past the inline part ' || (x % 40)
              ELSE rnd_str('a', 'b', NULL) END::VARCHAR vc,
            CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE rnd_str('ünï', 'b', NULL) END st,
            (x / 2 * 1_000_000)::TIMESTAMP ts
            FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR""";
    // a streamed window, a stored one over a sort with ties and one without ORDER BY
    private static final String[] WINDOWS = {"PARTITION BY k ORDER BY ts", "ORDER BY g DESC, id", "PARTITION BY k"};

    @Test
    public void testWindowsAreIndependentOfWindowSPI() throws Exception {
        final String spi = "io/questdb/cairo/sql/WindowSPI";
        for (String name : new String[]{"WindowSteps", "WindowStep", "WindowStream", "StoredWindow", "BlockingWindow", "WindowKernel$Batch", "WindowEmaKernel"}) {
            try (InputStream in = BatchTestHooks.class.getResourceAsStream("window/" + name + ".class")) {
                Assert.assertNotNull(name, in);
                for (PoolEntry entry : ClassFile.of().parse(in.readAllBytes()).constantPool()) {
                    if (entry instanceof Utf8Entry utf8) {
                        final String value = utf8.stringValue();
                        Assert.assertFalse(name + " references " + value, value.equals(spi) || value.contains("L" + spi + ";"));
                    }
                }
            }
        }
    }

    @Test
    public void testRegisteredFactoriesDeclareTheirFamily() {
        final EnumSet<WindowLowering.Family> declared = EnumSet.noneOf(WindowLowering.Family.class);
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final WindowLowering.Family lowering = BuiltinFunctionLowerings.windowLowering(overload.getImplementation().getClass());
                final String signature = overload.getFactory().getSignature();
                Assert.assertEquals(signature, lowering, overload.getWindowLowering());
                if (lowering != null) {
                    Assert.assertTrue(signature, overload.getFactory().isWindow());
                    Assert.assertNull(signature, overload.getScalarLowering());
                    Assert.assertNull(signature, overload.getAggregateLowering());
                    declared.add(lowering);
                }
            }
        });
        Assert.assertEquals(EnumSet.allOf(WindowLowering.Family.class), declared);
    }

    @Test
    public void testNoProductionWindowIsPending() {
        // every window factory outside the package of the test factories has a kernel
        final TreeSet<String> unrouted = new TreeSet<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final String className = overload.getImplementation().getClass().getName();
                if (overload.getFactory().isWindow() && overload.getWindowLowering() == null
                        && !className.startsWith("io.questdb.griffin.engine.functions.test.")) {
                    unrouted.add(className);
                }
            }
        });
        Assert.assertEquals("", String.join("\n", unrouted));
    }

    @Test
    public void testRegisteredWindowsAreRoutedOrPending() {
        final TreeSet<String> pending = new TreeSet<>(PENDING.lines().map(String::trim).toList());
        final TreeSet<String> unrouted = new TreeSet<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                if (overload.getFactory().isWindow() && overload.getWindowLowering() == null) {
                    unrouted.add(overload.getImplementation().getClass().getName().substring("io.questdb.griffin.engine.functions.".length()));
                }
            }
        });
        System.out.println("window factories without a kernel: " + unrouted.size());
        Assert.assertEquals(String.join("\n", pending), String.join("\n", unrouted));
    }

    @Test
    public void testWindowWithoutKernelIsRejected() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT x, row_number() OVER (), test_count(x::DOUBLE) OVER () FROM long_sequence(3)", 32,
                        "the batch engine has no kernel for the window function test_count(D)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRoutedWindowsRunOnKernelsAndMatchLegacy() throws Exception {
        // every routed signature over each column of the types it reads, and over a computed value of them, in a
        // streamed, a stored and an unordered window, returns legacy's rows on the batch engine
        assertMemoryLeak(() -> {
            execute(TYPES);
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> ordered = new TreeSet<>();
            final TreeSet<String> unordered = new TreeSet<>();
            // the keep flags of SUBSAMPLE, over the rows in the ascending order of the timestamp
            final TreeSet<String> subsampled = new TreeSet<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    final WindowLowering.Family family = overload.getWindowLowering();
                    if (family == null) {
                        continue;
                    }
                    if (overload.getSigArgCount() == 0) {
                        calls.add(name + "()");
                        continue;
                    }
                    if (family == WindowLowering.Family.NTILE) {
                        calls.add(name + "(3)");
                        continue;
                    }
                    switch (family) {
                        case CADENCE -> {
                            subsampled.add(overload.getSigArgCount() > 1 ? name + "(7, 42)" : name + "(7)");
                            continue;
                        }
                        case UNIFORM -> {
                            subsampled.add(name + "(10)");
                            continue;
                        }
                        case LTTB, M4, MINMAX -> {
                            final String gap = overload.getSigArgCount() > 3 ? ", '30m'" : "";
                            subsampled.add(name + "(ts, d, 10" + gap + ")");
                            subsampled.add(name + "(ts, l, 7" + gap + ")");
                            subsampled.add(name + "(ts, CASE WHEN id % 3 > 0 THEN f END, 50" + gap + ")");
                            continue;
                        }
                        case SDT -> {
                            subsampled.add(name + "(ts, d, 0.5)");
                            subsampled.add(name + "(ts, i, 0)");
                            continue;
                        }
                        default -> {
                        }
                    }
                    final int type = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0));
                    for (String column : columns(type)) {
                        switch (family) {
                            case CORR, COVAR_POP, COVAR_SAMP -> {
                                calls.add(name + "(" + column + ", id::DOUBLE)");
                                calls.add(name + "(id % 7, " + column + ")");
                                calls.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, " + column + " * 2)");
                            }
                            case EMA -> {
                                // a moving average needs ORDER BY
                                ordered.add(name + "(" + column + ", 'alpha', 0.3)");
                                ordered.add(name + "(" + column + ", 'period', 5)");
                                ordered.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, 'second', 2)");
                            }
                            case VWEMA -> {
                                ordered.add(name + "(" + column + ", 'alpha', 0.4, id % 5 - 1.0)");
                                ordered.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, 'minute', 1, " + column + ")");
                            }
                            case PERCENTILE_CONT, PERCENTILE_DISC -> {
                                // a percentile reads the whole partition, without ORDER BY
                                unordered.add(name + "(" + column + ", 0.3)");
                                unordered.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, 1.0)");
                            }
                            case MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC -> {
                                unordered.add(name + "(" + column + ", ARRAY[0.3, 0.0, 1.0, 0.5])");
                                unordered.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, ARRAY[0.99])");
                            }
                            case AVG, COUNT, KSUM, MAX, MIN, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP -> {
                                // avg(x, scale) divides its DECIMAL values into a scale of its own
                                final String scale = overload.getSigArgCount() > 1 ? ", 3" : "";
                                calls.add(name + "(" + column + scale + ")");
                                // a CASE over a SYMBOL is a STRING, which count(Ø) counts
                                if (type != ColumnType.SYMBOL) {
                                    calls.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END" + scale + ")");
                                }
                            }
                            case LAG, LEAD -> {
                                calls.add(name + "(" + column + ")");
                                calls.add(name + "(" + column + ", 2) IGNORE NULLS");
                                if (type != ColumnType.SYMBOL) {
                                    calls.add(name + "(" + column + ", 3, " + column + ")");
                                    calls.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, 1)");
                                }
                            }
                            case NTH_VALUE -> {
                                calls.add(name + "(" + column + ", 2)");
                                calls.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END, 3)");
                            }
                            default -> {
                                calls.add(name + "(" + column + ")");
                                calls.add(name + "(" + column + ") IGNORE NULLS");
                                calls.add(name + "(CASE WHEN id % 3 > 0 THEN " + column + " END)");
                            }
                        }
                    }
                }
            });
            calls.addAll(ordered);
            calls.addAll(unordered);
            for (String call : subsampled) {
                // a timestamp that ascends in the order of the window: the designated one, also over sorted rows
                for (String window : new String[]{"ORDER BY ts", "ORDER BY id"}) {
                    for (String sql : new String[]{
                            "SELECT id, " + call + " OVER (" + window + ") FROM types",
                            "SELECT id, " + call + " OVER (" + window + ") FROM types WHERE id % 4 <> 1",
                            "SELECT id, " + call + " OVER (" + window + ") FROM types WHERE id < 0"
                    }) {
                        assertBatchMatchesLegacy(sql, false);
                    }
                }
            }
            for (String call : calls) {
                for (String window : WINDOWS) {
                    if (ordered.contains(call) && !window.contains("ORDER BY") || unordered.contains(call) && window.contains("ORDER BY")) {
                        continue;
                    }
                    // a value function with ORDER BY reads a frame of rows, which a RANGE frame bounds by the
                    // designated timestamp only; a frame aggregate reads its default frame, the partition up to
                    // the current row with ORDER BY and the whole partition without
                    final String frame = call.startsWith("first_value") || call.startsWith("last_value") || call.startsWith("nth_value")
                            ? " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW" : "";
                    for (String sql : new String[]{
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types",
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types WHERE id % 4 <> 1",
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types WHERE id < 0"
                    }) {
                        assertBatchMatchesLegacy(sql, !window.contains("ORDER BY") && isAdding(call));
                    }
                }
            }
        });
    }

    /**
     * Compares the rows of the engines. The kernels add up a whole partition in lanes and legacy adds row by row, so a
     * DOUBLE that {@code isSumOfPartition} may differ in its last digits.
     */
    private static void assertBatchMatchesLegacy(String sql, boolean isSumOfPartition) throws Exception {
        final String legacy = print(sql, QueryEngine.LEGACY);
        final String batch = print(sql, QueryEngine.BATCH);
        if (isSumOfPartition && isSumOfOtherOrder(legacy, batch)) {
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(sql, ColumnType.DOUBLE, factory.getMetadata().getColumnType(1));
            }
        } else {
            TestUtils.assertEquals(sql, legacy, batch);
        }
    }

    /**
     * The columns of {@link #TYPES} of a declared argument type.
     */
    private static String[] columns(int type) {
        return switch (type) {
            case ColumnType.LONG -> new String[]{"l", "i", "e", "b"};
            case ColumnType.DOUBLE -> new String[]{"d", "f"};
            case ColumnType.DATE -> new String[]{"m"};
            case ColumnType.TIMESTAMP -> new String[]{"n", "nn"};
            case ColumnType.DECIMAL -> new String[]{"e8", "e16", "e32", "e64", "e128", "e256"};
            case ColumnType.SYMBOL -> new String[]{"y"};
            // a STRING converts to the VARCHAR count() reads
            case ColumnType.VARCHAR -> new String[]{"vc", "st"};
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * Whether {@code call} adds up floating-point numbers, whose sum depends on the order of the additions.
     */
    private static boolean isAdding(String call) {
        return switch (call.substring(0, call.indexOf('('))) {
            case "avg", "corr", "covar_pop", "covar_samp", "ksum", "stddev", "stddev_pop", "stddev_samp", "sum",
                 "var_pop", "var_samp", "variance" -> true;
            default -> false;
        };
    }

    /**
     * Whether the rows, each an id and a number, differ, and in nothing but the last digits of the number.
     */
    private static boolean isSumOfOtherOrder(String legacy, String batch) {
        final String[] legacyRows = legacy.split("\n", -1);
        final String[] batchRows = batch.split("\n", -1);
        if (legacyRows.length != batchRows.length || legacy.equals(batch)) {
            return false;
        }
        for (int row = 0; row < legacyRows.length; row++) {
            if (legacyRows[row].equals(batchRows[row])) {
                continue;
            }
            final String[] legacyCells = legacyRows[row].split("\t", -1);
            final String[] batchCells = batchRows[row].split("\t", -1);
            if (row == 0 || !legacyCells[0].equals(batchCells[0]) || legacyCells[1].equals("null") || batchCells[1].equals("null")) {
                return false;
            }
            final double expected = Double.parseDouble(legacyCells[1]);
            if (Math.abs(expected - Double.parseDouble(batchCells[1])) > 1e-13 * Math.abs(expected)) {
                return false;
            }
        }
        return true;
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
