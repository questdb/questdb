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
    public void testEveryWindowFamilyProducesExactValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wf (
                        id LONG,
                        k INT,
                        o INT,
                        v DOUBLE,
                        y DOUBLE,
                        l LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts)
                    """);
            execute("""
                    INSERT INTO wf VALUES
                        (1, 1, 10, 0.0,  0.0, 10,   '2024-01-01T00:00:00.000000Z'),
                        (2, 1, 10, 4.0,  8.0, 20,   '2024-01-01T00:00:01.000000Z'),
                        (3, 1, 20, NULL, 5.0, NULL, '2024-01-01T00:00:02.000000Z'),
                        (4, 1, 30, 2.0,  4.0, 30,   '2024-01-01T00:00:03.000000Z'),
                        (5, 2, 10, 10.0, 2.0, 100,  '2024-01-01T00:00:04.000000Z'),
                        (6, 2, 20, 20.0, 6.0, 200,  '2024-01-01T00:00:05.000000Z')
                    """);

            final EnumSet<WindowLowering.Family> verified = EnumSet.noneOf(WindowLowering.Family.class);

            assertBatchExact(verified, WindowLowering.Family.SUM,
                    "SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tsum\n1\t0.0\n2\t4.0\n3\t4.0\n4\t6.0\n5\t10.0\n6\t30.0\n");
            assertBatchExact(verified, WindowLowering.Family.AVG,
                    "SELECT id, avg(v) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tavg\n1\t0.0\n2\t2.0\n3\t2.0\n4\t2.0\n5\t10.0\n6\t15.0\n");
            assertBatchExact(verified, WindowLowering.Family.KSUM,
                    "SELECT id, ksum(v) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tksum\n1\t0.0\n2\t4.0\n3\t4.0\n4\t6.0\n5\t10.0\n6\t30.0\n");
            assertBatchExact(verified, WindowLowering.Family.COUNT,
                    "SELECT id, count(v) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tcount\n1\t1\n2\t2\n3\t2\n4\t3\n5\t1\n6\t2\n");
            assertBatchExact(verified, WindowLowering.Family.MIN,
                    "SELECT id, min(l) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tmin\n1\t10\n2\t10\n3\t10\n4\t10\n5\t100\n6\t100\n");
            assertBatchExact(verified, WindowLowering.Family.MAX,
                    "SELECT id, max(l) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tmax\n1\t10\n2\t20\n3\t20\n4\t30\n5\t100\n6\t200\n");
            assertBatchExact(verified, WindowLowering.Family.ROW_NUMBER,
                    "SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\trow_number\n1\t1\n2\t2\n3\t3\n4\t4\n5\t1\n6\t2\n");
            assertBatchExact(verified, WindowLowering.Family.RANK,
                    "SELECT id, rank() OVER (PARTITION BY k ORDER BY o) FROM wf",
                    "id\trank\n1\t1\n2\t1\n3\t3\n4\t4\n5\t1\n6\t2\n");
            assertBatchExact(verified, WindowLowering.Family.DENSE_RANK,
                    "SELECT id, dense_rank() OVER (PARTITION BY k ORDER BY o) FROM wf",
                    "id\tdense_rank\n1\t1\n2\t1\n3\t2\n4\t3\n5\t1\n6\t2\n");
            assertBatchExact(verified, WindowLowering.Family.PERCENT_RANK,
                    "SELECT id, percent_rank() OVER (ORDER BY id) FROM wf WHERE id <= 5",
                    "id\tpercent_rank\n1\t0.0\n2\t0.25\n3\t0.5\n4\t0.75\n5\t1.0\n");
            assertBatchExact(verified, WindowLowering.Family.CUME_DIST,
                    "SELECT id, cume_dist() OVER (PARTITION BY k ORDER BY o) FROM wf",
                    "id\tcume_dist\n1\t0.5\n2\t0.5\n3\t0.75\n4\t1.0\n5\t0.5\n6\t1.0\n");
            assertBatchExact(verified, WindowLowering.Family.NTILE,
                    "SELECT id, ntile(2) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tntile\n1\t1\n2\t1\n3\t2\n4\t2\n5\t1\n6\t2\n");
            assertBatchExact(verified, WindowLowering.Family.FIRST_VALUE,
                    "SELECT id, first_value(l) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf",
                    "id\tfirst_value\n1\t10\n2\t10\n3\t20\n4\tnull\n5\t100\n6\t100\n");
            assertBatchExact(verified, WindowLowering.Family.LAST_VALUE,
                    "SELECT id, last_value(l) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf",
                    "id\tlast_value\n1\t10\n2\t20\n3\tnull\n4\t30\n5\t100\n6\t200\n");
            assertBatchExact(verified, WindowLowering.Family.NTH_VALUE,
                    "SELECT id, nth_value(l, 2) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf",
                    "id\tnth_value\n1\tnull\n2\t20\n3\tnull\n4\t30\n5\tnull\n6\t200\n");
            assertBatchExact(verified, WindowLowering.Family.LAG,
                    "SELECT id, lag(l) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tlag\n1\tnull\n2\t10\n3\t20\n4\tnull\n5\tnull\n6\t100\n");
            assertBatchExact(verified, WindowLowering.Family.LEAD,
                    "SELECT id, lead(l) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tlead\n1\t20\n2\tnull\n3\t30\n4\tnull\n5\t200\n6\tnull\n");
            assertBatchExact(verified, WindowLowering.Family.VAR_POP,
                    "SELECT id, var_pop(v) OVER (PARTITION BY k ORDER BY ts) FROM wf WHERE id IN (1, 2, 5, 6)",
                    "id\tvar_pop\n1\t0.0\n2\t4.0\n5\t0.0\n6\t25.0\n");
            assertBatchExact(verified, WindowLowering.Family.STDDEV_POP,
                    "SELECT id, stddev_pop(v) OVER (PARTITION BY k ORDER BY ts) FROM wf WHERE id IN (1, 2, 5, 6)",
                    "id\tstddev_pop\n1\t0.0\n2\t2.0\n5\t0.0\n6\t5.0\n");
            assertBatchExact(verified, WindowLowering.Family.VAR_SAMP,
                    "SELECT id, var_samp(v) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tvar_samp\n1\tnull\n2\t8.0\n3\t8.0\n4\t4.0\n5\tnull\n6\t50.0\n");
            assertBatchExact(verified, WindowLowering.Family.STDDEV_SAMP,
                    "SELECT id, stddev_samp(v) OVER (PARTITION BY k ORDER BY ts) FROM wf WHERE k = 1",
                    "id\tstddev_samp\n1\tnull\n2\t" + Math.sqrt(8.0) + "\n3\t" + Math.sqrt(8.0) + "\n4\t2.0\n");
            assertBatchExact(verified, WindowLowering.Family.COVAR_POP,
                    "SELECT id, covar_pop(v, y) OVER (PARTITION BY k ORDER BY ts) FROM wf WHERE id IN (1, 2, 5, 6)",
                    "id\tcovar_pop\n1\t0.0\n2\t8.0\n5\t0.0\n6\t10.0\n");
            assertBatchExact(verified, WindowLowering.Family.COVAR_SAMP,
                    "SELECT id, covar_samp(v, y) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tcovar_samp\n1\tnull\n2\t16.0\n3\t16.0\n4\t8.0\n5\tnull\n6\t20.0\n");
            assertBatchExact(verified, WindowLowering.Family.CORR,
                    "SELECT id, corr(v, y) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tcorr\n1\tnull\n2\t1.0\n3\t1.0\n4\t1.0\n5\tnull\n6\t1.0\n");
            assertBatchExact(verified, WindowLowering.Family.EMA,
                    "SELECT id, avg(v, 'alpha', 0.5) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tavg\n1\t0.0\n2\t2.0\n3\t2.0\n4\t2.0\n5\t10.0\n6\t15.0\n");
            assertBatchExact(verified, WindowLowering.Family.VWEMA,
                    "SELECT id, avg(v, 'alpha', 0.5, 1.0) OVER (PARTITION BY k ORDER BY ts) FROM wf",
                    "id\tavg\n1\t0.0\n2\t2.0\n3\t2.0\n4\t2.0\n5\t10.0\n6\t15.0\n");
            assertBatchExact(verified, WindowLowering.Family.PERCENTILE_CONT,
                    "SELECT id, percentile_cont(v, 0.5) OVER (PARTITION BY k) FROM wf",
                    "id\tpercentile_cont\n1\t2.0\n2\t2.0\n3\t2.0\n4\t2.0\n5\t15.0\n6\t15.0\n");
            assertBatchExact(verified, WindowLowering.Family.PERCENTILE_DISC,
                    "SELECT id, percentile_disc(v, 0.5) OVER (PARTITION BY k) FROM wf",
                    "id\tpercentile_disc\n1\t2.0\n2\t2.0\n3\t2.0\n4\t2.0\n5\t10.0\n6\t10.0\n");
            assertBatchExact(verified, WindowLowering.Family.MULTI_PERCENTILE_CONT,
                    "SELECT id, percentile_cont(v, ARRAY[0.0, 0.5, 1.0]) OVER (PARTITION BY k) FROM wf",
                    "id\tpercentile_cont\n1\t[0.0,2.0,4.0]\n2\t[0.0,2.0,4.0]\n3\t[0.0,2.0,4.0]\n4\t[0.0,2.0,4.0]\n5\t[10.0,15.0,20.0]\n6\t[10.0,15.0,20.0]\n");
            assertBatchExact(verified, WindowLowering.Family.MULTI_PERCENTILE_DISC,
                    "SELECT id, percentile_disc(v, ARRAY[0.0, 0.5, 1.0]) OVER (PARTITION BY k) FROM wf",
                    "id\tpercentile_disc\n1\t[0.0,2.0,4.0]\n2\t[0.0,2.0,4.0]\n3\t[0.0,2.0,4.0]\n4\t[0.0,2.0,4.0]\n5\t[10.0,10.0,20.0]\n6\t[10.0,10.0,20.0]\n");

            // Subsampling families on a deterministic 4-point straight line.
            execute("""
                    CREATE TABLE line AS (
                        SELECT x id, x::DOUBLE val, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(4)
                    ) TIMESTAMP(ts)
                    """);
            assertBatchExact(verified, WindowLowering.Family.CADENCE,
                    "SELECT id, cadence(2) OVER (ORDER BY ts) FROM line",
                    "id\tcadence\n1\ttrue\n2\tfalse\n3\ttrue\n4\ttrue\n");
            assertBatchExact(verified, WindowLowering.Family.UNIFORM,
                    "SELECT id, uniform(4) OVER (ORDER BY ts) FROM line",
                    "id\tuniform\n1\ttrue\n2\ttrue\n3\ttrue\n4\ttrue\n");
            assertBatchExact(verified, WindowLowering.Family.LTTB,
                    "SELECT id, lttb(ts, val, 2) OVER (ORDER BY ts) FROM line",
                    "id\tlttb\n1\ttrue\n2\tfalse\n3\tfalse\n4\ttrue\n");
            assertBatchExact(verified, WindowLowering.Family.M4,
                    "SELECT id, m4(ts, val, 4) OVER (ORDER BY ts) FROM line",
                    "id\tm4\n1\ttrue\n2\ttrue\n3\ttrue\n4\ttrue\n");
            assertBatchExact(verified, WindowLowering.Family.MINMAX,
                    "SELECT id, minmax(ts, val, 2) OVER (ORDER BY ts) FROM line",
                    "id\tminmax\n1\ttrue\n2\tfalse\n3\tfalse\n4\ttrue\n");
            assertBatchExact(verified, WindowLowering.Family.SDT,
                    "SELECT id, sdt(ts, val, 0.5) OVER (ORDER BY ts) FROM line",
                    "id\tsdt\n1\ttrue\n2\tfalse\n3\tfalse\n4\ttrue\n");

            Assert.assertEquals("every WindowLowering.Family must have exact-value assertions",
                    EnumSet.allOf(WindowLowering.Family.class), verified);
        });
    }

    @Test
    public void testRoutedWindowsRunOnKernels() throws Exception {
        // every routed signature over each column of the types it reads, and over a computed value of them, in a
        // streamed, a stored and an unordered window, executes cleanly and deterministically twice on the batch engine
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
            final int[] expectedCounts = {3_000, 2_250, 0};
            for (String call : subsampled) {
                // a timestamp that ascends in the order of the window: the designated one, also over sorted rows
                for (String window : new String[]{"ORDER BY ts", "ORDER BY id"}) {
                    final String[] queries = {
                            "SELECT id, " + call + " OVER (" + window + ") FROM types",
                            "SELECT id, " + call + " OVER (" + window + ") FROM types WHERE id % 4 <> 1",
                            "SELECT id, " + call + " OVER (" + window + ") FROM types WHERE id < 0"
                    };
                    for (int q = 0; q < queries.length; q++) {
                        assertBatchKernelRunsDeterministically(queries[q], expectedCounts[q], true);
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
                    final String[] queries = {
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types",
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types WHERE id % 4 <> 1",
                            "SELECT id, " + call + " OVER (" + window + frame + ") FROM types WHERE id < 0"
                    };
                    for (int q = 0; q < queries.length; q++) {
                        assertBatchKernelRunsDeterministically(queries[q], expectedCounts[q], false);
                    }
                }
            }
        });
    }

    private static void assertBatchExact(
            EnumSet<WindowLowering.Family> verified,
            WindowLowering.Family family,
            String sql,
            String expected
    ) throws Exception {
        final String actual = printBatchTwice(sql, true);
        TestUtils.assertEquals(family + ": " + sql, expected, actual);
        verified.add(family);
    }

    private static void assertBatchKernelRunsDeterministically(String sql, int expectedRows, boolean expectBooleanOutput) throws Exception {
        final String output = printBatchTwice(sql, true);
        final String[] lines = output.split("\n", -1);
        // Header + expectedRows + trailing empty split after final newline
        Assert.assertEquals("unexpected row count for " + sql, expectedRows + 2, lines.length);
        if (expectBooleanOutput && expectedRows > 0) {
            int kept = 0;
            for (int r = 1; r <= expectedRows; r++) {
                final String[] cols = lines[r].split("\t", -1);
                Assert.assertEquals(sql, 2, cols.length);
                final boolean isTrue = "true".equals(cols[1]);
                Assert.assertTrue(sql + " row " + r + " expected boolean, got " + cols[1], isTrue || "false".equals(cols[1]));
                if (isTrue) {
                    kept++;
                }
            }
            Assert.assertTrue("expected at least one kept row for " + sql, kept > 0);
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
     * The rows of {@code sql} on the batch engine; the compiled factory executes twice, and both executions must
     * return identical rows.
     */
    private static String printBatchTwice(String sql, boolean printTypes) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink first = new StringSink();
            for (int execution = 0; execution < 2; execution++) {
                final StringSink sink = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), sink, printTypes, false);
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
