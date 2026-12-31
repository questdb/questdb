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

import io.questdb.Metrics;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctSymbolGroupByDefaultFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctSymbolGroupByFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.TreeMap;

/**
 * End-to-end SQL regression tests for the Module M11 audit fixes covering FILL(PREV(col)) coalescing,
 * parallel dynamic/filtered SYMBOL aggregates, constant geomean(+Infinity), unfolded constant histogram
 * precision, SIMD bitwise/extreme/geomean kernels, and SampleByBuckets memory tracking.
 */
public class BatchM11AuditFixesTest extends AbstractCairoTest {

    @Test
    public void testApproxCountDistinctSymbolReadBound() {
        Assert.assertEquals(
                FunctionFactory.SymbolRead.KEY,
                new ApproxCountDistinctSymbolGroupByDefaultFunctionFactory().getSymbolReadBound(null)
        );
        Assert.assertEquals(
                FunctionFactory.SymbolRead.KEY,
                new ApproxCountDistinctSymbolGroupByFunctionFactory().getSymbolReadBound(null)
        );
    }

    @Test
    public void testApproxPercentileAndMedianWithUnfoldedConstantPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 5)::INT k,
                            (x * 1.25)::DOUBLE d,
                            (x * 7)::LONG l
                        FROM long_sequence(500)
                    )
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT approx_percentile(d, 0.5, 1 + 2) FROM t",
                        "SELECT approx_percentile(d, 0.5, 3) FROM t"
                );
                assertSingleDoubleApprox(compiler, sqlExecutionContext, "SELECT approx_percentile(d, 0.5, 1 + 2) FROM t", 250 * 1.25);

                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT approx_percentile(l, 0.9, 2 + 1) FROM t",
                        "SELECT approx_percentile(l, 0.9, 3) FROM t"
                );
                assertSingleDoubleApprox(compiler, sqlExecutionContext, "SELECT approx_percentile(l, 0.9, 2 + 1) FROM t", 450 * 7.0);

                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, approx_percentile(d, 0.5, 1 + 2) p FROM t ORDER BY k",
                        "SELECT k, approx_percentile(d, 0.5, 3) p FROM t ORDER BY k"
                );
                assertKeyedDoubleApprox(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, approx_percentile(d, 0.5, 1 + 2) p FROM t ORDER BY k",
                        new double[]{250 * 1.25, 246 * 1.25, 247 * 1.25, 248 * 1.25, 249 * 1.25}
                );

                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT approx_median(d, 1 + 2) FROM t",
                        "SELECT approx_median(d, 3) FROM t"
                );
                assertSingleDoubleApprox(compiler, sqlExecutionContext, "SELECT approx_median(d, 1 + 2) FROM t", 250 * 1.25);

                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, approx_median(l, 4 - 1) m FROM t ORDER BY k",
                        "SELECT k, approx_median(l, 3) m FROM t ORDER BY k"
                );
                assertKeyedDoubleApprox(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, approx_median(l, 4 - 1) m FROM t ORDER BY k",
                        new double[]{250 * 7.0, 246 * 7.0, 247 * 7.0, 248 * 7.0, 249 * 7.0}
                );

                assertBatchUnfoldedMatchesFolded(
                        compiler,
                        sqlExecutionContext,
                        "SELECT approx_percentile(d, ARRAY[0.25, 0.5, 0.75], 1 + 2) FROM t",
                        "SELECT approx_percentile(d, ARRAY[0.25, 0.5, 0.75], 3) FROM t"
                );
                assertSingleArrayApprox(
                        compiler,
                        sqlExecutionContext,
                        "SELECT approx_percentile(d, ARRAY[0.25, 0.5, 0.75], 1 + 2) FROM t",
                        new double[]{125 * 1.25, 250 * 1.25, 375 * 1.25}
                );
            }
        });
    }

    @Test
    public void testBitwiseShortExtremeAndGeomeanSimdParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 4)::INT k,
                            ((x * 37) % 127)::BYTE b,
                            CASE
                                WHEN x = 1 THEN -32768::SHORT
                                WHEN x = 2 THEN 32767::SHORT
                                ELSE ((x * 193) % 30_000)::SHORT
                            END s,
                            CASE
                                WHEN x % 7 = 0 THEN NULL::INT
                                WHEN x % 7 = 1 THEN -1
                                WHEN x % 7 = 2 THEN -2_147_483_647
                                ELSE (x * 97)::INT
                            END i,
                            CASE
                                WHEN x % 7 = 0 THEN NULL::LONG
                                WHEN x % 7 = 1 THEN -1L
                                ELSE (x * 1_000_003L)
                            END l,
                            CASE
                                WHEN x % 11 = 0 THEN NULL::DOUBLE
                                ELSE 1.0 + (x % 17) * 0.25
                            END d
                        FROM long_sequence(600)
                    )
                    """);
            final class Acc {
                byte bAnd = -1;
                byte bOr = 0;
                byte bXor = 0;
                short sAnd = -1;
                short sOr = 0;
                short sXor = 0;
                short sMin = Short.MAX_VALUE;
                short sMax = Short.MIN_VALUE;
                int iAnd = -1;
                int iOr = 0;
                int iXor = 0;
                long lAnd = -1L;
                long lOr = 0L;
                long lXor = 0L;
                double sumLn = 0.0;
                int dCount = 0;

                void add(byte b, short s, Integer i, Long l, Double d) {
                    bAnd &= b;
                    bOr |= b;
                    bXor ^= b;
                    sAnd &= s;
                    sOr |= s;
                    sXor ^= s;
                    if (s < sMin) {
                        sMin = s;
                    }
                    if (s > sMax) {
                        sMax = s;
                    }
                    if (i != null) {
                        iAnd &= i;
                        iOr |= i;
                        iXor ^= i;
                    }
                    if (l != null) {
                        lAnd &= l;
                        lOr |= l;
                        lXor ^= l;
                    }
                    if (d != null) {
                        sumLn += Math.log(d);
                        dCount++;
                    }
                }

                double geomean() {
                    return dCount == 0 ? Double.NaN : Math.exp(sumLn / dCount);
                }
            }

            final Acc all = new Acc();
            final Acc[] byK = {new Acc(), new Acc(), new Acc(), new Acc()};
            final Acc lim1 = new Acc();
            final Acc lim7 = new Acc();
            final Acc lim17 = new Acc();
            for (int x = 1; x <= 600; x++) {
                final int k = x % 4;
                final byte b = (byte) ((x * 37) % 127);
                final short s = x == 1 ? Short.MIN_VALUE : (x == 2 ? Short.MAX_VALUE : (short) ((x * 193) % 30_000));
                final Integer i = switch (x % 7) {
                    case 0 -> null;
                    case 1 -> -1;
                    case 2 -> -2_147_483_647;
                    default -> x * 97;
                };
                final Long l = switch (x % 7) {
                    case 0 -> null;
                    case 1 -> -1L;
                    default -> x * 1_000_003L;
                };
                final Double d = x % 11 == 0 ? null : 1.0 + (x % 17) * 0.25;
                all.add(b, s, i, l, d);
                byK[k].add(b, s, i, l, d);
                if (x <= 1) {
                    lim1.add(b, s, i, l, d);
                }
                if (x <= 7) {
                    lim7.add(b, s, i, l, d);
                }
                if (x <= 17) {
                    lim17.add(b, s, i, l, d);
                }
            }

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatch(
                        compiler,
                        sqlExecutionContext,
                        "SELECT bit_and(b), bit_or(b), bit_xor(b), bit_and(s), bit_or(s), bit_xor(s), min(s), max(s) FROM t",
                        "bit_and\tbit_or\tbit_xor\tbit_and1\tbit_or1\tbit_xor1\tmin\tmax\n"
                                + all.bAnd + "\t" + all.bOr + "\t" + all.bXor + "\t"
                                + all.sAnd + "\t" + all.sOr + "\t" + all.sXor + "\t"
                                + all.sMin + "\t" + all.sMax + "\n"
                );

                assertBatchCursor(
                        compiler,
                        sqlExecutionContext,
                        "SELECT bit_and(i), bit_or(i), bit_xor(i), bit_and(l), bit_or(l), bit_xor(l), geomean(d) FROM t",
                        (cursor, metadata) -> {
                            Assert.assertTrue(cursor.hasNext());
                            final Record r = cursor.getRecord();
                            Assert.assertEquals(all.iAnd, r.getInt(0));
                            Assert.assertEquals(all.iOr, r.getInt(1));
                            Assert.assertEquals(all.iXor, r.getInt(2));
                            Assert.assertEquals(all.lAnd, r.getLong(3));
                            Assert.assertEquals(all.lOr, r.getLong(4));
                            Assert.assertEquals(all.lXor, r.getLong(5));
                            Assert.assertEquals(all.geomean(), r.getDouble(6), 1e-12);
                            Assert.assertFalse(cursor.hasNext());
                        }
                );

                assertBatchCursor(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, bit_and(b), bit_or(b), bit_xor(b), bit_and(s), bit_or(s), bit_xor(s), min(s), max(s), bit_and(i), bit_or(i), bit_xor(i), bit_and(l), bit_or(l), bit_xor(l), geomean(d) FROM t ORDER BY k",
                        (cursor, metadata) -> {
                            for (int k = 0; k < 4; k++) {
                                Assert.assertTrue(cursor.hasNext());
                                final Record r = cursor.getRecord();
                                Assert.assertEquals(k, r.getInt(0));
                                Assert.assertEquals(byK[k].bAnd, r.getByte(1));
                                Assert.assertEquals(byK[k].bOr, r.getByte(2));
                                Assert.assertEquals(byK[k].bXor, r.getByte(3));
                                Assert.assertEquals(byK[k].sAnd, r.getShort(4));
                                Assert.assertEquals(byK[k].sOr, r.getShort(5));
                                Assert.assertEquals(byK[k].sXor, r.getShort(6));
                                Assert.assertEquals(byK[k].sMin, r.getInt(7));
                                Assert.assertEquals(byK[k].sMax, r.getInt(8));
                                Assert.assertEquals(byK[k].iAnd, r.getInt(9));
                                Assert.assertEquals(byK[k].iOr, r.getInt(10));
                                Assert.assertEquals(byK[k].iXor, r.getInt(11));
                                Assert.assertEquals(byK[k].lAnd, r.getLong(12));
                                Assert.assertEquals(byK[k].lOr, r.getLong(13));
                                Assert.assertEquals(byK[k].lXor, r.getLong(14));
                                Assert.assertEquals(byK[k].geomean(), r.getDouble(15), 1e-12);
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                );

                assertSingleDoubleExact(compiler, sqlExecutionContext, "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 1)", lim1.geomean(), 1e-12);
                assertSingleDoubleExact(compiler, sqlExecutionContext, "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 7)", lim7.geomean(), 1e-12);
                assertSingleDoubleExact(compiler, sqlExecutionContext, "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 17)", lim17.geomean(), 1e-12);
            }
        });
    }

    @Test
    public void testFillPrevOfCoalescedColumns() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("m11-fill", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        k SYMBOL,
                        a LONG,
                        b LONG,
                        c LONG,
                        d LONG,
                        v VARCHAR,
                        s STRING
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x', 10, 100, 1_000, 10_000, 'va0', 'sa0'),
                        ('2024-01-01T00:05:00.000000Z', 'y', 20, 200, 2_000, 20_000, 'vb0', 'sb0'),
                        ('2024-01-01T03:00:00.000000Z', 'x', 30, 300, 3_000, 30_000, 'va3', 'sa3'),
                        ('2024-01-01T03:05:00.000000Z', 'y', 40, 400, 4_000, 40_000, 'vb3', 'sb3'),
                        ('2024-01-01T06:00:00.000000Z', 'x', 50, 500, 5_000, 50_000, 'va6', 'sa6')
                    """, context);

            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                assertBatch(
                        compiler,
                        context,
                        "SELECT ts, sum(a) a, sum(b) b, sum(c) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL)",
                        """
                                ts\ta\tb\tc\td
                                2024-01-01T00:00:00.000000Z\t30\t300\t3000\t30000
                                2024-01-01T01:00:00.000000Z\t30\t30\t30\tnull
                                2024-01-01T02:00:00.000000Z\t30\t30\t30\tnull
                                2024-01-01T03:00:00.000000Z\t70\t700\t7000\t70000
                                2024-01-01T04:00:00.000000Z\t70\t70\t70\tnull
                                2024-01-01T05:00:00.000000Z\t70\t70\t70\tnull
                                2024-01-01T06:00:00.000000Z\t50\t500\t5000\t50000
                                """
                );
                assertBatch(
                        compiler,
                        context,
                        "SELECT ts, k, sum(a) a, sum(b) b, sum(c) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL) ORDER BY ts, k",
                        """
                                ts\tk\ta\tb\tc\td
                                2024-01-01T00:00:00.000000Z\tx\t10\t100\t1000\t10000
                                2024-01-01T00:00:00.000000Z\ty\t20\t200\t2000\t20000
                                2024-01-01T01:00:00.000000Z\tx\t10\t10\t10\tnull
                                2024-01-01T01:00:00.000000Z\ty\t20\t20\t20\tnull
                                2024-01-01T02:00:00.000000Z\tx\t10\t10\t10\tnull
                                2024-01-01T02:00:00.000000Z\ty\t20\t20\t20\tnull
                                2024-01-01T03:00:00.000000Z\tx\t30\t300\t3000\t30000
                                2024-01-01T03:00:00.000000Z\ty\t40\t400\t4000\t40000
                                2024-01-01T04:00:00.000000Z\tx\t30\t30\t30\tnull
                                2024-01-01T04:00:00.000000Z\ty\t40\t40\t40\tnull
                                2024-01-01T05:00:00.000000Z\tx\t30\t30\t30\tnull
                                2024-01-01T05:00:00.000000Z\ty\t40\t40\t40\tnull
                                2024-01-01T06:00:00.000000Z\tx\t50\t500\t5000\t50000
                                2024-01-01T06:00:00.000000Z\ty\t40\t40\t40\tnull
                                """
                );
                assertBatch(
                        compiler,
                        context,
                        "SELECT ts, first(v) a, first(v) b, first(v) c, first(s) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL)",
                        """
                                ts\ta\tb\tc\td
                                2024-01-01T00:00:00.000000Z\tva0\tva0\tva0\tsa0
                                2024-01-01T01:00:00.000000Z\tva0\tva0\tva0\t
                                2024-01-01T02:00:00.000000Z\tva0\tva0\tva0\t
                                2024-01-01T03:00:00.000000Z\tva3\tva3\tva3\tsa3
                                2024-01-01T04:00:00.000000Z\tva3\tva3\tva3\t
                                2024-01-01T05:00:00.000000Z\tva3\tva3\tva3\t
                                2024-01-01T06:00:00.000000Z\tva6\tva6\tva6\tsa6
                                """
                );
                assertBatch(
                        compiler,
                        context,
                        "SELECT ts, k, first(v) a, first(v) b, first(v) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL) ORDER BY ts, k",
                        """
                                ts\tk\ta\tb\tc\td
                                2024-01-01T00:00:00.000000Z\tx\tva0\tva0\tva0\t10000
                                2024-01-01T00:00:00.000000Z\ty\tvb0\tvb0\tvb0\t20000
                                2024-01-01T01:00:00.000000Z\tx\tva0\tva0\tva0\tnull
                                2024-01-01T01:00:00.000000Z\ty\tvb0\tvb0\tvb0\tnull
                                2024-01-01T02:00:00.000000Z\tx\tva0\tva0\tva0\tnull
                                2024-01-01T02:00:00.000000Z\ty\tvb0\tvb0\tvb0\tnull
                                2024-01-01T03:00:00.000000Z\tx\tva3\tva3\tva3\t30000
                                2024-01-01T03:00:00.000000Z\ty\tvb3\tvb3\tvb3\t40000
                                2024-01-01T04:00:00.000000Z\tx\tva3\tva3\tva3\tnull
                                2024-01-01T04:00:00.000000Z\ty\tvb3\tvb3\tvb3\tnull
                                2024-01-01T05:00:00.000000Z\tx\tva3\tva3\tva3\tnull
                                2024-01-01T05:00:00.000000Z\ty\tvb3\tvb3\tvb3\tnull
                                2024-01-01T06:00:00.000000Z\tx\tva6\tva6\tva6\t50000
                                2024-01-01T06:00:00.000000Z\ty\tvb3\tvb3\tvb3\tnull
                                """
                );
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testGeomeanConstantInfinityMatchesRuntime() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 3)::INT k,
                            CASE
                                WHEN x % 3 = 0 THEN 1.0 / 0.0
                                WHEN x % 3 = 1 THEN -1.0 / 0.0
                                ELSE 4.0
                            END d
                        FROM long_sequence(30)
                    )
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatch(compiler, sqlExecutionContext, "SELECT geomean(1.0 / 0.0) FROM t", "geomean\nnull\n");
                assertBatch(compiler, sqlExecutionContext, "SELECT geomean(-1.0 / 0.0) FROM t", "geomean\nnull\n");
                assertBatch(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, geomean(1.0 / 0.0) g FROM t ORDER BY k",
                        "k\tg\n0\tnull\n1\tnull\n2\tnull\n"
                );
                assertBatchCursor(
                        compiler,
                        sqlExecutionContext,
                        "SELECT k, geomean(d) g FROM t ORDER BY k",
                        (cursor, metadata) -> {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(0, cursor.getRecord().getInt(0));
                            Assert.assertTrue(Double.isNaN(cursor.getRecord().getDouble(1)));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getInt(0));
                            Assert.assertTrue(Double.isNaN(cursor.getRecord().getDouble(1)));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, cursor.getRecord().getInt(0));
                            Assert.assertEquals(4.0, cursor.getRecord().getDouble(1), 1e-12);
                            Assert.assertFalse(cursor.hasNext());
                        }
                );
            }
        });
    }

    @Test
    public void testParallelDynamicAndFilteredSymbolAggregates() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("m11-sym", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        k INT,
                        id INT,
                        y SYMBOL CAPACITY 256,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("INSERT INTO t SELECT "
                        + "('2024-01-0" + day + "'::TIMESTAMP + x * 1_000L)::TIMESTAMP, "
                        + "(x % 7)::INT, "
                        + "((x + " + (day * 1_000) + "))::INT, "
                        + "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 4 = 0 THEN 'top_y_' || (x % 7) ELSE 'sym_' || ((x + " + day + ") % 41) END, "
                        + "CASE WHEN x % 11 = 0 THEN NULL WHEN x % 4 = 0 THEN 'top_v_' || (x % 7) ELSE 'val_' || ((x + " + (day * 3) + ") % 53) END "
                        + "FROM long_sequence(1_500)", context);
            }

            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] yMod2 = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] yMod3 = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashMap<String, Integer>[] yMod2Freq = new LinkedHashMap[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] vAll = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashMap<String, Integer>[] vAllFreq = new LinkedHashMap[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] vMod2 = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashMap<String, Integer>[] vMod2Freq = new LinkedHashMap[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] vMod3 = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] vConcatSMod3 = new LinkedHashSet[7];
            @SuppressWarnings("unchecked")
            final LinkedHashSet<String>[] vConcatXMod5 = new LinkedHashSet[7];
            for (int k = 0; k < 7; k++) {
                yMod2[k] = new LinkedHashSet<>();
                yMod3[k] = new LinkedHashSet<>();
                yMod2Freq[k] = new LinkedHashMap<>();
                vAll[k] = new LinkedHashSet<>();
                vAllFreq[k] = new LinkedHashMap<>();
                vMod2[k] = new LinkedHashSet<>();
                vMod2Freq[k] = new LinkedHashMap<>();
                vMod3[k] = new LinkedHashSet<>();
                vConcatSMod3[k] = new LinkedHashSet<>();
                vConcatXMod5[k] = new LinkedHashSet<>();
            }
            for (int day = 1; day <= 4; day++) {
                for (int x = 1; x <= 1_500; x++) {
                    final int k = x % 7;
                    final int id = x + day * 1_000;
                    final String y = x % 13 == 0 ? null : (x % 4 == 0 ? "top_y_" + k : "sym_" + ((x + day) % 41));
                    final String v = x % 11 == 0 ? null : (x % 4 == 0 ? "top_v_" + k : "val_" + ((x + day * 3) % 53));
                    if (y != null) {
                        if (id % 2 == 0) {
                            yMod2[k].add(y);
                            yMod2Freq[k].merge(y, 1, Integer::sum);
                        }
                        if (id % 3 == 0) {
                            yMod3[k].add(y);
                        }
                    }
                    if (v != null) {
                        vAll[k].add(v);
                        vAllFreq[k].merge(v, 1, Integer::sum);
                        if (id % 2 == 0) {
                            vMod2[k].add(v);
                            vMod2Freq[k].merge(v, 1, Integer::sum);
                        }
                        if (id % 3 == 0) {
                            vMod3[k].add(v);
                        }
                    }
                    if (id % 3 == 0) {
                        vConcatSMod3[k].add((v == null ? "" : v) + "_s");
                    }
                    if (id % 5 == 0) {
                        vConcatXMod5[k].add((v == null ? "" : v) + "_x");
                    }
                }
            }

            final String expectedYCdMod2 = formatKeyedCounts("c", yMod2);
            final String expectedYSdaMod3 = formatKeyedStrings("s", yMod3);
            final String expectedYModeMod2 = formatKeyedModes("m", yMod2Freq);
            final String expectedVCdAll = formatKeyedCounts("c", vAll);
            final String expectedVCdMod2 = formatKeyedCounts("c", vMod2);
            final String expectedVConcatSCdMod3 = formatKeyedCounts("c", vConcatSMod3);
            final String expectedVSdaAll = formatKeyedStrings("s", vAll);
            final String expectedVSdaMod3 = formatKeyedStrings("s", vMod3);
            final String expectedVConcatXSdaMod5 = formatKeyedStrings("s", vConcatXMod5);
            final String expectedVModeAll = formatKeyedModes("m", vAllFreq);
            final String expectedVModeMod2 = formatKeyedModes("m", vMod2Freq);

            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Static and cast-static SYMBOL with FILTER
                assertBatch(compiler, context, "SELECT k, count_distinct(y) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", expectedYCdMod2);
                assertBatch(compiler, context, "SELECT k, count_distinct(y::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", expectedYCdMod2);

                final long[] approxYMod2 = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(y) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", 7);
                final long[] approxYCastMod2 = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(y::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", 7);
                Assert.assertArrayEquals(approxYMod2, approxYCastMod2);
                assertApproxCountsWithinTolerance(yMod2, approxYMod2);

                assertBatch(compiler, context, "SELECT k, string_distinct_agg(y, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k", expectedYSdaMod3);
                assertBatch(compiler, context, "SELECT k, string_distinct_agg(y::SYMBOL, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k", expectedYSdaMod3);
                assertBatch(compiler, context, "SELECT k, mode(y) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k", expectedYModeMod2);
                assertBatch(compiler, context, "SELECT k, mode(y::SYMBOL) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k", expectedYModeMod2);

                // Dynamic SYMBOL (v::SYMBOL and computed concat::SYMBOL) with and without FILTER
                assertBatch(compiler, context, "SELECT k, count_distinct(v::SYMBOL) c FROM t ORDER BY k", expectedVCdAll);
                assertBatch(compiler, context, "SELECT k, count_distinct(v::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", expectedVCdMod2);
                assertBatch(compiler, context, "SELECT k, count_distinct(concat(v, '_s')::SYMBOL) FILTER (WHERE id % 3 = 0) c FROM t ORDER BY k", expectedVConcatSCdMod3);
                assertBatch(compiler, context, "SELECT k, count_distinct(s) FILTER (WHERE id % 2 = 0) c FROM (SELECT k, id, v::SYMBOL s FROM t) ORDER BY k", expectedVCdMod2);

                final long[] approxVAll = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(v::SYMBOL) c FROM t ORDER BY k", 7);
                final long[] approxVSubquery = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(s) c FROM (SELECT k, v::SYMBOL s FROM t) ORDER BY k", 7);
                Assert.assertArrayEquals(approxVAll, approxVSubquery);
                assertApproxCountsWithinTolerance(vAll, approxVAll);

                final long[] approxVPrec12 = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(v::SYMBOL, 12) c FROM t ORDER BY k", 7);
                assertApproxCountsWithinTolerance(vAll, approxVPrec12);

                final long[] approxVMod2 = runKeyedLongs(compiler, context, "SELECT k, approx_count_distinct(v::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k", 7);
                assertApproxCountsWithinTolerance(vMod2, approxVMod2);

                assertBatch(compiler, context, "SELECT k, string_distinct_agg(v::SYMBOL, ',') s FROM t ORDER BY k", expectedVSdaAll);
                assertBatch(compiler, context, "SELECT k, string_distinct_agg(v::SYMBOL, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k", expectedVSdaMod3);
                assertBatch(compiler, context, "SELECT k, string_distinct_agg(concat(v, '_x')::SYMBOL, ',') FILTER (WHERE id % 5 = 0) s FROM t ORDER BY k", expectedVConcatXSdaMod5);
                assertBatch(compiler, context, "SELECT k, mode(v::SYMBOL) m FROM t ORDER BY k", expectedVModeAll);
                assertBatch(compiler, context, "SELECT k, mode(v::SYMBOL) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k", expectedVModeMod2);
                assertBatch(compiler, context, "SELECT k, mode(s) FILTER (WHERE id % 2 = 0) m FROM (SELECT k, id, v::SYMBOL s FROM t) ORDER BY k", expectedVModeMod2);

                // For tied computed SYMBOL values, mode() deterministically breaks ties by first row across parallel drivers.
                engine.execute("""
                        CREATE TABLE t_ties (
                            ts TIMESTAMP,
                            k INT,
                            v VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                for (int day = 1; day <= 4; day++) {
                    engine.execute("INSERT INTO t_ties SELECT "
                            + "('2024-01-0" + day + "'::TIMESTAMP + x * 1_000L)::TIMESTAMP, "
                            + "(x % 3)::INT, "
                            + "CASE WHEN x % 2 = 0 THEN 'first_' || (x % 3) ELSE 'second_' || (x % 3) END "
                            + "FROM long_sequence(600)", context);
                }
                final QueryEngine prev = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT k, mode(v::SYMBOL) m FROM t_ties ORDER BY k", context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int pass = 0; pass < 3; pass++) {
                        actual.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                        TestUtils.assertEquals(
                                "k\tm\n0\tsecond_0\n1\tsecond_1\n2\tfirst_2\n",
                                actual
                        );
                    }
                } finally {
                    context.setQueryEngine(prev);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSampleByBucketsMemoryTrackingAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_sb (
                        ts TIMESTAMP,
                        k INT,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_sb
                    SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, (x % 5)::INT, x
                    FROM long_sequence(2_000)
                    """);
            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long oneHour = 3_600_000_000L;
            final long halfHour = 1_800_000_000L;
            final long firstTs = baseTs + 60_000_000L;
            final TreeMap<Long, Long> cal1h = new TreeMap<>();
            final TreeMap<Long, long[]> firstObs1h = new TreeMap<>();
            final TreeMap<Long, Long> cal30m = new TreeMap<>();
            for (long x = 1; x <= 2_000; x++) {
                final long ts = baseTs + x * 60_000_000L;
                final int k = (int) (x % 5);
                cal1h.merge((ts / oneHour) * oneHour, x, Long::sum);
                final long foBucket = firstTs + ((ts - firstTs) / oneHour) * oneHour;
                firstObs1h.computeIfAbsent(foBucket, b -> new long[5])[k] += x;
                cal30m.merge((ts / halfHour) * halfHour, x, Long::sum);
            }

            final StringSink expectedCal1h = new StringSink();
            expectedCal1h.put("ts\ts\n");
            for (Map.Entry<Long, Long> e : cal1h.entrySet()) {
                MicrosFormatUtils.appendDateTimeUSec(expectedCal1h, e.getKey());
                expectedCal1h.put('\t').put(e.getValue()).put('\n');
            }

            final StringSink expectedFirstObs = new StringSink();
            expectedFirstObs.put("ts\tk\ts\n");
            for (Map.Entry<Long, long[]> e : firstObs1h.entrySet()) {
                for (int k = 0; k < 5; k++) {
                    MicrosFormatUtils.appendDateTimeUSec(expectedFirstObs, e.getKey());
                    expectedFirstObs.put('\t').put(k).put('\t').put(e.getValue()[k]).put('\n');
                }
            }

            final StringSink expectedCal30m = new StringSink();
            expectedCal30m.put("ts\ts\n");
            for (Map.Entry<Long, Long> e : cal30m.entrySet()) {
                MicrosFormatUtils.appendDateTimeUSec(expectedCal30m, e.getKey());
                expectedCal30m.put('\t').put(e.getValue()).put('\n');
            }

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatch(
                        compiler,
                        sqlExecutionContext,
                        "SELECT ts, sum(v) s FROM t_sb SAMPLE BY 1h ALIGN TO CALENDAR",
                        expectedCal1h.toString()
                );
                assertBatch(
                        compiler,
                        sqlExecutionContext,
                        "SELECT ts, k, sum(v) s FROM t_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        expectedFirstObs.toString()
                );
                assertBatch(
                        compiler,
                        sqlExecutionContext,
                        "SELECT ts, sum(v) s FROM t_sb SAMPLE BY 30m FILL(PREV) ALIGN TO CALENDAR",
                        expectedCal30m.toString()
                );
            }
        });
    }

    @FunctionalInterface
    private interface CursorCheck {
        void check(RecordCursor cursor, RecordMetadata metadata);
    }

    private static void assertApproxCountsWithinTolerance(LinkedHashSet<String>[] exactSets, long[] actual) {
        Assert.assertEquals(exactSets.length, actual.length);
        for (int k = 0; k < exactSets.length; k++) {
            final long exact = exactSets[k].size();
            final long tol = Math.max(4, (long) Math.ceil(exact * 0.10));
            Assert.assertTrue(
                    "k=" + k + " exact=" + exact + " actual=" + actual[k] + " tol=" + tol,
                    Math.abs(actual[k] - exact) <= tol
            );
        }
    }

    private static void assertBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink actual = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals("pass=" + pass + " sql=" + sql, expected, actual);
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertBatchCursor(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CursorCheck check
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink firstPass = new StringSink();
            final StringSink secondPass = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        check.check(cursor, factory.getMetadata());
                    }
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), pass == 0 ? firstPass : secondPass);
                    }
                }
            }
            TestUtils.assertEquals("pass 1 vs pass 0: " + sql, firstPass, secondPass);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertBatchUnfoldedMatchesFolded(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String unfoldedSql,
            String foldedSql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink foldedOut = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(foldedSql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), foldedOut);
                }
            }
            final StringSink actual = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(unfoldedSql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals("pass=" + pass + " sql=" + unfoldedSql, foldedOut, actual);
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertKeyedDoubleApprox(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            double[] exactByK
    ) throws Exception {
        assertBatchCursor(compiler, context, sql, (cursor, metadata) -> {
            for (int k = 0; k < exactByK.length; k++) {
                Assert.assertTrue(sql + " k=" + k, cursor.hasNext());
                Assert.assertEquals(k, cursor.getRecord().getInt(0));
                final double exact = exactByK[k];
                Assert.assertEquals(sql + " k=" + k, exact, cursor.getRecord().getDouble(1), Math.max(1.0, exact * 0.002));
            }
            Assert.assertFalse(sql, cursor.hasNext());
        });
    }

    private static void assertSingleArrayApprox(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            double[] exactValues
    ) throws Exception {
        final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        assertBatchCursor(compiler, context, sql, (cursor, metadata) -> {
            Assert.assertTrue(sql, cursor.hasNext());
            final ArrayView arr = cursor.getRecord().getArray(0, arrayType);
            Assert.assertFalse(arr.isNull());
            Assert.assertEquals(exactValues.length, arr.getDimLen(0));
            for (int i = 0; i < exactValues.length; i++) {
                final double exact = exactValues[i];
                Assert.assertEquals(sql + " i=" + i, exact, arr.getDouble(i), Math.max(1.0, exact * 0.002));
            }
            Assert.assertFalse(sql, cursor.hasNext());
        });
    }

    private static void assertSingleDoubleApprox(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            double exact
    ) throws Exception {
        assertSingleDoubleExact(compiler, context, sql, exact, Math.max(1.0, exact * 0.002));
    }

    private static void assertSingleDoubleExact(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            double expected,
            double delta
    ) throws Exception {
        assertBatchCursor(compiler, context, sql, (cursor, metadata) -> {
            Assert.assertTrue(sql, cursor.hasNext());
            Assert.assertEquals(sql, expected, cursor.getRecord().getDouble(0), delta);
            Assert.assertFalse(sql, cursor.hasNext());
        });
    }

    private static String formatKeyedCounts(String colName, LinkedHashSet<String>[] sets) {
        final StringSink sink = new StringSink();
        sink.put("k\t").put(colName).put('\n');
        for (int k = 0; k < sets.length; k++) {
            sink.put(k).put('\t').put(sets[k].size()).put('\n');
        }
        return sink.toString();
    }

    private static String formatKeyedModes(String colName, LinkedHashMap<String, Integer>[] freqs) {
        final StringSink sink = new StringSink();
        sink.put("k\t").put(colName).put('\n');
        for (int k = 0; k < freqs.length; k++) {
            String best = null;
            int bestCount = -1;
            for (Map.Entry<String, Integer> e : freqs[k].entrySet()) {
                if (e.getValue() > bestCount) {
                    bestCount = e.getValue();
                    best = e.getKey();
                }
            }
            sink.put(k).put('\t');
            if (best != null) {
                sink.put(best);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatKeyedStrings(String colName, LinkedHashSet<String>[] sets) {
        final StringSink sink = new StringSink();
        sink.put("k\t").put(colName).put('\n');
        for (int k = 0; k < sets.length; k++) {
            sink.put(k).put('\t').put(String.join(",", sets[k])).put('\n');
        }
        return sink.toString();
    }

    private static long[] runKeyedLongs(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int expectedRows
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            long[] firstPass = null;
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    final long[] values = new long[expectedRows];
                    int row = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            Assert.assertEquals(row, record.getInt(0));
                            values[row++] = record.getLong(1);
                        }
                    }
                    Assert.assertEquals(expectedRows, row);
                    if (pass == 0) {
                        firstPass = values;
                    } else {
                        Assert.assertArrayEquals("pass 1 vs pass 0: " + sql, firstPass, values);
                    }
                }
            }
            return firstPass;
        } finally {
            context.setQueryEngine(prev);
        }
    }
}
