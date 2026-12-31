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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;

public class BatchGroupMergeTest extends AbstractCairoTest {
    @Test
    public void testMergeAfterRuntimeCapacityChanges() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("create table a as (select (129-x)::int k, 1::int v from long_sequence(128))", context);
            engine.execute("create table b as (select k, 2::int v from a)", context);
            engine.execute("create table g as (select k, v, k::string s from (select * from a union all select * from b))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v) from (select k,v from a union select k,v from b) group by k order by k",
                    "merges partial groups", true);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v),s from g group by k,s", "Partial Group By", false);
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctSymbolDirectArrayAndEdgeCases() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("CREATE TABLE empty_sym (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute(
                    "CREATE TABLE sym_data AS ("
                            + "SELECT x, "
                            + "CASE WHEN x % 7 = 0 THEN NULL::SYMBOL ELSE (x % 5_000)::SYMBOL END s_null, "
                            + "(CASE WHEN x % 50 = 0 THEN x % 60_000 ELSE (x % 1_000) * 60 END)::SYMBOL s_sparse, "
                            + "NULL::SYMBOL s_all_null, "
                            + "(x % 16)::INT g16, "
                            + "(x % 100)::INT g100, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(40_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final HashSet<Integer> distinctNull = new HashSet<>();
            final HashSet<Integer> distinctSparse = new HashSet<>();
            final HashSet<Integer> distinctSparseMod3 = new HashSet<>();
            @SuppressWarnings("unchecked")
            final HashSet<Integer>[] distinctSparseByG16 = new HashSet[16];
            @SuppressWarnings("unchecked")
            final HashSet<Integer>[] distinctNullByG16 = new HashSet[16];
            for (int g = 0; g < 16; g++) {
                distinctSparseByG16[g] = new HashSet<>();
                distinctNullByG16[g] = new HashSet<>();
            }
            @SuppressWarnings("unchecked")
            final HashSet<Integer>[] distinctNullMod2ByG100 = new HashSet[100];
            for (int g = 0; g < 100; g++) {
                distinctNullMod2ByG100[g] = new HashSet<>();
            }
            for (int x = 1; x <= 40_000; x++) {
                final int sSparse = x % 50 == 0 ? x % 60_000 : (x % 1_000) * 60;
                final int g16 = x % 16;
                final int g100 = x % 100;
                distinctSparse.add(sSparse);
                distinctSparseByG16[g16].add(sSparse);
                if (x % 3 == 0) {
                    distinctSparseMod3.add(sSparse);
                }
                if (x % 7 != 0) {
                    final int sNull = x % 5_000;
                    distinctNull.add(sNull);
                    distinctNullByG16[g16].add(sNull);
                    if (x % 2 == 0) {
                        distinctNullMod2ByG100[g100].add(sNull);
                    }
                }
            }

            final StringSink expectedG16 = new StringSink();
            expectedG16.put("g16\tcount_distinct\tcount_distinct1\n");
            for (int g = 0; g < 16; g++) {
                expectedG16.put(g).put('\t')
                        .put(distinctSparseByG16[g].size()).put('\t')
                        .put(distinctNullByG16[g].size()).put('\n');
            }
            final StringSink expectedG100 = new StringSink();
            expectedG100.put("g100\tcount_distinct\n");
            for (int g = 0; g < 100; g++) {
                expectedG100.put(g).put('\t')
                        .put(distinctNullMod2ByG100[g].size()).put('\n');
            }

            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(s), count() FROM empty_sym",
                    "count_distinct\tcount\n0\t0\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(s_all_null), count() FROM sym_data",
                    "count_distinct\tcount\n0\t40000\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(s_null), count_distinct(s_sparse), count() FROM sym_data",
                    "count_distinct\tcount_distinct1\tcount\n"
                            + distinctNull.size() + "\t" + distinctSparse.size() + "\t40000\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(s_sparse) FILTER (WHERE x % 3 = 0), count() FROM sym_data",
                    "count_distinct\tcount\n" + distinctSparseMod3.size() + "\t40000\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct((x % 50_000)::SYMBOL), count() FROM sym_data",
                    "count_distinct\tcount\n40000\t40000\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT g16, count_distinct(s_sparse), count_distinct(s_null) FROM sym_data GROUP BY g16 ORDER BY g16",
                    expectedG16.toString()
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT g100, count_distinct(s_null) FILTER (WHERE x % 2 = 0) FROM sym_data GROUP BY g100 ORDER BY g100",
                    expectedG100.toString()
            );
        }, configuration, LOG));
    }

    @Test
    public void testParallelCountDistinctMergeAcrossTypesAndMorsels() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE cd_types AS ("
                            + "SELECT x, "
                            + "((x * 17) % 25_000)::INT i, "
                            + "((x * 2654435761L) % 30_000) l, "
                            + "CASE WHEN x % 23 = 0 THEN NULL ELSE ('val_' || ((x * 13) % 20_000))::VARCHAR END v, "
                            + "CASE WHEN x % 29 = 0 THEN NULL ELSE ('str_' || ((x * 11) % 20_000))::STRING END st, "
                            + "((x * 19) % 20_000)::SYMBOL sym, "
                            + "rnd_uuid4() u, "
                            + "to_long256(x % 20_000, 0, 0, 0) l256, "
                            + "((x % 1_000)::DOUBLE * 0.125) d, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(50_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final HashSet<Integer> distinctI = new HashSet<>();
            final HashSet<Long> distinctL = new HashSet<>();
            final HashSet<Long> distinctV = new HashSet<>();
            final HashSet<Long> distinctSt = new HashSet<>();
            final HashSet<Long> distinctSym = new HashSet<>();
            final HashSet<Long> distinctL256 = new HashSet<>();
            final HashSet<Long> distinctLFiltered = new HashSet<>();
            final HashSet<Long> distinctSymFiltered = new HashSet<>();
            double sumD = 0.0;
            double sumDFiltered = 0.0;
            for (long x = 1; x <= 50_000; x++) {
                distinctI.add((int) ((x * 17L) % 25_000L));
                final long l = (x * 2654435761L) % 30_000L;
                distinctL.add(l);
                if (x % 23 != 0) {
                    distinctV.add((x * 13L) % 20_000L);
                }
                if (x % 29 != 0) {
                    distinctSt.add((x * 11L) % 20_000L);
                }
                final long sym = (x * 19L) % 20_000L;
                distinctSym.add(sym);
                distinctL256.add(x % 20_000L);
                final double d = (x % 1_000L) * 0.125;
                sumD += d;
                if (x > 100) {
                    distinctLFiltered.add(l);
                    distinctSymFiltered.add(sym);
                    sumDFiltered += d;
                }
            }
            final StringSink sumDSink = new StringSink();
            sumDSink.put(sumD);
            final StringSink sumDFilteredSink = new StringSink();
            sumDFilteredSink.put(sumDFiltered);

            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(i), count_distinct(l), count_distinct(sym), count() FROM cd_types",
                    "count_distinct\tcount_distinct1\tcount_distinct2\tcount\n"
                            + distinctI.size() + "\t" + distinctL.size() + "\t" + distinctSym.size() + "\t50000\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(l), count_distinct(v), count_distinct(st), sum(d) FROM cd_types",
                    "count_distinct\tcount_distinct1\tcount_distinct2\tsum\n"
                            + distinctL.size() + "\t" + distinctV.size() + "\t" + distinctSt.size() + "\t" + sumDSink + "\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(u), count_distinct(l256), sum(d) FROM cd_types",
                    "count_distinct\tcount_distinct1\tsum\n"
                            + "50000\t" + distinctL256.size() + "\t" + sumDSink + "\n"
            );
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count_distinct(a.l), count_distinct(a.sym), sum(a.d) "
                            + "FROM (SELECT l, sym, d FROM cd_types WHERE x > 100) a",
                    "count_distinct\tcount_distinct1\tsum\n"
                            + distinctLFiltered.size() + "\t" + distinctSymFiltered.size() + "\t" + sumDFilteredSink + "\n"
            );
        }, configuration, LOG));
    }

    @Test
    public void testApproxPercentileUnsortedArrayOrderAndEpochNanos() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE hist_t AS ("
                            + "SELECT x, "
                            + "((x * 37) % 100_000)::DOUBLE d, "
                            + "CASE WHEN x % 17 = 0 THEN NULL ELSE 1_700_000_000_000_000_000L + x * 1_000_000L END ns, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(30_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final double[] dSorted = new double[30_000];
            final long[] nsBuf = new long[30_000];
            int nsCount = 0;
            for (int x = 1; x <= 30_000; x++) {
                dSorted[x - 1] = (x * 37L) % 100_000L;
                if (x % 17 != 0) {
                    nsBuf[nsCount++] = 1_700_000_000_000_000_000L + x * 1_000_000L;
                }
            }
            Arrays.sort(dSorted);
            final long[] nsSorted = Arrays.copyOf(nsBuf, nsCount);
            Arrays.sort(nsSorted);

            final double[] dAsc1 = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(d, ARRAY[0.0, 0.5, 0.9, 0.95, 0.99], 3) FROM hist_t"
            );
            final double[] dUnsorted1 = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(d, ARRAY[0.99, 0.95, 0.9, 0.5, 0.0], 3) FROM hist_t"
            );
            Assert.assertArrayEquals(
                    new double[]{dAsc1[4], dAsc1[3], dAsc1[2], dAsc1[1], dAsc1[0]},
                    dUnsorted1,
                    0.0
            );
            assertApproxPercentilesMatchSorted(dSorted, new double[]{0.0, 0.5, 0.9, 0.95, 0.99}, dAsc1);

            final double[] dAsc2 = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(d, ARRAY[0.1, 0.5, 0.95, 0.99], 3) FROM hist_t"
            );
            final double[] dUnsorted2 = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(d, ARRAY[0.5, 0.5, 0.99, 0.1, 0.95], 3) FROM hist_t"
            );
            Assert.assertArrayEquals(
                    new double[]{dAsc2[1], dAsc2[1], dAsc2[3], dAsc2[0], dAsc2[2]},
                    dUnsorted2,
                    0.0
            );
            assertApproxPercentilesMatchSorted(dSorted, new double[]{0.1, 0.5, 0.95, 0.99}, dAsc2);

            final double[] nsAsc = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(ns, ARRAY[0.0, 0.5, 0.95, 0.99], 3) FROM hist_t"
            );
            final double[] nsUnsorted = runApproxPercentileArrayAndReusesCleanly(
                    compiler, context, "SELECT approx_percentile(ns, ARRAY[0.99, 0.5, 0.0, 0.95], 3) FROM hist_t"
            );
            Assert.assertArrayEquals(
                    new double[]{nsAsc[3], nsAsc[1], nsAsc[0], nsAsc[2]},
                    nsUnsorted,
                    0.0
            );
            final double[] nsPs = {0.0, 0.5, 0.95, 0.99};
            for (int i = 0; i < nsPs.length; i++) {
                final double exact = exactQuantile(nsSorted, nsPs[i]);
                Assert.assertEquals(
                        "ns p=" + nsPs[i],
                        exact,
                        nsAsc[i],
                        Math.max(1.0, exact * 0.002)
                );
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountFloatDoubleSpecialsAndFoldFilterConst() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE flt_t ("
                            + "g INT, sel INT, d DOUBLE, d2 DOUBLE, f FLOAT, ts TIMESTAMP"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            engine.execute(
                    "INSERT INTO flt_t "
                            + "SELECT (x % 32)::INT, (x % 10)::INT, "
                            + "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN -0.0 WHEN x % 13 = 2 THEN 1.0/0.0 WHEN x % 13 = 3 THEN -1.0/0.0 ELSE (x % 500) * 0.25 END, "
                            + "((x * 7) % 500) * 0.5, "
                            + "CASE WHEN x % 11 = 0 THEN NULL::FLOAT "
                            + "WHEN x % 11 = 1 THEN (-0.0)::FLOAT "
                            + "WHEN x % 11 = 2 THEN (1.0/0.0)::FLOAT "
                            + "WHEN x % 11 = 3 THEN (-1.0/0.0)::FLOAT "
                            + "ELSE ((x % 500) * 0.25)::FLOAT END, "
                            + "timestamp_sequence(0, 1_000) "
                            + "FROM long_sequence(20_000)",
                    context
            );
            long countFiniteD = 0;
            long countFiniteF = 0;
            final long[] countByG = new long[32];
            final double[] sumDFiltered = new double[32];
            final boolean[] hasDFiltered = new boolean[32];
            final long[] countFFiltered = new long[32];
            final double[] sumCovD = new double[32];
            final double[] sumCovD2 = new double[32];
            final long[] countCov = new long[32];
            for (int x = 1; x <= 20_000; x++) {
                final int g = x % 32;
                final int sel = x % 10;
                // In QuestDB, constant 1.0/0.0 and -1.0/0.0 fold to NULL (NaN).
                final double d = switch (x % 13) {
                    case 0, 2, 3 -> Double.NaN;
                    case 1 -> -0.0;
                    default -> (x % 500) * 0.25;
                };
                final double d2 = ((x * 7L) % 500L) * 0.5;
                final float f = switch (x % 11) {
                    case 0, 2, 3 -> Float.NaN;
                    case 1 -> -0.0f;
                    default -> (float) ((x % 500) * 0.25);
                };
                if (Double.isFinite(d)) {
                    countFiniteD++;
                }
                if (Float.isFinite(f)) {
                    countFiniteF++;
                }
                countByG[g]++;
                if (sel < 5) {
                    if (!Double.isNaN(d)) {
                        sumDFiltered[g] = hasDFiltered[g] ? sumDFiltered[g] + d : d;
                        hasDFiltered[g] = true;
                    }
                    if (Float.isFinite(f)) {
                        countFFiltered[g]++;
                    }
                    if (Double.isFinite(d) && Double.isFinite(d2)) {
                        sumCovD[g] += d;
                        sumCovD2[g] += d2;
                        countCov[g]++;
                    }
                }
            }
            final double[] meanCovD = new double[32];
            final double[] meanCovD2 = new double[32];
            for (int g = 0; g < 32; g++) {
                if (countCov[g] > 0) {
                    meanCovD[g] = sumCovD[g] / countCov[g];
                    meanCovD2[g] = sumCovD2[g] / countCov[g];
                }
            }
            final double[] sumProdCov = new double[32];
            for (int x = 1; x <= 20_000; x++) {
                final int g = x % 32;
                if (x % 10 < 5 && (x % 13) != 0 && (x % 13) != 2 && (x % 13) != 3) {
                    final double d = (x % 13 == 1) ? -0.0 : (x % 500) * 0.25;
                    final double d2 = ((x * 7L) % 500L) * 0.5;
                    sumProdCov[g] += (d - meanCovD[g]) * (d2 - meanCovD2[g]);
                }
            }
            final double[] exactCovar = new double[32];
            for (int g = 0; g < 32; g++) {
                exactCovar[g] = countCov[g] > 0 ? sumProdCov[g] / countCov[g] : Double.NaN;
            }

            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT count(d), count(f), count() FROM flt_t",
                    "count\tcount1\tcount2\n" + countFiniteD + "\t" + countFiniteF + "\t20000\n"
            );

            final StringSink expectedQ2 = new StringSink();
            expectedQ2.put("g\tsum\tcount\tsum1\tcount1\n");
            for (int g = 0; g < 32; g++) {
                expectedQ2.put(g).put('\t');
                expectedQ2.put(countByG[g] * 1.5).put('\t');
                expectedQ2.put(countByG[g]).put('\t');
                if (hasDFiltered[g] && Numbers.isFinite(sumDFiltered[g])) {
                    expectedQ2.put(sumDFiltered[g]);
                } else {
                    expectedQ2.put("null");
                }
                expectedQ2.put('\t').put(countFFiltered[g]).put('\n');
            }
            assertBatchAndReusesCleanly(
                    compiler,
                    context,
                    "SELECT g, sum(1.5), count(1), sum(d) FILTER (WHERE sel < 5), count(f) FILTER (WHERE sel < 5) "
                            + "FROM flt_t GROUP BY g ORDER BY g",
                    expectedQ2.toString()
            );

            context.setQueryEngine(QueryEngine.BATCH);
            final String covarSql = "SELECT g, round(covar_pop(d, d2) FILTER (WHERE sel < 5), 4), covar_pop(d, 2.0) FILTER (WHERE sel < 5) "
                    + "FROM flt_t GROUP BY g ORDER BY g";
            try (RecordCursorFactory factory = compiler.compile(covarSql, context).getRecordCursorFactory()) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals("g", metadata.getColumnName(0));
                Assert.assertEquals("round", metadata.getColumnName(1));
                Assert.assertEquals("covar_pop", metadata.getColumnName(2));
                final double[] firstRunRounded = new double[32];
                for (int run = 0; run < 2; run++) {
                    final MemoryTracker tracker;
                    int rows = 0;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final int g = record.getInt(0);
                            Assert.assertEquals(rows, g);
                            final double actualRounded = record.getDouble(1);
                            final double expectedRounded = Numbers.roundHalfUpPosScale(exactCovar[g], 4);
                            final double scaled = exactCovar[g] * 10_000.0;
                            final double frac = scaled - Math.floor(scaled);
                            final double tol = Math.abs(frac - 0.5) < 1e-9 ? 1e-4 : 0.0;
                            Assert.assertEquals("g=" + g + " run=" + run, expectedRounded, actualRounded, tol);
                            if (run == 0) {
                                firstRunRounded[g] = actualRounded;
                            } else {
                                Assert.assertEquals(firstRunRounded[g], actualRounded, 0.0);
                            }
                            Assert.assertEquals("covar_pop(d, 2.0) g=" + g, 0.0, record.getDouble(2), 0.0);
                            rows++;
                        }
                    }
                    Assert.assertEquals(32, rows);
                    if (tracker != null) {
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        }, configuration, LOG));
    }

    /**
     * The groups of a native table have their texts in its pages, which stay until the cursor closes, whatever happens to
     * the table. Those of a table in Parquet have copies.
     */
    @Test
    public void testTextsOfGroupsOutliveTheScanAndTheTable() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        final int rows = 100_000;
        final int groups = 60_000;
        final int textBytes = 500;
        final String[] changes = {
                "ALTER TABLE t DROP COLUMN v",
                "ALTER TABLE t DROP PARTITION WHERE ts < '1970-01-15'",
                // rows among those of each partition
                "INSERT INTO t SELECT 'other', (x * 1_000_000_000 + 1)::TIMESTAMP FROM long_sequence(" + rows / 100 + ")",
                "DROP TABLE t",
        };
        final HashMap<String, Long> expected = new HashMap<>();
        final String filler = ".".repeat(textBytes);
        for (int x = 1; x <= rows; x++) {
            final String key = x % 1_000 == 0 ? null : (x % groups + filler).substring(0, textBytes);
            expected.merge(key, 1L, Long::sum);
        }
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
            // the tables with a WAL need the engine that owns the registry
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    // one driver finds all groups in one table, and several merge theirs
                    SqlExecutionContextImpl alone = TestUtils.createSqlExecutionCtx(engine, 1);
                    SqlExecutionContextImpl shared = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                engine.getBatchTestHooks().setSmallDataShared(true);
                for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{alone, shared}) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    for (boolean isNative : new boolean[]{true, false}) {
                        for (String change : changes) {
                            engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 1_000 <> 0 THEN rpad((x % " + groups + ")::VARCHAR, " + textBytes + ", '.')::VARCHAR END v, " +
                                    "(x * 20_000_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                            TestUtils.drainWalQueue(engine);
                            if (!isNative) {
                                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                                TestUtils.drainWalQueue(engine);
                            }
                            final String message = change + ", native " + isNative + ", alone " + (context == alone);
                            try (
                                    RecordCursorFactory factory = compiler.compile("SELECT v, count() c FROM t", context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                // the first group comes after the last row of the table
                                Assert.assertTrue(cursor.hasNext());
                                final long used = context.getMemoryTracker().getUsed();
                                final long allTexts = (long) groups * textBytes;
                                // Only mmap scans of native tables pin pages directly; Parquet and explicit I/O copy key texts.
                                final boolean hasMappedPages = isNative && !configuration.getBatchReadMode().isExplicit();
                                Assert.assertEquals(message + ", used " + used, hasMappedPages, used < allTexts / 2);
                                engine.execute(change, context);
                                TestUtils.drainWalQueue(engine);
                                TestUtils.drainPurgeJob(engine);
                                final HashMap<String, Long> actual = new HashMap<>();
                                final Record record = cursor.getRecord();
                                do {
                                    final Utf8Sequence text = record.getVarcharA(0);
                                    Assert.assertNull(message, actual.put(text != null ? text.toString() : null, record.getLong(1)));
                                } while (cursor.hasNext());
                                Assert.assertEquals(message, expected, actual);
                            }
                            engine.execute("DROP TABLE IF EXISTS t", context);
                            TestUtils.drainWalQueue(engine);
                            TestUtils.drainPurgeJob(engine);
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        });
    }

    private static void assertApproxPercentilesMatchSorted(double[] sorted, double[] percentiles, double[] actual) {
        Assert.assertEquals(percentiles.length, actual.length);
        for (int i = 0; i < percentiles.length; i++) {
            final double exact = exactQuantile(sorted, percentiles[i]);
            Assert.assertEquals(
                    "p=" + percentiles[i],
                    exact,
                    actual[i],
                    Math.max(1.0, exact * 0.002)
            );
        }
    }

    private static double exactQuantile(double[] sorted, double p) {
        if (p == 0.0) {
            return sorted[0];
        }
        final int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p * sorted.length) - 1));
        return sorted[idx];
    }

    private static double exactQuantile(long[] sorted, double p) {
        if (p == 0.0) {
            return sorted[0];
        }
        final int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p * sorted.length) - 1));
        return sorted[idx];
    }

    private static double[] runApproxPercentileArrayAndReusesCleanly(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        double[] firstRun = null;
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            Assert.assertEquals("approx_percentile", factory.getMetadata().getColumnName(0));
            for (int run = 0; run < 2; run++) {
                final MemoryTracker tracker;
                double[] values;
                try (RecordCursor cursor = factory.getCursor(context)) {
                    tracker = context.getMemoryTracker();
                    Assert.assertTrue(sql + " (run " + run + ")", cursor.hasNext());
                    final ArrayView arr = cursor.getRecord().getArray(0, arrayType);
                    Assert.assertFalse(arr.isNull());
                    final int len = arr.getDimLen(0);
                    values = new double[len];
                    for (int i = 0; i < len; i++) {
                        values[i] = arr.getDouble(i);
                    }
                    Assert.assertFalse(sql + " (run " + run + ")", cursor.hasNext());
                }
                if (run == 0) {
                    firstRun = values;
                } else {
                    Assert.assertArrayEquals(sql + " (run 1 vs run 0)", firstRun, values, 0.0);
                }
                if (tracker != null) {
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        }
        return firstRun;
    }

    private void assertBatchAndReusesCleanly(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            // Execute twice to verify `renew()` reuse and zero leaked memory on the query tracker.
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                final MemoryTracker tracker;
                try (RecordCursor cursor = factory.getCursor(context)) {
                    tracker = context.getMemoryTracker();
                    final RecordMetadata metadata = factory.getMetadata();
                    CursorPrinter.println(metadata, batchOut);
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        TestUtils.println(record, metadata, batchOut);
                    }
                }
                Assert.assertEquals(sql + " (run " + run + ")", expected, batchOut.toString());
                if (tracker != null) {
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        }
    }

    private static void assertAcrossLimits(
            SqlCompiler compiler,
            SqlExecutionContext context,
            FiberRuntime runtime,
            String sql,
            String planNode,
            boolean isOrdered
    ) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "explain " + sql, plan);
        TestUtils.assertContains(plan, planNode);
        final int maxLive = runtime.getMaxLiveFiberCount();
        final int retained = runtime.getMaxRetainedFiberCount();
        final int budget = runtime.getMountBudget();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int capacity : new int[]{4, 1, 2, 4}) {
                runtime.updateConfiguration(capacity, Math.min(capacity, retained), budget);
                for (int rows : new int[]{1, 128}) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        final BitSet keys = new BitSet();
                        for (int i = 0; i < rows; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final int k = cursor.getRecord().getInt(0);
                            Assert.assertTrue(isOrdered ? k == i + 1 : k > 0 && k <= 128 && !keys.get(k));
                            keys.set(k);
                            Assert.assertEquals(2, cursor.getRecord().getLong(1));
                        }
                        if (rows == 128) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        } finally {
            runtime.updateConfiguration(maxLive, retained, budget);
        }
    }
}
