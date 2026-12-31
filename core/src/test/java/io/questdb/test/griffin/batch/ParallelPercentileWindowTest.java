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
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * End-to-end SQL parity, edge-case, and OOM tests for Pillar 1 (parallel single-large-partition
 * percentile selection and parallel spanning WholePartition) and Pillar 2 (SIMD RANGE bounds,
 * explicit RANGE direction / NULLS handling, and IGNORE NULLS 3-level bitset + Byte-LUT).
 */
public class ParallelPercentileWindowTest extends AbstractCairoTest {

    @Test
    public void testRangeDirectionNullsAndIgnoreNullsPillar2AndC7() throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = workers == 1 ? null : new TestWorkerPool("pillar2-window-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute("DROP TABLE IF EXISTS r_reg", context);
                    engine.execute("DROP TABLE IF EXISTS r_ties", context);
                    engine.execute(
                            """
                                    CREATE TABLE r_reg AS (
                                        SELECT
                                            x,
                                            timestamp_sequence('2024-01-01', 1_000_000) ts_reg,
                                            CASE
                                                WHEN x % 5 = 0 THEN 0
                                                WHEN x = 1 THEN 1
                                                WHEN x BETWEEN 2 AND 11 THEN 2
                                                ELSE 3
                                            END::INT grp,
                                            CASE
                                                WHEN x BETWEEN 2 AND 11 THEN NULL
                                                WHEN x % 17 = 0 THEN -0.0
                                                WHEN x % 19 = 0 THEN 0.0
                                                WHEN x % 7 = 0 THEN (x * 13 % 251) / 2.0
                                                ELSE NULL
                                            END d,
                                            CASE
                                                WHEN x BETWEEN 2 AND 11 THEN NULL
                                                WHEN x % 9 = 0 THEN x * 3 - 500
                                                ELSE NULL
                                            END l,
                                            CASE
                                                WHEN x BETWEEN 2 AND 11 THEN NULL
                                                WHEN x % 11 = 0 THEN (x % 97)::INT
                                                ELSE NULL
                                            END i,
                                            CASE
                                                WHEN x BETWEEN 2 AND 11 THEN NULL
                                                WHEN x % 13 = 0 THEN (x * 1_000_000L)::TIMESTAMP
                                                ELSE NULL
                                            END t_val
                                        FROM long_sequence(1_500)
                                    ) TIMESTAMP(ts_reg)
                                    """,
                            context
                    );
                    engine.execute(
                            """
                                    CREATE TABLE r_ties AS (
                                        SELECT
                                            x,
                                            CASE
                                                WHEN x <= 10 THEN 0L::TIMESTAMP
                                                WHEN x <= 220 THEN 10_000_000L::TIMESTAMP
                                                ELSE (((x - 220) / 4) * 5_000_000L + 20_000_000L)::TIMESTAMP
                                            END ts_ties,
                                            CASE
                                                WHEN x % 7 = 0 THEN (x * 13 % 251) / 2.0
                                                ELSE NULL
                                            END d,
                                            CASE
                                                WHEN x % 11 = 0 THEN (x % 97)::INT
                                                ELSE NULL
                                            END i
                                        FROM long_sequence(1_500)
                                    ) TIMESTAMP(ts_ties)
                                    """,
                            context
                    );

                    final String[][] queryExpectations = buildPillar2Expectations();

                    for (String[] qe : queryExpectations) {
                        assertBatchMatchesExpected(qe[0], qe[1], compiler, context, false);
                    }
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testSingleLargePartitionOomZeroLeak() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("pillar1-oom", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE t AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 1_000_000) ts,
                                        x v,
                                        (x * 1_000_003 % 999_983) / 100.0 d,
                                        150.0 + ((x * 7_919) % 10_007) * 1e-7 d_narrow
                                    FROM long_sequence(180_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """,
                        context
                );
                final String[][] oomQueryExpectations = buildOomExpectations();
                final QueryEngine prev = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String[] qe : oomQueryExpectations) {
                        final String q = qe[0];
                        for (long limit : new long[]{256 << 10, 2 << 20, 4 << 20}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            try (
                                    RecordCursorFactory factory = compiler.compile(q, context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                                    while (cursor.hasNext()) {
                                        Assert.assertNotNull(cursor.getRecord());
                                    }
                                });
                                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            }
                        }
                        assertBatchMatchesExpected(q, qe[1], compiler, context, false);
                    }
                } finally {
                    context.setQueryEngine(prev);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testSingleLargePartitionPercentilesAndWholePartitionParity() throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = workers == 1 ? null : new TestWorkerPool("pillar1-window-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    // 180,000 rows exceeds SPAN_THRESHOLD (131,072) so 4 workers trigger parallel radix-histogram
                    // and parallel WholePartition, while 1 worker takes the zero-tax direct fast path.
                    engine.execute(
                            """
                                    CREATE TABLE t AS (
                                        SELECT
                                            timestamp_sequence('2024-01-01', 1_000_000) ts,
                                            x,
                                            CASE
                                                WHEN x <= 165_000 THEN 1
                                                WHEN x <= 170_000 THEN 2
                                                WHEN x = 170_001 THEN 3
                                                WHEN x <= 170_011 THEN 4
                                                ELSE (5 + (x % 50))::INT
                                            END::INT grp,
                                            CASE
                                                WHEN x BETWEEN 170_002 AND 170_011 THEN NULL
                                                WHEN x % 23 = 0 THEN NULL
                                                WHEN x % 1009 = 0 THEN -0.0
                                                WHEN x % 1013 = 0 THEN 0.0
                                                ELSE ((x * 7_919) % 10_007) / 10.0 - 500.0
                                            END d,
                                            CASE
                                                WHEN x = 1 THEN -1e12
                                                WHEN x = 2 THEN 1e12
                                                WHEN x % 29 = 0 THEN NULL
                                                ELSE 100.0 + ((x * 31) % 1_000) * 1e-6
                                            END d_narrow,
                                            CASE
                                                WHEN x BETWEEN 170_002 AND 170_011 THEN NULL
                                                WHEN x % 19 = 0 THEN NULL
                                                ELSE (x * 4_999) % 50_003 - 25_000
                                            END l,
                                            CASE
                                                WHEN x % 31 = 0 THEN NULL
                                                ELSE (x % 401)::DOUBLE
                                            END d_ties
                                        FROM long_sequence(180_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            context
                    );

                    final Pillar1Reference ref = buildPillar1Reference();

                    for (String mode : new String[]{"", "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                        if (!mode.isEmpty()) {
                            engine.execute(mode, context);
                        }
                        for (String[] qe : ref.queryExpectations) {
                            assertBatchMatchesExpected(qe[0], qe[1], compiler, context, true);
                        }
                    }

                    // Invalid percentiles (1.5, -0.5, NaN, NULL::DOUBLE[]) raise the expected error.
                    final QueryEngine prev = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (String[] bad : new String[][]{
                                {"SELECT percentile_cont(d, 1.5) OVER () FROM t LIMIT 5", "invalid percentile"},
                                {"SELECT percentile_disc(l, -0.5) OVER () FROM t LIMIT 5", "invalid percentile"},
                                {"SELECT percentile_cont(d, 0.0 / 0.0) OVER () FROM t LIMIT 5", "invalid percentile"},
                                {"SELECT percentile_cont(d, ARRAY[0.5, 1.5]) OVER () FROM t LIMIT 5", "invalid percentile"},
                                {"SELECT percentile_cont(d, NULL::DOUBLE[]) OVER () FROM t LIMIT 5", "percentile array must not be NULL"},
                        }) {
                            final Throwable batchErr = Assert.assertThrows(Throwable.class, () -> {
                                final StringSink sink = new StringSink();
                                TestUtils.printSql(compiler, context, bad[0], sink);
                            });
                            Assert.assertTrue(
                                    bad[0] + ": batch=" + batchErr.getMessage(),
                                    batchErr.getMessage() != null && batchErr.getMessage().contains(bad[1])
                            );
                        }

                        // Reuse a compiled factory across TRUNCATE and new INSERT data
                        final String reuseSql = "SELECT min(p), max(q) FROM ("
                                + "SELECT percentile_cont(d, 0.5) OVER () p, percentile_disc(l, 0.5) OVER () q FROM t)";
                        try (RecordCursorFactory factory = compiler.compile(reuseSql, context).getRecordCursorFactory()) {
                            assertFactoryMatchesExpected(reuseSql, factory, ref.reuseBeforeTruncate, context);
                            engine.execute("TRUNCATE TABLE t", context);
                            assertFactoryMatchesExpected(reuseSql, factory, "min\tmax\nnull\tnull\n", context);
                            engine.execute(
                                    "INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 1, 1, 42.5, 10.0, 7, 1.0)",
                                    context
                            );
                            assertFactoryMatchesExpected(reuseSql, factory, "min\tmax\n42.5\t7\n", context);
                        }
                    } finally {
                        context.setQueryEngine(prev);
                    }
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testIgnoreNullsLevel2MarksAcross65kTasks() throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = workers == 1 ? null : new TestWorkerPool("pillar2-lvl2-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute("DROP TABLE IF EXISTS lvl2_t", context);
                    // 150,000 rows (> 2 full 65,536-row production tasks):
                    // - Task 0 (1..65,536): non-null at 1, 4_501 (>4,096-row NULL run), 65_536
                    // - Task 1 (65,537..131,072): ENTIRE 65,536-row task is NULL (exercises Level-2 task_mask skip)
                    // - Task 2 (131,073..150,000): non-null at 136_000 (>4,096-row gap into Task 2) and 150_000
                    engine.execute(
                            """
                                    CREATE TABLE lvl2_t AS (
                                        SELECT
                                            x,
                                            timestamp_sequence('2024-01-01', 1_000_000) ts,
                                            CASE
                                                WHEN x IN (1, 4_501, 65_536, 136_000, 150_000) THEN x * 1.5
                                                ELSE NULL
                                            END d
                                        FROM long_sequence(150_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            context
                    );

                    final String[][] queryExpectations = {
                            {
                                    "SELECT count(fv), min(fv), max(fv), count(lv), min(lv), max(lv) FROM ("
                                            + "SELECT first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) fv, "
                                            + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) lv FROM lvl2_t)",
                                    """
                                            count\tmin\tmax\tcount1\tmin1\tmax1
                                            150000\t1.5\t1.5\t150000\t225000.0\t225000.0
                                            """,
                            },
                            {
                                    "SELECT x, fv, lv FROM ("
                                            + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) fv, "
                                            + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) lv FROM lvl2_t) "
                                            + "WHERE x IN (1, 2, 4_500, 4_501, 65_535, 65_536, 65_537, 100_000, 131_072, 135_999, 136_000, 150_000) ORDER BY x",
                                    """
                                            x\tfv\tlv
                                            1\t1.5\t1.5
                                            2\t1.5\t1.5
                                            4500\t1.5\t1.5
                                            4501\t1.5\t6751.5
                                            65535\t1.5\t6751.5
                                            65536\t1.5\t98304.0
                                            65537\t1.5\t98304.0
                                            100000\t1.5\t98304.0
                                            131072\t1.5\t98304.0
                                            135999\t1.5\t98304.0
                                            136000\t1.5\t204000.0
                                            150000\t1.5\t225000.0
                                            """,
                            },
                            {
                                    "SELECT x, fv, lv FROM ("
                                            + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 10_000 PRECEDING AND CURRENT ROW) fv, "
                                            + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 10_000 PRECEDING AND CURRENT ROW) lv FROM lvl2_t) "
                                            + "WHERE x IN (1, 4_500, 4_501, 14_501, 65_536, 75_536, 75_537, 131_072, 136_000, 146_000, 150_000) ORDER BY x",
                                    """
                                            x\tfv\tlv
                                            1\t1.5\t1.5
                                            4500\t1.5\t1.5
                                            4501\t1.5\t6751.5
                                            14501\t6751.5\t6751.5
                                            65536\t98304.0\t98304.0
                                            75536\t98304.0\t98304.0
                                            75537\tnull\tnull
                                            131072\tnull\tnull
                                            136000\t204000.0\t204000.0
                                            146000\t204000.0\t204000.0
                                            150000\t225000.0\t225000.0
                                            """,
                            },
                            {
                                    "SELECT x, fv, lv FROM ("
                                            + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE '2' HOUR PRECEDING) fv, "
                                            + "last_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE '2' HOUR PRECEDING) lv FROM lvl2_t) "
                                            + "WHERE x IN (1, 4_501, 11_701, 65_536, 72_736, 72_737, 136_000, 143_200, 150_000) ORDER BY x",
                                    """
                                            x\tfv\tlv
                                            1\t1.5\t1.5
                                            4501\t1.5\t6751.5
                                            11701\t6751.5\t6751.5
                                            65536\t98304.0\t98304.0
                                            72736\t98304.0\t98304.0
                                            72737\tnull\tnull
                                            136000\t204000.0\t204000.0
                                            143200\t204000.0\t204000.0
                                            150000\t225000.0\t225000.0
                                            """,
                            },
                    };

                    for (String mode : new String[]{"", "ALTER TABLE lvl2_t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                        if (!mode.isEmpty()) {
                            engine.execute(mode, context);
                        }
                        for (String[] qe : queryExpectations) {
                            assertBatchMatchesExpected(qe[0], qe[1], compiler, context, false);
                        }
                    }
                }, configuration, LOG);
            });
        }
    }

    private static void appendDouble(StringSink sink, double v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static void appendDoubleArray(StringSink sink, double[] values) {
        sink.put('[');
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sink.put(',');
            }
            appendDouble(sink, values[i]);
        }
        sink.put(']');
    }

    private static void assertBatchMatchesExpected(
            String sql,
            String expected,
            SqlCompiler compiler,
            SqlExecutionContext context,
            boolean isSignedZeroEquated
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            for (int i = 0; i < 2; i++) {
                actual.clear();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    if (isSignedZeroEquated) {
                        TestUtils.assertEquals(sql, normalizeNegZero(expected), normalizeNegZero(actual));
                    } else {
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertFactoryMatchesExpected(
            String sql,
            RecordCursorFactory factory,
            String expected,
            SqlExecutionContext context
    ) throws Exception {
        final StringSink actual = new StringSink();
        for (int i = 0; i < 2; i++) {
            actual.clear();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                TestUtils.assertEquals(sql, normalizeNegZero(expected), normalizeNegZero(actual));
            }
        }
    }

    private static String[][] buildOomExpectations() {
        final int n = 180_000;
        final double[] d = new double[n];
        final long[] v = new long[n];
        final double[] dNarrow = new double[n];
        for (int i = 0; i < n; i++) {
            final long x = i + 1L;
            v[i] = x;
            d[i] = ((x * 1_000_003L) % 999_983L) / 100.0;
            dNarrow[i] = 150.0 + ((x * 7_919L) % 10_007L) * 1e-7;
        }
        Arrays.sort(d);
        Arrays.sort(dNarrow);
        final double p = percentileCont(d, n, 0.5);
        final long q = v[(int) SqlUtil.getPercentileDiscIndex(0.9, n)];
        final StringSink s1 = new StringSink();
        s1.put("min\tmax\n");
        appendDouble(s1, p);
        s1.put('\t').put(q).put('\n');

        final double[] ps = {0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95};
        final double[] arr = new double[ps.length];
        for (int k = 0; k < ps.length; k++) {
            arr[k] = percentileCont(dNarrow, n, ps[k]);
        }
        final StringSink s2 = new StringSink();
        s2.put("p\n");
        for (int r = 0; r < 5; r++) {
            appendDoubleArray(s2, arr);
            s2.put('\n');
        }
        return new String[][]{
                {
                        "SELECT min(p), max(q) FROM ("
                                + "SELECT percentile_cont(d, 0.5) OVER () p, "
                                + "percentile_disc(v, 0.9) OVER () q FROM t)",
                        s1.toString(),
                },
                {
                        "SELECT p FROM ("
                                + "SELECT percentile_cont(d_narrow, ARRAY[0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95]) OVER () p FROM t) LIMIT 5",
                        s2.toString(),
                },
        };
    }

    private static Pillar1Reference buildPillar1Reference() {
        final int n = 180_000;
        final double[] dAll = new double[n];
        int dCount = 0;
        final double[] dNarrowAll = new double[n];
        int dNarrowCount = 0;
        final long[] lAll = new long[n];
        int lCount = 0;
        final double[] dTiesAll = new double[n];
        int dTiesCount = 0;

        // Per-group storage (grp is in 1..54)
        final int maxGrp = 55;
        final int[] grpDCount = new int[maxGrp];
        final int[] grpLCount = new int[maxGrp];
        final int[] grpRowCount = new int[maxGrp];
        for (int i = 0; i < n; i++) {
            final long x = i + 1L;
            final int grp = grpOf(x);
            grpRowCount[grp]++;
            if (Numbers.isFinite(dOf(x))) {
                grpDCount[grp]++;
            }
            if (lOf(x) != Numbers.LONG_NULL) {
                grpLCount[grp]++;
            }
        }
        final double[][] grpD = new double[maxGrp][];
        final long[][] grpL = new long[maxGrp][];
        final int[] grpDPos = new int[maxGrp];
        final int[] grpLPos = new int[maxGrp];
        for (int g = 1; g < maxGrp; g++) {
            grpD[g] = new double[grpDCount[g]];
            grpL[g] = new long[grpLCount[g]];
        }

        long sumL = 0;
        double sumD = 0.0;
        double minD = Double.POSITIVE_INFINITY;
        double maxD = Double.NEGATIVE_INFINITY;
        double sumPairD = 0.0;
        double sumPairL = 0.0;
        long pairCount = 0;

        for (int i = 0; i < n; i++) {
            final long x = i + 1L;
            final int grp = grpOf(x);
            final double dv = dOf(x);
            final double dnv = dNarrowOf(x);
            final long lv = lOf(x);
            final double dtv = dTiesOf(x);
            if (Numbers.isFinite(dv)) {
                dAll[dCount++] = dv;
                grpD[grp][grpDPos[grp]++] = dv;
                sumD += dv;
                if (dv < minD) {
                    minD = dv;
                }
                if (dv > maxD) {
                    maxD = dv;
                }
            }
            if (Numbers.isFinite(dnv)) {
                dNarrowAll[dNarrowCount++] = dnv;
            }
            if (lv != Numbers.LONG_NULL) {
                lAll[lCount++] = lv;
                grpL[grp][grpLPos[grp]++] = lv;
                sumL += lv;
            }
            if (Numbers.isFinite(dtv)) {
                dTiesAll[dTiesCount++] = dtv;
            }
            if (Numbers.isFinite(dv) && lv != Numbers.LONG_NULL) {
                sumPairD += dv;
                sumPairL += lv;
                pairCount++;
            }
        }

        // Second pass for numerically accurate variance / stddev / correlation
        final double meanD = sumD / dCount;
        final double meanPairD = sumPairD / pairCount;
        final double meanPairL = sumPairL / pairCount;
        double ssD = 0.0;
        double cov = 0.0;
        double ssPairD = 0.0;
        double ssPairL = 0.0;
        for (int i = 0; i < n; i++) {
            final long x = i + 1L;
            final double dv = dOf(x);
            final long lv = lOf(x);
            if (Numbers.isFinite(dv)) {
                final double diff = dv - meanD;
                ssD += diff * diff;
            }
            if (Numbers.isFinite(dv) && lv != Numbers.LONG_NULL) {
                final double dx = dv - meanPairD;
                final double dy = lv - meanPairL;
                cov += dx * dy;
                ssPairD += dx * dx;
                ssPairL += dy * dy;
            }
        }
        final double sdSamp = Math.sqrt(ssD / (dCount - 1));
        final double varPop = ssD / dCount;
        final double corr = cov / Math.sqrt(ssPairD * ssPairL);

        Arrays.sort(dAll, 0, dCount);
        Arrays.sort(dNarrowAll, 0, dNarrowCount);
        Arrays.sort(lAll, 0, lCount);
        Arrays.sort(dTiesAll, 0, dTiesCount);

        final double pContD50 = percentileCont(dAll, dCount, 0.5);
        final double pContD99 = percentileCont(dAll, dCount, 0.99);
        final long pDiscL50 = percentileDiscLong(lAll, lCount, 0.5);
        final double pDiscD25 = percentileDiscDouble(dAll, dCount, 0.25);
        final long pDiscL90 = percentileDiscLong(lAll, lCount, 0.9);

        // Q1
        final StringSink q1 = new StringSink();
        q1.put("count\tmin\tmax\tmax1\tmin1\tmax2\n");
        q1.put(n).put('\t');
        appendDouble(q1, pContD50);
        q1.put('\t');
        appendDouble(q1, pContD50);
        q1.put('\t');
        appendDouble(q1, pContD99);
        q1.put('\t').put(pDiscL50).put('\t');
        appendDouble(q1, pDiscD25);
        q1.put('\n');

        // Q2
        final StringSink q2 = new StringSink();
        q2.put("x\tp1\tp2\n");
        for (int x : new int[]{1, 65_535, 65_536, 65_537, 131_071, 131_072, 131_073, 179_999, 180_000}) {
            q2.put(x).put('\t');
            appendDouble(q2, pContD50);
            q2.put('\t').put(pDiscL90).put('\n');
        }

        // Q3: percentile_cont(d, ARRAY[0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0])
        final double[] dPs = {0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0};
        final double[] dArr = new double[dPs.length];
        for (int k = 0; k < dPs.length; k++) {
            dArr[k] = percentileCont(dAll, dCount, dPs[k]);
        }
        final StringSink q3 = new StringSink();
        q3.put("p\n");
        for (int r = 0; r < 5; r++) {
            appendDoubleArray(q3, dArr);
            q3.put('\n');
        }

        // Q4: percentile_disc(l, ARRAY[0.0, 0.1, 0.5, 0.9, 1.0]) -> DOUBLE[]
        final double[] lPs = {0.0, 0.1, 0.5, 0.9, 1.0};
        final double[] lArr = new double[lPs.length];
        for (int k = 0; k < lPs.length; k++) {
            lArr[k] = (double) percentileDiscLong(lAll, lCount, lPs[k]);
        }
        final StringSink q4 = new StringSink();
        q4.put("p\n");
        for (int r = 0; r < 5; r++) {
            appendDoubleArray(q4, lArr);
            q4.put('\n');
        }

        // Q5: d_narrow
        final StringSink q5 = new StringSink();
        q5.put("count\tmin\tmax\tmin1\n");
        q5.put(n).put('\t');
        appendDouble(q5, percentileCont(dNarrowAll, dNarrowCount, 0.5));
        q5.put('\t');
        appendDouble(q5, percentileCont(dNarrowAll, dNarrowCount, 0.95));
        q5.put('\t');
        appendDouble(q5, percentileDiscDouble(dNarrowAll, dNarrowCount, 0.05));
        q5.put('\n');

        // Q6: d_ties
        final StringSink q6 = new StringSink();
        q6.put("count\tmin\tmax\n");
        q6.put(n).put('\t');
        appendDouble(q6, percentileCont(dTiesAll, dTiesCount, 0.5));
        q6.put('\t');
        appendDouble(q6, percentileDiscDouble(dTiesAll, dTiesCount, 0.75));
        q6.put('\n');

        // Q7: skewed PARTITION BY grp
        final StringSink q7 = new StringSink();
        q7.put("grp\tcount\tmin\tmin1\tmin2\n");
        for (int g = 1; g < maxGrp; g++) {
            if (grpRowCount[g] == 0) {
                continue;
            }
            Arrays.sort(grpD[g]);
            Arrays.sort(grpL[g]);
            final double p1 = percentileCont(grpD[g], grpD[g].length, 0.5);
            final long p2 = percentileDiscLong(grpL[g], grpL[g].length, 0.8);
            final long cntP1 = Numbers.isFinite(p1) ? grpRowCount[g] : 0;
            q7.put(g).put('\t').put(cntP1).put('\t');
            appendDouble(q7, p1);
            q7.put('\t');
            if (p2 == Numbers.LONG_NULL) {
                q7.put("null");
            } else {
                q7.put(p2);
            }
            q7.put('\t').put(grpL[g].length).put('\n');
        }

        // Q8: WholePartition stats
        final StringSink q8 = new StringSink();
        q8.put("count\tmin\tmax\tmin1\tmax1\tround\tround1\tround2\tround3\n");
        q8.put(n).put('\t').put((double) sumL).put('\t').put(dCount).put('\t');
        appendDouble(q8, minD);
        q8.put('\t');
        appendDouble(q8, maxD);
        q8.put('\t');
        appendDouble(q8, Numbers.roundHalfUpPosScale(meanD, 9));
        q8.put('\t');
        appendDouble(q8, Numbers.roundHalfUpPosScale(sdSamp, 9));
        q8.put('\t');
        appendDouble(q8, Numbers.roundHalfUpPosScale(varPop, 6));
        q8.put('\t');
        appendDouble(q8, Numbers.roundHalfUpPosScale(corr, 9));
        q8.put('\n');

        // Q9: empty result
        final String q9 = "percentile_cont\tpercentile_disc\n";

        // Q10: single-row x = 1
        final StringSink q10 = new StringSink();
        q10.put("percentile_cont\tpercentile_disc\n");
        appendDouble(q10, dOf(1));
        q10.put('\t').put(lOf(1)).put('\n');

        // Reuse query before truncate
        final StringSink reuse = new StringSink();
        reuse.put("min\tmax\n");
        appendDouble(reuse, pContD50);
        reuse.put('\t').put(pDiscL50).put('\n');

        final String[][] expectations = {
                {
                        "SELECT count(p1), min(p1), max(p1), max(p2), min(p3), max(p4) FROM ("
                                + "SELECT percentile_cont(d, 0.5) OVER () p1, "
                                + "percentile_cont(d, 0.99) OVER () p2, "
                                + "percentile_disc(l, 0.5) OVER () p3, "
                                + "percentile_disc(d, 0.25) OVER () p4 FROM t)",
                        q1.toString(),
                },
                {
                        "SELECT x, p1, p2 FROM ("
                                + "SELECT x, percentile_cont(d, 0.5) OVER () p1, "
                                + "percentile_disc(l, 0.9) OVER () p2 FROM t) "
                                + "WHERE x IN (1, 65_535, 65_536, 65_537, 131_071, 131_072, 131_073, 179_999, 180_000) ORDER BY x",
                        q2.toString(),
                },
                {
                        "SELECT p FROM (SELECT percentile_cont(d, ARRAY[0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0]) OVER () p FROM t) LIMIT 5",
                        q3.toString(),
                },
                {
                        "SELECT p FROM (SELECT percentile_disc(l, ARRAY[0.0, 0.1, 0.5, 0.9, 1.0]) OVER () p FROM t) LIMIT 5",
                        q4.toString(),
                },
                {
                        "SELECT count(p1), min(p1), max(p2), min(p3) FROM ("
                                + "SELECT percentile_cont(d_narrow, 0.5) OVER () p1, "
                                + "percentile_cont(d_narrow, 0.95) OVER () p2, "
                                + "percentile_disc(d_narrow, 0.05) OVER () p3 FROM t)",
                        q5.toString(),
                },
                {
                        "SELECT count(p1), min(p1), max(p2) FROM ("
                                + "SELECT percentile_cont(d_ties, 0.5) OVER () p1, "
                                + "percentile_disc(d_ties, 0.75) OVER () p2 FROM t)",
                        q6.toString(),
                },
                {
                        "SELECT grp, count(p1), min(p1), min(p2), min(c) FROM ("
                                + "SELECT grp, percentile_cont(d, 0.5) OVER (PARTITION BY grp) p1, "
                                + "percentile_disc(l, 0.8) OVER (PARTITION BY grp) p2, "
                                + "count(l) OVER (PARTITION BY grp) c FROM t) GROUP BY grp ORDER BY grp",
                        q7.toString(),
                },
                {
                        "SELECT count(s), min(s), max(c), min(mn), max(mx), round(min(av), 9), round(max(sd), 9), round(min(vp), 6), round(max(cr), 9) FROM ("
                                + "SELECT sum(l) OVER () s, count(d) OVER () c, "
                                + "min(d) OVER () mn, max(d) OVER () mx, "
                                + "avg(d) OVER () av, stddev_samp(d) OVER () sd, "
                                + "var_pop(d) OVER () vp, corr(d, l) OVER () cr FROM t)",
                        q8.toString(),
                },
                {
                        "SELECT percentile_cont(d, 0.5) OVER (), percentile_disc(l, 0.5) OVER () FROM t WHERE x < 0",
                        q9,
                },
                {
                        "SELECT percentile_cont(d, 0.5) OVER (), percentile_disc(l, 0.5) OVER () FROM t WHERE x = 1",
                        q10.toString(),
                },
        };
        return new Pillar1Reference(expectations, reuse.toString());
    }

    private static String[][] buildPillar2Expectations() {
        final int n = 1_500;
        final long[] tsReg = new long[n];
        final int[] grpReg = new int[n];
        final double[] dReg = new double[n];
        final long[] lReg = new long[n];
        final int[] iReg = new int[n];
        final long[] tValReg = new long[n];

        final long[] tsTies = new long[n];
        final double[] dTies = new double[n];
        final int[] iTies = new int[n];

        for (int idx = 0; idx < n; idx++) {
            final long x = idx + 1L;
            tsReg[idx] = idx * 1_000_000L;
            grpReg[idx] = (x % 5 == 0) ? 0 : (x == 1 ? 1 : (x >= 2 && x <= 11 ? 2 : 3));
            if (x >= 2 && x <= 11) {
                dReg[idx] = Double.NaN;
                lReg[idx] = Numbers.LONG_NULL;
                iReg[idx] = Numbers.INT_NULL;
                tValReg[idx] = Numbers.LONG_NULL;
            } else {
                if (x % 17 == 0) {
                    dReg[idx] = -0.0;
                } else if (x % 19 == 0) {
                    dReg[idx] = 0.0;
                } else if (x % 7 == 0) {
                    dReg[idx] = ((x * 13L) % 251L) / 2.0;
                } else {
                    dReg[idx] = Double.NaN;
                }
                lReg[idx] = (x % 9 == 0) ? (x * 3L - 500L) : Numbers.LONG_NULL;
                iReg[idx] = (x % 11 == 0) ? (int) (x % 97L) : Numbers.INT_NULL;
                tValReg[idx] = (x % 13 == 0) ? (x * 1_000_000L) : Numbers.LONG_NULL;
            }

            if (x <= 10) {
                tsTies[idx] = 0L;
            } else if (x <= 220) {
                tsTies[idx] = 10_000_000L;
            } else {
                tsTies[idx] = ((x - 220L) / 4L) * 5_000_000L + 20_000_000L;
            }
            dTies[idx] = (x % 7 == 0) ? ((x * 13L) % 251L) / 2.0 : Double.NaN;
            iTies[idx] = (x % 11 == 0) ? (int) (x % 97L) : Numbers.INT_NULL;
        }

        // Q1: r_reg DESC RANGE [30s..10s], sum(i) RANGE 30s
        final String q1 = evalRangeCountSum(tsReg, iReg, true, 30_000_000L, 10_000_000L, 30_000_000L);
        // Q2: r_reg ASC RANGE [30s..10s], sum(i) RANGE 30s
        final String q2 = evalRangeCountSum(tsReg, iReg, false, 30_000_000L, 10_000_000L, 30_000_000L);
        // Q3: r_ties ASC RANGE [15s..5s], sum(i) RANGE 15s
        final String q3 = evalRangeCountSum(tsTies, iTies, false, 15_000_000L, 5_000_000L, 15_000_000L);
        // Q4: r_ties DESC RANGE [15s..5s], sum(i) RANGE 15s
        final String q4 = evalRangeCountSum(tsTies, iTies, true, 15_000_000L, 5_000_000L, 15_000_000L);

        // Partition r_reg by grp (0..3), preserving ascending ts_reg (ascending x) within each partition.
        final List<List<Integer>> parts = new ArrayList<>(4);
        for (int g = 0; g < 4; g++) {
            parts.add(new ArrayList<>());
        }
        for (int idx = 0; idx < n; idx++) {
            parts.get(grpReg[idx]).add(idx);
        }

        // Q5: WHOLE and UNBOUNDED PRECEDING..CURRENT ROW EXCLUDE CURRENT ROW
        final double[] q5c1 = new double[n];
        final double[] q5c2 = new double[n];
        final double[] q5c3 = new double[n];
        final double[] q5c4 = new double[n];
        for (List<Integer> part : parts) {
            final int pn = part.size();
            double wholeFirst = Double.NaN;
            double wholeLast = Double.NaN;
            for (int p = 0; p < pn; p++) {
                final double dv = dReg[part.get(p)];
                if (Numbers.isFinite(dv)) {
                    if (!Numbers.isFinite(wholeFirst)) {
                        wholeFirst = dv;
                    }
                    wholeLast = dv;
                }
            }
            double runFirst = Double.NaN;
            double runLast = Double.NaN;
            for (int p = 0; p < pn; p++) {
                final int idx = part.get(p);
                q5c1[idx] = wholeFirst;
                q5c2[idx] = wholeLast;
                q5c3[idx] = runFirst;
                q5c4[idx] = runLast;
                final double dv = dReg[idx];
                if (Numbers.isFinite(dv)) {
                    if (!Numbers.isFinite(runFirst)) {
                        runFirst = dv;
                    }
                    runLast = dv;
                }
            }
        }
        final StringSink q5 = new StringSink();
        q5.put("x\tfirst_value_ignore_nulls\tlast_value_ignore_nulls\tfirst_value_ignore_nulls1\tlast_value_ignore_nulls1\n");
        for (int idx = 0; idx < n; idx++) {
            q5.put(idx + 1).put('\t');
            appendDouble(q5, q5c1[idx]);
            q5.put('\t');
            appendDouble(q5, q5c2[idx]);
            q5.put('\t');
            appendDouble(q5, q5c3[idx]);
            q5.put('\t');
            appendDouble(q5, q5c4[idx]);
            q5.put('\n');
        }

        // Q6: sliding ROWS frames over partitioned r_reg
        final double[] q6c1 = new double[n];
        final double[] q6c2 = new double[n];
        final double[] q6c3 = new double[n];
        final long[] q6c4 = new long[n];
        final int[] q6c5 = new int[n];
        final long[] q6c6 = new long[n];
        for (List<Integer> part : parts) {
            final int pn = part.size();
            for (int p = 0; p < pn; p++) {
                final int idx = part.get(p);
                final int lo100 = Math.max(0, p - 100);
                double fvD = Double.NaN;
                double lvD = Double.NaN;
                for (int j = lo100; j <= p; j++) {
                    final double dv = dReg[part.get(j)];
                    if (Numbers.isFinite(dv)) {
                        if (!Numbers.isFinite(fvD)) {
                            fvD = dv;
                        }
                        lvD = dv;
                    }
                }
                q6c1[idx] = fvD;
                q6c2[idx] = lvD;
                q6c3[idx] = (p - lo100 + 1 >= 2) ? dReg[part.get(lo100 + 1)] : Double.NaN;

                final int lo80 = Math.max(0, p - 80);
                final int hi5 = p - 5;
                long fvL = Numbers.LONG_NULL;
                int lvI = Numbers.INT_NULL;
                for (int j = lo80; j <= hi5; j++) {
                    final int ridx = part.get(j);
                    if (fvL == Numbers.LONG_NULL && lReg[ridx] != Numbers.LONG_NULL) {
                        fvL = lReg[ridx];
                    }
                    if (iReg[ridx] != Numbers.INT_NULL) {
                        lvI = iReg[ridx];
                    }
                }
                q6c4[idx] = fvL;
                q6c5[idx] = lvI;

                long lvT = Numbers.LONG_NULL;
                for (int j = lo80; j <= p; j++) {
                    final long tv = tValReg[part.get(j)];
                    if (tv != Numbers.LONG_NULL) {
                        lvT = tv;
                    }
                }
                q6c6[idx] = lvT;
            }
        }
        final StringSink q6 = new StringSink();
        q6.put("x\tfirst_value_ignore_nulls\tlast_value_ignore_nulls\tnth_value\tfirst_value_ignore_nulls1\tlast_value_ignore_nulls1\tlast_value_ignore_nulls2\n");
        for (int idx = 0; idx < n; idx++) {
            q6.put(idx + 1).put('\t');
            appendDouble(q6, q6c1[idx]);
            q6.put('\t');
            appendDouble(q6, q6c2[idx]);
            q6.put('\t');
            appendDouble(q6, q6c3[idx]);
            q6.put('\t');
            if (q6c4[idx] == Numbers.LONG_NULL) {
                q6.put("null");
            } else {
                q6.put(q6c4[idx]);
            }
            q6.put('\t');
            if (q6c5[idx] == Numbers.INT_NULL) {
                q6.put("null");
            } else {
                q6.put(q6c5[idx]);
            }
            q6.put('\t');
            MicrosTimestampDriver.INSTANCE.append(q6, q6c6[idx]);
            q6.put('\n');
        }

        // Q7: r_ties RANGE 15_000_000 PRECEDING first_value(d)/last_value(d) IGNORE NULLS
        final StringSink q7 = new StringSink();
        q7.put("x\tfirst_value_ignore_nulls\tlast_value_ignore_nulls\n");
        for (int pos = 0, lo = 0; pos < n; pos++) {
            final long minTs = tsTies[pos] - 15_000_000L;
            while (lo <= pos && tsTies[lo] < minTs) {
                lo++;
            }
            double fv = Double.NaN;
            double lv = Double.NaN;
            for (int j = lo; j <= pos; j++) {
                final double dv = dTies[j];
                if (Numbers.isFinite(dv)) {
                    if (!Numbers.isFinite(fv)) {
                        fv = dv;
                    }
                    lv = dv;
                }
            }
            q7.put(pos + 1).put('\t');
            appendDouble(q7, fv);
            q7.put('\t');
            appendDouble(q7, lv);
            q7.put('\n');
        }

        // Q8: r_reg RANGE 60_000_000 PRECEDING first_value(l)/last_value(i) IGNORE NULLS
        final StringSink q8 = new StringSink();
        q8.put("x\tfirst_value_ignore_nulls\tlast_value_ignore_nulls\n");
        for (int pos = 0, lo = 0; pos < n; pos++) {
            final long minTs = tsReg[pos] - 60_000_000L;
            while (lo <= pos && tsReg[lo] < minTs) {
                lo++;
            }
            long fv = Numbers.LONG_NULL;
            int lv = Numbers.INT_NULL;
            for (int j = lo; j <= pos; j++) {
                if (fv == Numbers.LONG_NULL && lReg[j] != Numbers.LONG_NULL) {
                    fv = lReg[j];
                }
                if (iReg[j] != Numbers.INT_NULL) {
                    lv = iReg[j];
                }
            }
            q8.put(pos + 1).put('\t');
            if (fv == Numbers.LONG_NULL) {
                q8.put("null");
            } else {
                q8.put(fv);
            }
            q8.put('\t');
            if (lv == Numbers.INT_NULL) {
                q8.put("null");
            } else {
                q8.put(lv);
            }
            q8.put('\n');
        }

        return new String[][]{
                {
                        "SELECT x, count(*) OVER (ORDER BY ts_reg DESC RANGE BETWEEN 30_000_000 PRECEDING AND 10_000_000 PRECEDING), "
                                + "sum(i) OVER (ORDER BY ts_reg DESC RANGE 30_000_000 PRECEDING) FROM r_reg ORDER BY x",
                        q1,
                },
                {
                        "SELECT x, count(*) OVER (ORDER BY ts_reg ASC RANGE BETWEEN 30_000_000 PRECEDING AND 10_000_000 PRECEDING), "
                                + "sum(i) OVER (ORDER BY ts_reg ASC RANGE 30_000_000 PRECEDING) FROM r_reg ORDER BY x",
                        q2,
                },
                {
                        "SELECT x, count(*) OVER (ORDER BY ts_ties ASC RANGE BETWEEN 15_000_000 PRECEDING AND 5_000_000 PRECEDING), "
                                + "sum(i) OVER (ORDER BY ts_ties ASC RANGE 15_000_000 PRECEDING) FROM r_ties ORDER BY x",
                        q3,
                },
                {
                        "SELECT x, count(*) OVER (ORDER BY ts_ties DESC RANGE BETWEEN 15_000_000 PRECEDING AND 5_000_000 PRECEDING), "
                                + "sum(i) OVER (ORDER BY ts_ties DESC RANGE 15_000_000 PRECEDING) FROM r_ties ORDER BY x",
                        q4,
                },
                {
                        "SELECT x, "
                                + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                                + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                                + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW), "
                                + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) "
                                + "FROM r_reg ORDER BY x",
                        q5.toString(),
                },
                {
                        "SELECT x, "
                                + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                + "nth_value(d, 2) OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                + "first_value(l) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND 5 PRECEDING), "
                                + "last_value(i) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND 5 PRECEDING), "
                                + "last_value(t_val) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND CURRENT ROW) "
                                + "FROM r_reg ORDER BY x",
                        q6.toString(),
                },
                {
                        "SELECT x, "
                                + "first_value(d) IGNORE NULLS OVER (ORDER BY ts_ties RANGE 15_000_000 PRECEDING), "
                                + "last_value(d) IGNORE NULLS OVER (ORDER BY ts_ties RANGE 15_000_000 PRECEDING) "
                                + "FROM r_ties ORDER BY x",
                        q7.toString(),
                },
                {
                        "SELECT x, "
                                + "first_value(l) IGNORE NULLS OVER (ORDER BY ts_reg RANGE 60_000_000 PRECEDING), "
                                + "last_value(i) IGNORE NULLS OVER (ORDER BY ts_reg RANGE 60_000_000 PRECEDING) "
                                + "FROM r_reg ORDER BY x",
                        q8.toString(),
                },
        };
    }

    private static double dNarrowOf(long x) {
        if (x == 1) {
            return -1e12;
        }
        if (x == 2) {
            return 1e12;
        }
        if (x % 29 == 0) {
            return Double.NaN;
        }
        return 100.0 + ((x * 31L) % 1_000L) * 1e-6;
    }

    private static double dOf(long x) {
        if (x >= 170_002 && x <= 170_011) {
            return Double.NaN;
        }
        if (x % 23 == 0) {
            return Double.NaN;
        }
        if (x % 1009 == 0) {
            return -0.0;
        }
        if (x % 1013 == 0) {
            return 0.0;
        }
        return ((x * 7_919L) % 10_007L) / 10.0 - 500.0;
    }

    private static double dTiesOf(long x) {
        return (x % 31 == 0) ? Double.NaN : (double) (x % 401);
    }

    private static String evalRangeCountSum(
            long[] tsAsc,
            int[] iAsc,
            boolean isDesc,
            long cntLoDist,
            long cntHiDist,
            long sumLoDist
    ) {
        final int n = tsAsc.length;
        final long[] outCount = new long[n];
        final long[] outSum = new long[n];
        int cntLo = 0;
        int cntHi = 0;
        int sumLo = 0;
        for (int pos = 0; pos < n; pos++) {
            final int origIdx = isDesc ? (n - 1 - pos) : pos;
            final long now = tsAsc[origIdx];
            if (isDesc) {
                final long loLimit = now + cntLoDist;
                final long hiLimit = now + cntHiDist;
                final long sumLimit = now + sumLoDist;
                while (cntLo <= pos && tsAsc[n - 1 - cntLo] > loLimit) {
                    cntLo++;
                }
                while (cntHi <= pos && tsAsc[n - 1 - cntHi] >= hiLimit) {
                    cntHi++;
                }
                while (sumLo <= pos && tsAsc[n - 1 - sumLo] > sumLimit) {
                    sumLo++;
                }
            } else {
                final long loLimit = now - cntLoDist;
                final long hiLimit = now - cntHiDist;
                final long sumLimit = now - sumLoDist;
                while (cntLo <= pos && tsAsc[cntLo] < loLimit) {
                    cntLo++;
                }
                while (cntHi <= pos && tsAsc[cntHi] <= hiLimit) {
                    cntHi++;
                }
                while (sumLo <= pos && tsAsc[sumLo] < sumLimit) {
                    sumLo++;
                }
            }
            outCount[origIdx] = Math.max(0, cntHi - cntLo);
            long sum = 0;
            boolean hasVal = false;
            for (int j = sumLo; j <= pos; j++) {
                final int v = iAsc[isDesc ? (n - 1 - j) : j];
                if (v != Numbers.INT_NULL) {
                    sum += v;
                    hasVal = true;
                }
            }
            outSum[origIdx] = hasVal ? sum : Numbers.LONG_NULL;
        }
        final StringSink sink = new StringSink();
        sink.put("x\tcount\tsum\n");
        for (int idx = 0; idx < n; idx++) {
            sink.put(idx + 1).put('\t').put(outCount[idx]).put('\t');
            if (outSum[idx] == Numbers.LONG_NULL) {
                sink.put("null");
            } else {
                sink.put((double) outSum[idx]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static int grpOf(long x) {
        if (x <= 165_000) {
            return 1;
        }
        if (x <= 170_000) {
            return 2;
        }
        if (x == 170_001) {
            return 3;
        }
        if (x <= 170_011) {
            return 4;
        }
        return (int) (5 + (x % 50));
    }

    private static long lOf(long x) {
        if (x >= 170_002 && x <= 170_011) {
            return Numbers.LONG_NULL;
        }
        if (x % 19 == 0) {
            return Numbers.LONG_NULL;
        }
        return (x * 4_999L) % 50_003L - 25_000L;
    }

    private static String normalizeNegZero(CharSequence text) {
        return text.toString().replace("\t-0.0\t", "\t0.0\t").replace("\t-0.0\n", "\t0.0\n");
    }

    private static double percentileCont(double[] sorted, int size, double percentile) {
        if (size == 0) {
            return Double.NaN;
        }
        final double pos = percentile * (size - 1);
        final int lo = (int) Math.floor(pos);
        final int hi = (int) Math.ceil(pos);
        if (lo == hi) {
            return sorted[lo];
        }
        return SqlUtil.interpolatePercentile(sorted[lo], sorted[hi], pos - lo);
    }

    private static double percentileDiscDouble(double[] sorted, int size, double percentile) {
        if (size == 0) {
            return Double.NaN;
        }
        return sorted[(int) SqlUtil.getPercentileDiscIndex(percentile, size)];
    }

    private static long percentileDiscLong(long[] sorted, int size, double percentile) {
        if (size == 0) {
            return Numbers.LONG_NULL;
        }
        return sorted[(int) SqlUtil.getPercentileDiscIndex(percentile, size)];
    }

    private record Pillar1Reference(String[][] queryExpectations, String reuseBeforeTruncate) {
    }
}
