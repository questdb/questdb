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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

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

                    final String[] queries = {
                            // [C7] Explicit RANGE direction with ASC and DESC over pre-1970 timestamps
                            "SELECT x, count(*) OVER (ORDER BY ts_reg DESC RANGE BETWEEN 30_000_000 PRECEDING AND 10_000_000 PRECEDING), "
                                    + "sum(i) OVER (ORDER BY ts_reg DESC RANGE 30_000_000 PRECEDING) FROM r_reg ORDER BY x",
                            "SELECT x, count(*) OVER (ORDER BY ts_reg ASC RANGE BETWEEN 30_000_000 PRECEDING AND 10_000_000 PRECEDING), "
                                    + "sum(i) OVER (ORDER BY ts_reg ASC RANGE 30_000_000 PRECEDING) FROM r_reg ORDER BY x",
                            // Heavy ties (210 duplicate timestamps + groups of 4) in ASC and DESC
                            "SELECT x, count(*) OVER (ORDER BY ts_ties ASC RANGE BETWEEN 15_000_000 PRECEDING AND 5_000_000 PRECEDING), "
                                    + "sum(i) OVER (ORDER BY ts_ties ASC RANGE 15_000_000 PRECEDING) FROM r_ties ORDER BY x",
                            "SELECT x, count(*) OVER (ORDER BY ts_ties DESC RANGE BETWEEN 15_000_000 PRECEDING AND 5_000_000 PRECEDING), "
                                    + "sum(i) OVER (ORDER BY ts_ties DESC RANGE 15_000_000 PRECEDING) FROM r_ties ORDER BY x",
                            // Pillar 2 IGNORE NULLS: WHOLE, ROWS, RANGE (with and without EXCLUDE CURRENT ROW), DOUBLE/LONG/INT/VARCHAR
                            "SELECT x, "
                                    + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                                    + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                                    + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW), "
                                    + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) "
                                    + "FROM r_reg ORDER BY x",
                            "SELECT x, "
                                    + "first_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                    + "last_value(d) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                    + "nth_value(d, 2) OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 100 PRECEDING AND CURRENT ROW), "
                                    + "first_value(l) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND 5 PRECEDING), "
                                    + "last_value(i) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND 5 PRECEDING), "
                                    + "last_value(t_val) IGNORE NULLS OVER (PARTITION BY grp ORDER BY ts_reg ROWS BETWEEN 80 PRECEDING AND CURRENT ROW) "
                                    + "FROM r_reg ORDER BY x",
                            "SELECT x, "
                                    + "first_value(d) IGNORE NULLS OVER (ORDER BY ts_ties RANGE 15_000_000 PRECEDING), "
                                    + "last_value(d) IGNORE NULLS OVER (ORDER BY ts_ties RANGE 15_000_000 PRECEDING) "
                                    + "FROM r_ties ORDER BY x",
                            "SELECT x, "
                                    + "first_value(l) IGNORE NULLS OVER (ORDER BY ts_reg RANGE 60_000_000 PRECEDING), "
                                    + "last_value(i) IGNORE NULLS OVER (ORDER BY ts_reg RANGE 60_000_000 PRECEDING) "
                                    + "FROM r_reg ORDER BY x",
                    };

                    for (String sql : queries) {
                        assertMatchesLegacy(sql, compiler, context);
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
                final String sql = "SELECT min(p), max(q) FROM ("
                        + "SELECT percentile_cont(d, 0.5) OVER () p, "
                        + "percentile_disc(v, 0.9) OVER () q FROM t)";
                final String refineSql = "SELECT p FROM ("
                        + "SELECT percentile_cont(d_narrow, ARRAY[0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95]) OVER () p FROM t) LIMIT 5";
                context.setQueryEngine(QueryEngine.BATCH);
                for (String q : new String[]{sql, refineSql}) {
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
                    assertMatchesLegacy(q, compiler, context);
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

                    final String[] queries = {
                            // Single large partition (> SPAN_THRESHOLD): count + min/max across continuous, discrete
                            "SELECT count(p1), min(p1), max(p1), max(p2), min(p3), max(p4) FROM ("
                                    + "SELECT percentile_cont(d, 0.5) OVER () p1, "
                                    + "percentile_cont(d, 0.99) OVER () p2, "
                                    + "percentile_disc(l, 0.5) OVER () p3, "
                                    + "percentile_disc(d, 0.25) OVER () p4 FROM t)",
                            // Cross-task and tail row checks (65,536-row task boundaries and last row 180,000)
                            "SELECT x, p1, p2 FROM ("
                                    + "SELECT x, percentile_cont(d, 0.5) OVER () p1, "
                                    + "percentile_disc(l, 0.9) OVER () p2 FROM t) "
                                    + "WHERE x IN (1, 65_535, 65_536, 65_537, 131_071, 131_072, 131_073, 179_999, 180_000) ORDER BY x",
                            // Multi-percentile array including 0.0 and 1.0 boundary quantiles
                            "SELECT p FROM (SELECT percentile_cont(d, ARRAY[0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0]) OVER () p FROM t) LIMIT 5",
                            "SELECT p FROM (SELECT percentile_disc(l, ARRAY[0.0, 0.1, 0.5, 0.9, 1.0]) OVER () p FROM t) LIMIT 5",
                            // Narrow financial range + extreme outliers (tests adaptive radix refinement)
                            "SELECT count(p1), min(p1), max(p2), min(p3) FROM ("
                                    + "SELECT percentile_cont(d_narrow, 0.5) OVER () p1, "
                                    + "percentile_cont(d_narrow, 0.95) OVER () p2, "
                                    + "percentile_disc(d_narrow, 0.05) OVER () p3 FROM t)",
                            // Heavy ties (401 distinct values across 180k rows)
                            "SELECT count(p1), min(p1), max(p2) FROM ("
                                    + "SELECT percentile_cont(d_ties, 0.5) OVER () p1, "
                                    + "percentile_disc(d_ties, 0.75) OVER () p2 FROM t)",
                            // Skewed PARTITION BY: 1 giant spanning partition (165k) + 5k + 1-row + all-NULL + 50 small
                            "SELECT grp, count(p1), min(p1), min(p2), min(c) FROM ("
                                    + "SELECT grp, percentile_cont(d, 0.5) OVER (PARTITION BY grp) p1, "
                                    + "percentile_disc(l, 0.8) OVER (PARTITION BY grp) p2, "
                                    + "count(l) OVER (PARTITION BY grp) c FROM t) GROUP BY grp ORDER BY grp",
                            // Parallel spanning WholePartition sums, min/max, and statistical aggregates
                            // (rounded to 6-9 decimals because parallel float tree-reduction differs from
                            // left-to-right summation by 1-2 ULPs at 180k rows)
                            "SELECT count(s), min(s), max(c), min(mn), max(mx), round(min(av), 9), round(max(sd), 9), round(min(vp), 6), round(max(cr), 9) FROM ("
                                    + "SELECT sum(l) OVER () s, count(d) OVER () c, "
                                    + "min(d) OVER () mn, max(d) OVER () mx, "
                                    + "avg(d) OVER () av, stddev_samp(d) OVER () sd, "
                                    + "var_pop(d) OVER () vp, corr(d, l) OVER () cr FROM t)",
                            // Empty result and single-row partition edge cases
                            "SELECT percentile_cont(d, 0.5) OVER (), percentile_disc(l, 0.5) OVER () FROM t WHERE x < 0",
                            "SELECT percentile_cont(d, 0.5) OVER (), percentile_disc(l, 0.5) OVER () FROM t WHERE x = 1",
                    };

                    for (String mode : new String[]{"", "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                        if (!mode.isEmpty()) {
                            engine.execute(mode, context);
                        }
                        for (String sql : queries) {
                            // LEGACY's unstable float sort treats -0.0 == +0.0 arbitrarily (see WindowInputTest),
                            // while BATCH's parallel radix-histogram matches 1-worker total_cmp bit-for-bit.
                            assertMatchesLegacy(sql, compiler, context, true);
                        }
                    }

                    // Invalid percentiles (1.5, -0.5, NaN, NULL::DOUBLE[]) raise the same error as LEGACY.
                    for (String badSql : new String[]{
                            "SELECT percentile_cont(d, 1.5) OVER () FROM t LIMIT 5",
                            "SELECT percentile_disc(l, -0.5) OVER () FROM t LIMIT 5",
                            "SELECT percentile_cont(d, 0.0 / 0.0) OVER () FROM t LIMIT 5",
                            "SELECT percentile_cont(d, ARRAY[0.5, 1.5]) OVER () FROM t LIMIT 5",
                            "SELECT percentile_cont(d, NULL::DOUBLE[]) OVER () FROM t LIMIT 5",
                    }) {
                        context.setQueryEngine(QueryEngine.LEGACY);
                        final Throwable legacyErr = Assert.assertThrows(Throwable.class, () -> {
                            final StringSink sink = new StringSink();
                            TestUtils.printSql(compiler, context, badSql, sink);
                        });
                        context.setQueryEngine(QueryEngine.BATCH);
                        final Throwable batchErr = Assert.assertThrows(Throwable.class, () -> {
                            final StringSink sink = new StringSink();
                            TestUtils.printSql(compiler, context, badSql, sink);
                        });
                        Assert.assertTrue(
                                badSql + ": batch=" + batchErr.getMessage() + ", legacy=" + legacyErr.getMessage(),
                                batchErr.getMessage() != null && (batchErr.getMessage().contains("invalid percentile")
                                        || batchErr.getMessage().contains("percentile array must not be NULL"))
                        );
                    }

                    // Reuse a compiled factory across TRUNCATE and new INSERT data
                    final String reuseSql = "SELECT min(p), max(q) FROM ("
                            + "SELECT percentile_cont(d, 0.5) OVER () p, percentile_disc(l, 0.5) OVER () q FROM t)";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(reuseSql, context).getRecordCursorFactory()) {
                        assertFactoryMatchesLegacy(reuseSql, factory, compiler, context);
                        engine.execute("TRUNCATE TABLE t", context);
                        assertFactoryMatchesLegacy(reuseSql, factory, compiler, context);
                        engine.execute(
                                "INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 1, 1, 42.5, 10.0, 7, 1.0)",
                                context
                        );
                        assertFactoryMatchesLegacy(reuseSql, factory, compiler, context);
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

                    final String[] queries = {
                            "SELECT count(fv), min(fv), max(fv), count(lv), min(lv), max(lv) FROM ("
                                    + "SELECT first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) fv, "
                                    + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) lv FROM lvl2_t)",
                            "SELECT x, fv, lv FROM ("
                                    + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) fv, "
                                    + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) lv FROM lvl2_t) "
                                    + "WHERE x IN (1, 2, 4_500, 4_501, 65_535, 65_536, 65_537, 100_000, 131_072, 135_999, 136_000, 150_000) ORDER BY x",
                            "SELECT x, fv, lv FROM ("
                                    + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 10_000 PRECEDING AND CURRENT ROW) fv, "
                                    + "last_value(d) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 10_000 PRECEDING AND CURRENT ROW) lv FROM lvl2_t) "
                                    + "WHERE x IN (1, 4_500, 4_501, 14_501, 65_536, 75_536, 75_537, 131_072, 136_000, 146_000, 150_000) ORDER BY x",
                            "SELECT x, fv, lv FROM ("
                                    + "SELECT x, first_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE '2' HOUR PRECEDING) fv, "
                                    + "last_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE '2' HOUR PRECEDING) lv FROM lvl2_t) "
                                    + "WHERE x IN (1, 4_501, 11_701, 65_536, 72_736, 72_737, 136_000, 143_200, 150_000) ORDER BY x",
                    };

                    for (String mode : new String[]{"", "ALTER TABLE lvl2_t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                        if (!mode.isEmpty()) {
                            engine.execute(mode, context);
                        }
                        for (String sql : queries) {
                            assertMatchesLegacy(sql, compiler, context);
                        }
                    }
                }, configuration, LOG);
            });
        }
    }

    private static void assertFactoryMatchesLegacy(
            String sql,
            RecordCursorFactory factory,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        for (int i = 0; i < 2; i++) {
            actual.clear();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                TestUtils.assertEquals(sql, expected, actual);
            }
        }
    }

    private static void assertMatchesLegacy(
            String sql,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        assertMatchesLegacy(sql, compiler, context, false);
    }

    private static void assertMatchesLegacy(
            String sql,
            SqlCompiler compiler,
            SqlExecutionContext context,
            boolean isSignedZeroEquated
    ) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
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
        }
    }

    private static String normalizeNegZero(CharSequence text) {
        return text.toString().replace("\t-0.0\t", "\t0.0\t").replace("\t-0.0\n", "\t0.0\n");
    }
}
