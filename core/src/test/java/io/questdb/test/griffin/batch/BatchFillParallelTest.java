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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies parallel unkeyed {@code SAMPLE BY ... FILL(...)}, lock-free low-cardinality keyed {@code StepStates},
 * the small-{@code LIMIT} streaming guardrail, single-thread zero-tax plan collapsing, runtime single-part fallback,
 * cancellation, bind reuse, and {@link MemoryTracker} OOM recovery with zero native memory leaks.
 */
public class BatchFillParallelTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testParallelUnkeyedFillExplainAndCorrectness() throws Exception {
        for (int workers : new int[]{4, 8}) {
            assertOnWorkers(workers, (engine, compiler, context, runtime) -> {
                // Sparse timestamps spanning ~11 hours so 1s sampling produces ~40_000 buckets (> 16_384 threshold).
                for (String tbl : new String[]{"t", "tiny", "empty_t", "one_row", "t_ns", "dst", "dim_u"}) {
                    engine.execute("DROP TABLE IF EXISTS " + tbl, context);
                }
                engine.execute("""
                        CREATE TABLE t (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG,
                            d DOUBLE,
                            s VARCHAR,
                            lat DOUBLE,
                            lon DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO t
                        SELECT
                            ('2024-03-31T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                            'k' || (x % 4),
                            CASE WHEN x % 17 = 0 THEN NULL ELSE x * 10 END,
                            CASE WHEN x % 19 = 0 THEN NULL ELSE x * 1.25 END,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE 'val_' || x END,
                            48.0 + (x % 100) * 0.001,
                            11.0 + (x % 100) * 0.001
                        FROM long_sequence(1_000)
                        """, context);

                engine.execute("""
                        CREATE TABLE tiny (
                            ts TIMESTAMP,
                            v LONG,
                            d DOUBLE,
                            s VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO tiny
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 3_500) * 1_000_000L)::TIMESTAMP,
                            x * 100,
                            x * 2.5,
                            'row_' || x
                        FROM long_sequence(10)
                        """, context);

                engine.execute("""
                        CREATE TABLE empty_t (
                            ts TIMESTAMP,
                            v LONG,
                            d DOUBLE,
                            s VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                engine.execute("""
                        CREATE TABLE one_row (
                            ts TIMESTAMP,
                            v LONG,
                            d DOUBLE,
                            s VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO one_row VALUES ('2024-01-01T03:00:00.000000Z', 42, 3.5, 'only')
                        """, context);

                engine.execute("""
                        CREATE TABLE t_ns (
                            ts TIMESTAMP_NS,
                            v LONG,
                            d DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO t_ns
                        SELECT
                            ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + (x * 40) * 1_000_000_000L)::TIMESTAMP_NS,
                            x,
                            x * 0.5
                        FROM long_sequence(600)
                        """, context);

                // DST spring-forward (2024-03-31) and fall-back (2024-10-27) in Europe/Berlin.
                engine.execute("""
                        CREATE TABLE dst (
                            ts TIMESTAMP,
                            v LONG,
                            d DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO dst VALUES
                            ('2024-03-30T22:00:00.000000Z', 10, 1.0),
                            ('2024-03-31T04:00:00.000000Z', 70, 7.0),
                            ('2024-10-26T22:00:00.000000Z', 20, 2.0),
                            ('2024-10-27T05:00:00.000000Z', 90, 9.0)
                        """, context);

                // 1. Verify EXPLAIN for parallel unkeyed FillPlan over StreamGroupBy (no Ordered Gather between them).
                final String prevPlan = rows(compiler, context,
                        "EXPLAIN SELECT ts, sum(v), avg(d), last(s) FROM t SAMPLE BY 1s FILL(PREV, PREV, PREV)");
                assertOperationWorkers(prevPlan, "Fill", workers);
                Assert.assertFalse("unexpected Sort before parallel Fill:\n" + prevPlan, prevPlan.contains("Sort"));

                // 2. Verify EXPLAIN for parallel unkeyed SampleByPlan (FILL(LINEAR)).
                final String linearPlan = rows(compiler, context,
                        "EXPLAIN SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(LINEAR)");
                assertOperationWorkers(linearPlan, "Fill", workers);
                Assert.assertFalse("unexpected Ordered Gather before Fill:\n" + linearPlan,
                        hasBetween(linearPlan, "Fill", "Sample By", "Ordered Gather"));

                // 3. Verify EXPLAIN for parallel unkeyed FillPlan over unordered HashGroups (no Sort, no Gather between Group By and Fill!).
                engine.execute("""
                        CREATE TABLE dim_u (
                            k SYMBOL,
                            tag INT
                        )
                        """, context);
                engine.execute("INSERT INTO dim_u SELECT 'k' || (x - 1), x::INT FROM long_sequence(4)", context);
                final String unorderedSql = "SELECT t.ts, sum(t.v), avg(t.d) FROM t JOIN dim_u d ON t.k = d.k SAMPLE BY 1s FILL(PREV, NULL)";
                final String unorderedPlan = rows(compiler, context, "EXPLAIN " + unorderedSql);
                assertOperationWorkers(unorderedPlan, "Fill", workers);
                assertOperationWorkers(unorderedPlan, "Group By", workers);
                Assert.assertFalse("unexpected Sort between Group By and parallel Fill:\n" + unorderedPlan,
                        hasBetween(unorderedPlan, "Fill", "Group By", "Sort"));
                Assert.assertFalse("unexpected Gather between Group By and parallel Fill:\n" + unorderedPlan,
                        hasBetween(unorderedPlan, "Fill", "Group By", "Gather"));

                // 4. Verify 10-row huge expansion (> 40_000 buckets via FROM..TO) actually fans out across workers.
                final String expandSql = "SELECT ts, sum(v), avg(d), last(s) FROM tiny SAMPLE BY 1s FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T12:00:00.000000Z' FILL(PREV, LINEAR, 'gap')";
                final String expandSerial = serialRows(engine, compiler, context, expandSql);
                final long beforeExpand = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                final String expandActual = rows(compiler, context, expandSql);
                TestUtils.assertEquals(expandSql, expandSerial, expandActual);
                verifyTinyExpandRows(expandActual);
                Assert.assertTrue("expected parallel worker launches for 43_200-bucket expansion",
                        runtime.getLaunchCount(LaunchResult.LAUNCHED) > beforeExpand);

                // 5. Exhaustive correctness across strategies, alignments, DST, FROM..TO, TIMESTAMP_NS, and FILL_WAY:
                //    parallel execution matches 0-worker serial execution AND independent mathematical ground truth.
                final String[] queries = {
                        "SELECT ts, sum(v), avg(d), last(s) FROM t SAMPLE BY 1s FILL(NULL)",
                        "SELECT ts, sum(v), avg(d), last(s) FROM t SAMPLE BY 1s FILL(999, 1.25, 'fallback')",
                        "SELECT ts, sum(v), avg(d), last(s) FROM t SAMPLE BY 1s FILL(PREV)",
                        "SELECT ts, sum(v), min(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV, PREV(sum), NULL)",
                        "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(LINEAR)",
                        "SELECT ts, sum(v), avg(d), last(s) FROM t SAMPLE BY 1s FILL(PREV, LINEAR, 'const_gap')",
                        "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV, LINEAR) ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV, LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:15'",
                        "SELECT ts, haversine_dist_deg(lat, lon, ts) FROM t SAMPLE BY 1s FILL(LINEAR)",
                        unorderedSql,
                        "SELECT ts, sum(v), avg(d), last(s) FROM empty_t SAMPLE BY 1s FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T06:00:00.000000Z' FILL(PREV, LINEAR, 'empty_const')",
                        "SELECT ts, sum(v), avg(d), last(s) FROM one_row SAMPLE BY 1s FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T06:00:00.000000Z' FILL(PREV, LINEAR, 'one_const')",
                        "SELECT ts, sum(v), avg(d) FROM t_ns SAMPLE BY 1s FILL(PREV, LINEAR)",
                        "SELECT ts, sum(v), avg(d) FROM dst SAMPLE BY 1m FILL(PREV, LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                        "SELECT ts, sum(v), avg(d) FROM dst SAMPLE BY 1h FILL(PREV, LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                };
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String serial = serialRows(engine, compiler, context, sql);
                    final String actual = rows(compiler, context, sql);
                    TestUtils.assertEquals("workers=" + workers + " " + sql, serial, actual);
                    if (q == 0) {
                        verifyTNullFill(actual);
                    } else if (q == 1) {
                        verifyTConstFill(actual);
                    } else if (q == 2) {
                        verifyTPrevFill(actual);
                    } else if (q == 4) {
                        verifyTLinearFill(actual);
                    } else if (q == 10) {
                        verifyEmptyFill(actual);
                    } else if (q == 11) {
                        verifyOneRowFill(actual);
                    } else if (q == 14) {
                        verifyDstHourFill(actual);
                    }
                }
            });
        }
    }

    @Test(timeout = 60_000)
    public void testSmallLimitGuardrailAndNegativeLimit() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        v LONG,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO t
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                        x * 3,
                        x * 0.5
                    FROM long_sequence(800)
                    """, context);

            // Brief LIMIT (<= 2048, including LIMIT 0) on unkeyed FILL must stay on streaming BatchFill (Workers = 1) with note.
            final String[] briefQueries = {
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV) LIMIT 0",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV) LIMIT 10",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(LINEAR) LIMIT 10",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(NULL) LIMIT 2048",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(99, 1.5) LIMIT 5, 25",
            };
            final String[] briefExpected = {
                    "ts\tsum\tavg\n",
                    expectedLimitTableSlice(0, 10, "PREV"),
                    expectedLimitTableSlice(0, 10, "LINEAR"),
                    expectedLimitTableSlice(0, 2048, "NULL"),
                    expectedLimitTableSlice(5, 25, "CONST"),
            };
            for (int i = 0; i < briefQueries.length; i++) {
                final String sql = briefQueries[i];
                final String plan = rows(compiler, context, "EXPLAIN " + sql);
                assertOperationWorkers(plan, "Fill", 1);
                TestUtils.assertContains("expected small-LIMIT streaming note in plan for " + sql + ":\n" + plan,
                        plan, "streams buckets for a small LIMIT");
                TestUtils.assertEquals(sql, briefExpected[i], rows(compiler, context, sql));
            }

            // Large LIMIT (> 2048), negative LIMIT, and ORDER BY + LIMIT stay parallel on unkeyed FILL without small-LIMIT note.
            final String[] parallelLimitQueries = {
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV) LIMIT 5000",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV) LIMIT -10",
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(LINEAR) LIMIT -15",
                    "SELECT ts, sum(v) s, avg(d) a FROM t SAMPLE BY 1s FILL(PREV, LINEAR) ORDER BY s DESC, ts DESC LIMIT 12",
            };
            for (int i = 0; i < parallelLimitQueries.length; i++) {
                final String sql = parallelLimitQueries[i];
                final String plan = rows(compiler, context, "EXPLAIN " + sql);
                assertOperationWorkers(plan, "Fill", 4);
                Assert.assertFalse("unexpected small-LIMIT note for " + sql + ":\n" + plan,
                        plan.contains("streams buckets for a small LIMIT"));
                final String actual = rows(compiler, context, sql);
                TestUtils.assertEquals(sql, serialRows(engine, compiler, context, sql), actual);
                if (i == 0) {
                    TestUtils.assertEquals(sql, expectedLimitTableSlice(0, 5000, "PREV"), actual);
                } else if (i == 1) {
                    // Total buckets for 800 rows at 40s step = 799 * 40 + 1 = 31_961 (indices 0..31_960).
                    TestUtils.assertEquals(sql, expectedLimitTableSlice(31_951, 31_961, "PREV"), actual);
                } else if (i == 2) {
                    TestUtils.assertEquals(sql, expectedLimitTableSlice(31_946, 31_961, "LINEAR"), actual);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testParallelLowCardinalityKeyedStepStatesAndSqlContexts() throws Exception {
        for (int workers : new int[]{4, 8}) {
            assertOnWorkers(workers, (engine, compiler, context, runtime) -> {
                engine.execute("DROP TABLE IF EXISTS k_tbl", context);
                engine.execute("DROP TABLE IF EXISTS dim", context);
                engine.execute("""
                        CREATE TABLE k_tbl (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG,
                            d DOUBLE,
                            w VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                // 8 keys x sparse buckets over ~6 hours -> ~21_600 buckets (> 16_384) so keyed fill spans multiple
                // steps with blocks == 1 and exercises lock-free StepStates across all workers!
                engine.execute("""
                        INSERT INTO k_tbl
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 15) * 1_000_000L)::TIMESTAMP,
                            'k' || (x % 8),
                            x,
                            x * 1.5,
                            'payload_' || x
                        FROM long_sequence(1_440)
                        """, context);

                engine.execute("""
                        CREATE TABLE dim (
                            k SYMBOL,
                            label VARCHAR
                        )
                        """, context);
                engine.execute("""
                        INSERT INTO dim SELECT 'k' || (x - 1), 'lbl_' || (x - 1) FROM long_sequence(8)
                        """, context);

                final String[] queries = {
                        // Low-cardinality keyed FILL (PREV, LINEAR, mixed constant/null) spanning many parts via StepStates
                        "SELECT ts, k, sum(v), avg(d), last(w) FROM k_tbl SAMPLE BY 1s FILL(PREV, NULL, 'gap') ORDER BY ts, k",
                        "SELECT ts, k, sum(v), avg(d) FROM k_tbl SAMPLE BY 1s FILL(LINEAR) ORDER BY ts, k",
                        "SELECT ts, k, sum(v), last(w) FROM k_tbl SAMPLE BY 1s FILL(PREV) ORDER BY ts, k",
                        // Outer GROUP BY over parallel unkeyed and keyed FILL
                        "SELECT count(), sum(sv), round(sum(ad), 4) FROM (SELECT ts, sum(v) sv, avg(d) ad FROM k_tbl SAMPLE BY 1s FILL(PREV, LINEAR)) WHERE sv > 100",
                        "SELECT k, count(), sum(sv), max(lw) FROM (SELECT ts, k, sum(v) sv, last(w) lw FROM k_tbl SAMPLE BY 1s FILL(PREV)) GROUP BY k ORDER BY k",
                        // CTE + JOIN over parallel keyed FILL
                        """
                        WITH filled AS (
                            SELECT ts, k, sum(v) sv, avg(d) ad
                            FROM k_tbl
                            SAMPLE BY 1m
                            FILL(LINEAR)
                        )
                        SELECT f.k, d.label, count(), sum(f.sv)
                        FROM filled f
                        JOIN dim d ON f.k = d.k
                        WHERE f.sv IS NOT NULL
                        GROUP BY f.k, d.label
                        ORDER BY f.k
                        """,
                        // UNION ALL over two parallel unkeyed fills
                        """
                        SELECT count(), sum(sv) FROM (
                            SELECT ts, sum(v) sv FROM k_tbl WHERE k = 'k0' SAMPLE BY 10s FILL(PREV)
                            UNION ALL
                            SELECT ts, sum(v) sv FROM k_tbl WHERE k = 'k1' SAMPLE BY 10s FILL(LINEAR)
                        )
                        """,
                };
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String actual = rows(compiler, context, sql);
                    TestUtils.assertEquals("workers=" + workers + " " + sql,
                            serialRows(engine, compiler, context, sql),
                            actual);
                    if (q == 0) {
                        // 1_440 rows every 15s -> 1_439 * 15 + 1 = 21_586 timestamps across all 8 keys -> 172_688 rows.
                        // At t=15s (x=1), k0 has not appeared yet (null, null, 'gap') and k1 has (1, 1.5, 'payload_1').
                        final String[] lines = actual.split("\n", -1);
                        Assert.assertEquals("header + 172_688 rows + trailing empty", 172_690, lines.length);
                        Assert.assertEquals("2024-01-01T00:00:15.000000Z\tk0\tnull\tnull\tgap", lines[1]);
                        Assert.assertEquals("2024-01-01T00:00:15.000000Z\tk1\t1\t1.5\tpayload_1", lines[2]);
                        Assert.assertEquals("2024-01-01T00:00:16.000000Z\tk1\t1\tnull\tgap", lines[10]);
                    } else if (q == 4) {
                        // Per-key count for k_tbl (1_440 rows, 8 keys): every key spans all 21_586 timestamps.
                        final String[] lines = actual.split("\n", -1);
                        Assert.assertEquals("header + 8 keys + trailing empty", 10, lines.length);
                        Assert.assertTrue(lines[1].startsWith("k0\t21586\t"));
                        Assert.assertTrue(lines[2].startsWith("k1\t21586\t"));
                    } else if (q == 5) {
                        // CTE + JOIN over 1m LINEAR fill: 8 keys joined with dim labels lbl_0..lbl_7.
                        final String[] lines = actual.split("\n", -1);
                        Assert.assertEquals("header + 8 keys + trailing empty", 10, lines.length);
                        Assert.assertTrue(lines[1].startsWith("k0\tlbl_0\t"));
                        Assert.assertTrue(lines[8].startsWith("k7\tlbl_7\t"));
                    }
                }
            });
        }
    }

    @Test(timeout = 60_000)
    public void testSingleThreadZeroTaxFastPathAndRuntimeFallback() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);

        // 1. Compile-time PARALLEL(1) on 4-worker pool: single execution box, Workers = 1, 0 Gather, 0 fiber launches.
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        k SYMBOL,
                        v LONG,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO t
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                        'k' || (x % 4),
                        x,
                        x * 1.5
                    FROM long_sequence(800)
                    """, context);

            final String[] parallelOneQueries = {
                    "SELECT /*+ parallel(1) */ ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(PREV)",
                    "SELECT /*+ parallel(1) */ ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(LINEAR)",
                    "SELECT /*+ parallel(1) */ ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(NULL)",
                    "SELECT /*+ parallel(1) */ ts, sum(v), avg(d) FROM t SAMPLE BY 1s FILL(77, 2.5)",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v), avg(d) FROM t SAMPLE BY 1m FILL(PREV) ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v), avg(d) FROM t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k",
            };
            for (String sql : parallelOneQueries) {
                final String plan = rows(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse("unexpected Gather in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Gather"));
                Assert.assertFalse("unexpected Partial in 1-thread plan for " + sql + ":\n" + plan, plan.contains("Partial "));
                Assert.assertEquals("expected single execution box for " + sql + ":\n" + plan, 3, countSeparatorLines(plan));
                assertOperationWorkers(plan, "Fill", 1);

                final String parallelSql = sql.replace("/*+ parallel(1) */ ", "");
                final String expected = rows(compiler, context, parallelSql);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final String actual = rows(factory, context);
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals("expected 0 fiber launches for " + sql, launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // 2. Runtime single-part fallback on a parallel-compiled factory (<= 16_384 buckets -> parts == 1 -> 0 launches),
            //    scaling up to > 35_000 buckets on the SAME factory (even with only 11 input rows!), and back down to 500 buckets -> 0 launches again!
            engine.execute("""
                    CREATE TABLE small_t (
                        ts TIMESTAMP,
                        v LONG,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO small_t
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 50) * 1_000_000L)::TIMESTAMP,
                        x * 5,
                        x * 0.25
                    FROM long_sequence(10)
                    """, context);

            final String dynamicSql = "SELECT ts, sum(v), avg(d) FROM small_t SAMPLE BY 1s FILL(PREV, LINEAR)";
            final String dynamicPlan = rows(compiler, context, "EXPLAIN " + dynamicSql);
            assertOperationWorkers(dynamicPlan, "Fill", 4);

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(dynamicSql, context).getRecordCursorFactory()) {
                // Pass 1: 10 rows spanning 451 buckets (<= 16_384) -> parts == 1 -> host.useOwner() -> 0 launches!
                final String expSmall = expectedSmallT(false);
                final long launchesBeforeSmall = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("small pass", expSmall, rows(factory, context));
                Assert.assertEquals("expected 0 fiber launches when buckets <= 16_384",
                        launchesBeforeSmall, runtime.getLaunchCount(LaunchResult.LAUNCHED));

                // Pass 2: insert 1 row 10 hours later (36_000 buckets > 16_384, only 11 input rows!) -> parallel multi-part execution on the SAME factory!
                engine.execute("INSERT INTO small_t VALUES ('2024-01-01T10:00:00.000000Z', 999, 99.5)", context);
                final String expLarge = serialRows(engine, compiler, context, dynamicSql);
                verifySmallTLarge(expLarge);
                final long launchesBeforeLarge = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("large pass", expLarge, rows(factory, context));
                Assert.assertTrue("expected worker launches when buckets > 16_384",
                        runtime.getLaunchCount(LaunchResult.LAUNCHED) > launchesBeforeLarge);

                // Pass 3: true 0-worker -> 4-worker -> 0-worker scaling on the SAME cached factory over the SAME > 35_000-bucket table!
                try (SqlExecutionContextImpl zeroWorkerCtx = new SqlExecutionContextImpl(engine, 0)) {
                    zeroWorkerCtx.with(context.getSecurityContext(), null, null, -1, null);
                    zeroWorkerCtx.setQueryEngine(QueryEngine.BATCH);
                    final long launches0a = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals("zero-worker context pass 1", expLarge, rows(factory, zeroWorkerCtx));
                    Assert.assertEquals("expected 0 launches on first zero-worker pass",
                            launches0a, runtime.getLaunchCount(LaunchResult.LAUNCHED));

                    // Scale back up to 4 workers on the SAME factory and SAME > 35_000-bucket data -> launches > 0!
                    final long launches4 = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("4-worker scale-up pass", expLarge, rows(factory, context));
                    Assert.assertTrue("expected worker launches on 4-worker scale-up pass",
                            runtime.getLaunchCount(LaunchResult.LAUNCHED) > launches4);

                    // Scale back down to 0 workers on the SAME factory and SAME > 35_000-bucket data -> 0 launches!
                    final long launches0b = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals("zero-worker context pass 2", expLarge, rows(factory, zeroWorkerCtx));
                    Assert.assertEquals("expected 0 launches on second zero-worker pass",
                            launches0b, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }

                // Pass 4: truncate and shrink back to 10 rows / 451 buckets -> 0 launches again!
                engine.execute("TRUNCATE TABLE small_t", context);
                engine.execute("""
                        INSERT INTO small_t
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 50) * 1_000_000L)::TIMESTAMP,
                            x * 5,
                            x * 0.25
                        FROM long_sequence(10)
                        """, context);
                final long launchesBeforeBack = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("shrink back pass", expSmall, rows(factory, context));
                Assert.assertEquals("expected 0 fiber launches after shrinking back <= 16_384",
                        launchesBeforeBack, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            }
        });

        // 3. Compile-time sharedQueryWorkerCount == 0 (no parallel(1) hint): single box, Workers = 1, 0 Gather.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t0 AS (
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP ts,
                            ('k' || (x % 4))::SYMBOL k,
                            x v,
                            x * 1.5 d
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT ts, sum(v), avg(d) FROM t0 SAMPLE BY 1s FILL(PREV)",
                    "SELECT ts, sum(v), avg(d) FROM t0 SAMPLE BY 1s FILL(LINEAR)",
                    "SELECT ts, k, sum(v), avg(d) FROM t0 SAMPLE BY 1m FILL(PREV) ORDER BY ts, k",
                    "SELECT ts, k, sum(v), avg(d) FROM t0 SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k",
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String plan = rows("EXPLAIN " + sql);
                Assert.assertFalse("unexpected Gather with 0 workers for " + sql + ":\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box with 0 workers for " + sql + ":\n" + plan, 3, countSeparatorLines(plan));
                assertOperationWorkers(plan, "Fill", 1);
                final String actual = rows(sql);
                if (q == 0) {
                    // 500 rows every 40s -> 499 * 40 + 1 = 19_961 buckets.
                    final String[] lines = actual.split("\n", -1);
                    Assert.assertEquals(19_963, lines.length);
                    Assert.assertEquals("2024-01-01T00:00:40.000000Z\t1\t1.5", lines[1]);
                    Assert.assertEquals("2024-01-01T00:00:41.000000Z\t1\t1.5", lines[2]);
                    Assert.assertEquals("2024-01-01T05:33:20.000000Z\t500\t750.0", lines[19_961]);
                } else if (q == 1) {
                    final String[] lines = actual.split("\n", -1);
                    Assert.assertEquals(19_963, lines.length);
                    Assert.assertEquals("2024-01-01T00:00:40.000000Z\t1\t1.5", lines[1]);
                    Assert.assertEquals("2024-01-01T00:01:00.000000Z\t1\t2.25", lines[21]);
                    Assert.assertEquals("2024-01-01T05:33:20.000000Z\t500\t750.0", lines[19_961]);
                } else if (q == 2) {
                    // 1m buckets from 00:00 to 05:33 (334 minutes) across all 4 keys (k0..k3).
                    final String[] lines = actual.split("\n", -1);
                    Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk0\tnull\tnull", lines[1]);
                    Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk1\t1\t1.5", lines[2]);
                    Assert.assertEquals("2024-01-01T00:01:00.000000Z\tk0\tnull\tnull", lines[5]);
                    Assert.assertEquals("2024-01-01T00:01:00.000000Z\tk1\t1\t1.5", lines[6]);
                    Assert.assertEquals("2024-01-01T00:01:00.000000Z\tk2\t2\t3.0", lines[7]);
                    Assert.assertEquals("2024-01-01T00:01:00.000000Z\tk3\tnull\tnull", lines[8]);
                    Assert.assertEquals("2024-01-01T05:33:00.000000Z\tk0\t500\t750.0", lines[lines.length - 5]);
                } else {
                    final String[] lines = actual.split("\n", -1);
                    // FILL(LINEAR) extrapolates leading missing buckets backward along the first two points of each key:
                    // k0 has (00:02:00Z, 4, 6.0) and (00:05:00Z, 8, 12.0) -> at 00:00:00Z: (4*5 - 8*2)/3 = 1, (6*5 - 12*2)/3 = 2.0.
                    Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk0\t1\t2.0", lines[1]);
                    Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk1\t1\t1.5", lines[2]);
                    Assert.assertEquals("2024-01-01T05:33:00.000000Z\tk0\t500\t750.0", lines[lines.length - 5]);
                }
            }
            // Verify unkeyed streaming FILL with 0 workers emits first bucket before consuming all rows of t0.
            execute("""
                    CREATE TABLE t_stream AS (
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 2) * 1_000_000L)::TIMESTAMP ts,
                            x v
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String streamSql = "SELECT ts, sum(v) s FROM t_stream WHERE test_latched_counter() SAMPLE BY 1s FILL(PREV)";
            final String streamPlan = rows("EXPLAIN " + streamSql);
            assertOperationWorkers(streamPlan, "Fill", 1);
            Assert.assertFalse("unexpected Sort in streaming FILL plan:\n" + streamPlan, streamPlan.contains("Sort"));
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select(streamSql); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(c.hasNext());
                final int read = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("streaming FILL should emit before scanning all rows, read=" + read, read > 0 && read < 10_000);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testRepeatedExecutionToTopCancellationAndOomRecovery() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE r (
                        ts TIMESTAMP,
                        k SYMBOL,
                        v LONG,
                        d DOUBLE,
                        w VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO r
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                        'k' || (x % 4),
                        x,
                        x * 1.25,
                        'str_' || x
                    FROM long_sequence(900)
                    """, context);

            final String[] queries = {
                    "SELECT ts, sum(v), avg(d), last(w) FROM r WHERE v <= $1 SAMPLE BY 1s FILL(PREV, LINEAR, PREV)",
                    "SELECT ts, k, sum(v), avg(d), last(w) FROM r WHERE v <= $1 SAMPLE BY 1s FILL(PREV, PREV, PREV) ORDER BY ts, k",
            };

            for (String sql : queries) {
                context.getBindVariableService().clear();
                context.getBindVariableService().setLong(0, 900);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // 1. Repeated execution with changing bind vars + cursor.toTop() + early close.
                    for (long bound : new long[]{900, 10, 600, 0, 900}) {
                        context.getBindVariableService().setLong(0, bound);
                        final String expected = serialRows(engine, compiler, context, sql);
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final String pass1 = drain(cursor, factory);
                            TestUtils.assertEquals(sql + " pass1 bound=" + bound, expected, pass1);
                            if (bound == 0) {
                                Assert.assertEquals("ts\t" + (sql.contains("k,") ? "k\t" : "") + "sum\tavg\tlast\n", pass1);
                            } else if (!sql.contains("k,")) {
                                final String[] lines = pass1.split("\n", -1);
                                Assert.assertEquals((bound - 1) * 40 + 3, lines.length);
                                Assert.assertEquals("2024-01-01T00:00:40.000000Z\t1\t1.25\tstr_1", lines[1]);
                            }
                            cursor.toTop();
                            TestUtils.assertEquals(sql + " toTop bound=" + bound, expected, drain(cursor, factory));
                        }
                    }

                    // Early close after 1 row, then full pass.
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setLong(0, 900);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                    }

                    // 2. Mid-fill cancellation via AtomicBooleanCircuitBreaker -> clean abort, 0 leaks, subsequent run succeeds.
                    final AtomicBooleanCircuitBreaker cancelBreaker = new AtomicBooleanCircuitBreaker(engine);
                    final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                    binds.setLong(0, 900);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4)) {
                        cancelCtx.with(context.getSecurityContext(), binds, null, -1, cancelBreaker);
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        boolean cancelled = false;
                        int yielded = 0;
                        try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                if (++yielded == 10) {
                                    cancelBreaker.cancel();
                                }
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected cancellation error, got: " + e.getMessage(), e.isCancellation());
                            cancelled = true;
                        }
                        Assert.assertTrue("expected query cancellation for " + sql, cancelled);
                    }

                    // 3. Tight MemoryTracker OOM on parallel fill (> 20_000 buckets), 0 tracker leak, then clean recovery!
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4_096);
                    try (
                            MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                                    context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY
                            );
                            SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
                    ) {
                        oomCtx.with(context.getSecurityContext(), binds, null, -1, null);
                        oomCtx.setMemoryTracker(tight);
                        oomCtx.setQueryEngine(QueryEngine.BATCH);
                        boolean failed = false;
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                // drain until OOM
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected OOM error, got: " + e.getMessage(), e.isOutOfMemory());
                            failed = true;
                        }
                        Assert.assertTrue("expected OOM for " + sql, failed);
                        Assert.assertEquals("tracker leak after OOM for " + sql, 0, tight.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // Clean recovery on the exact same factory after cancellation + OOM.
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setLong(0, 900);
                    final String expectedAfter = serialRows(engine, compiler, context, sql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(sql + " after cancel+OOM", expectedAfter, rows(factory, context));
                }
            }
        });
    }

    /**
     * 6b: Verifies {@code WHERE test_latched_counter()} early stop under small-{@code LIMIT} streaming on 4 workers,
     * full-scan {@code WHERE test_latched_counter()} without {@code LIMIT}, runtime/subquery {@code FROM..TO} bounds,
     * and planner symmetry for unkeyed {@code SampleByPlan} over a 1-driver shared CTE.
     */
    @Test(timeout = 120_000)
    public void testLatchedCounterEarlyStopRuntimeBoundsAndSharedCteSymmetry() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE lc (
                        ts TIMESTAMP,
                        v LONG,
                        d DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            // Exceed OrderedGather's 16-slot claim window (16 * 2048 = 32_768 rows on 4 workers) so
            // early stop before scanning the whole table is deterministic regardless of worker scheduling.
            final int totalRows = 40_000;
            engine.execute("""
                    INSERT INTO lc
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 2) * 1_000_000L)::TIMESTAMP,
                        x,
                        x * 0.5
                    FROM long_sequence(40_000)
                    """, context);

            // 1. Small LIMIT on 4 workers with WHERE test_latched_counter(): streams on 1 worker and stops early!
            final String limitedSql = "SELECT ts, sum(v) s FROM lc WHERE test_latched_counter() SAMPLE BY 1s FILL(PREV) LIMIT 10";
            final String limitedPlan = rows(compiler, context, "EXPLAIN " + limitedSql);
            assertOperationWorkers(limitedPlan, "Fill", 1);
            TestUtils.assertContains("expected small-LIMIT streaming note:\n" + limitedPlan,
                    limitedPlan, "streams buckets for a small LIMIT");
            final String expectedLimited = """
                    ts\ts
                    2024-01-01T00:00:02.000000Z\t1
                    2024-01-01T00:00:03.000000Z\t1
                    2024-01-01T00:00:04.000000Z\t2
                    2024-01-01T00:00:05.000000Z\t2
                    2024-01-01T00:00:06.000000Z\t3
                    2024-01-01T00:00:07.000000Z\t3
                    2024-01-01T00:00:08.000000Z\t4
                    2024-01-01T00:00:09.000000Z\t4
                    2024-01-01T00:00:10.000000Z\t5
                    2024-01-01T00:00:11.000000Z\t5
                    """;
            TestLatchedCounterFunctionFactory.reset(null);
            final String actualLimited = rows(compiler, context, limitedSql);
            final int rowsReadLimited = TestLatchedCounterFunctionFactory.getCount();
            TestUtils.assertEquals(limitedSql, expectedLimited, actualLimited);
            Assert.assertTrue("expected early stop before scanning all " + totalRows + " rows, got " + rowsReadLimited,
                    rowsReadLimited > 0 && rowsReadLimited < totalRows);

            // 2. Full scan with WHERE test_latched_counter() and NO LIMIT on 4 workers matches serial execution and row count.
            final String fullSql = "SELECT ts, sum(v) s FROM lc WHERE test_latched_counter() SAMPLE BY 1s FILL(PREV)";
            final String fullActual = rows(compiler, context, fullSql);
            TestUtils.assertEquals(fullSql, serialRows(engine, compiler, context, fullSql), fullActual);
            final String[] fullLines = fullActual.split("\n", -1);
            // 40_000 rows every 2s -> 39_999 * 2 + 1 = 79_999 buckets.
            Assert.assertEquals(79_999 + 2, fullLines.length);
            Assert.assertEquals("2024-01-01T00:00:02.000000Z\t1", fullLines[1]);
            Assert.assertEquals("2024-01-01T22:13:20.000000Z\t40000", fullLines[79_999]);

            // 3. Runtime bind and scalar-subquery FROM..TO bounds and fill constants on 4 workers.
            final String subqueryBoundsSql = """
                    SELECT ts, sum(v) s, avg(d) a
                    FROM lc
                    SAMPLE BY 1s
                    FROM (SELECT min(ts) FROM lc)
                    TO (SELECT max(ts) FROM lc)
                    FILL(PREV, LINEAR)
                    """;
            final String subActual = rows(compiler, context, subqueryBoundsSql);
            TestUtils.assertEquals("subquery FROM..TO",
                    serialRows(engine, compiler, context, subqueryBoundsSql),
                    subActual);
            final String[] subLines = subActual.split("\n", -1);
            // Half-open [min, max) = 79_998 buckets.
            Assert.assertEquals(79_998 + 2, subLines.length);
            Assert.assertEquals("2024-01-01T00:00:02.000000Z\t1\t0.5", subLines[1]);
            Assert.assertEquals("2024-01-01T00:00:03.000000Z\t1\t0.75", subLines[2]);

            final String bindBoundsSql = "SELECT ts, sum(v) s, avg(d) a FROM lc SAMPLE BY 1s FROM $1 TO $2 FILL(PREV, 1.5)";
            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp(0, MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            context.getBindVariableService().setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-01T06:00:00.000000Z"));
            final String bindActual = rows(compiler, context, bindBoundsSql);
            TestUtils.assertEquals("bind FROM..TO",
                    serialRows(engine, compiler, context, bindBoundsSql),
                    bindActual);
            final String[] bindLines = bindActual.split("\n", -1);
            Assert.assertEquals(21_600 + 2, bindLines.length);
            Assert.assertEquals("2024-01-01T00:00:00.000000Z\tnull\t1.5", bindLines[1]);
            Assert.assertEquals("2024-01-01T00:00:02.000000Z\t1\t0.5", bindLines[3]);
            Assert.assertEquals("2024-01-01T00:00:03.000000Z\t1\t1.5", bindLines[4]);

            // 4. Genuinely materialized Shared Result CTE feeding unkeyed FILL(LINEAR) + FILL(PREV) on both 4 workers and parallel(1).
            final String sharedCteSql = """
                    WITH base AS (
                        SELECT (v % 500)::LONG grp, sum(v) v, max(ts) ts FROM lc WHERE v <= 10_000 GROUP BY 1
                    ),
                    ordered AS (
                        (SELECT ts, v FROM base ORDER BY ts) TIMESTAMP(ts)
                    )
                    SELECT count(), sum(s) FROM (
                        SELECT ts, sum(v) s FROM ordered SAMPLE BY 1s FILL(LINEAR)
                        UNION ALL
                        SELECT ts, sum(v) s FROM ordered SAMPLE BY 2s FILL(PREV)
                    )
                    """;
            final String sharedPlan4 = rows(compiler, context, "EXPLAIN " + sharedCteSql);
            TestUtils.assertContains("expected Shared Result in 4-worker CTE plan:\n" + sharedPlan4,
                    sharedPlan4, "Shared Result");
            assertOperationWorkers(sharedPlan4, "Fill", 4);
            final String sharedExpected = serialRows(engine, compiler, context, sharedCteSql);
            TestUtils.assertEquals("4-worker shared CTE unkeyed LINEAR+PREV",
                    sharedExpected, rows(compiler, context, sharedCteSql));

            final String sharedCteOneThreadSql = """
                    WITH base AS (
                        SELECT (v % 500)::LONG grp, sum(v) v, max(ts) ts FROM lc WHERE v <= 10_000 GROUP BY 1
                    ),
                    ordered AS (
                        (SELECT ts, v FROM base ORDER BY ts) TIMESTAMP(ts)
                    )
                    SELECT /*+ parallel(1) */ count(), sum(s) FROM (
                        SELECT ts, sum(v) s FROM ordered SAMPLE BY 1s FILL(LINEAR)
                        UNION ALL
                        SELECT ts, sum(v) s FROM ordered SAMPLE BY 2s FILL(PREV)
                    )
                    """;
            final String sharedPlan1 = rows(compiler, context, "EXPLAIN " + sharedCteOneThreadSql);
            TestUtils.assertContains("expected Shared Result in 1-thread CTE plan:\n" + sharedPlan1,
                    sharedPlan1, "Shared Result");
            Assert.assertFalse("unexpected Gather in 1-thread shared CTE plan:\n" + sharedPlan1,
                    sharedPlan1.contains("Gather"));
            assertOperationWorkers(sharedPlan1, "Fill", 1);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sharedCteOneThreadSql, context).getRecordCursorFactory()) {
                final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("1-thread shared CTE unkeyed LINEAR+PREV",
                        sharedExpected, rows(factory, context));
                Assert.assertEquals("expected 0 fiber launches on parallel(1) shared CTE",
                        launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            }

            // 5. 1-driver serial upstream (LIMIT subquery) feeding FILL under 4 workers verifies -ea invariants hold.
            for (String serialUpstreamSql : new String[]{
                    "SELECT ts, sum(v) s FROM (SELECT ts, v FROM lc WHERE test_latched_counter() LIMIT 500) SAMPLE BY 1s FILL(PREV)",
                    "SELECT ts, sum(v) s FROM (SELECT ts, v FROM lc WHERE test_latched_counter() LIMIT 500) SAMPLE BY 1s FILL(LINEAR)",
            }) {
                final String actual = rows(compiler, context, serialUpstreamSql);
                TestUtils.assertEquals(serialUpstreamSql,
                        serialRows(engine, compiler, context, serialUpstreamSql),
                        actual);
                final String[] lines = actual.split("\n", -1);
                // 500 rows every 2s -> 999 buckets.
                Assert.assertEquals(999 + 2, lines.length);
                Assert.assertEquals("2024-01-01T00:00:02.000000Z\t1", lines[1]);
                Assert.assertEquals("2024-01-01T00:16:40.000000Z\t500", lines[999]);
            }
        });
    }

    /**
     * 6d: Verifies 1-thread {@code BatchRounds} keyed {@code FILL} full lifecycle ({@code toTop()}, changing binds,
     * empty input, {@code FROM..TO}, OOM, cancellation), {@code WINDOW} over parallel unkeyed {@code FILL}, and a
     * WAL table combining Parquet + native partitions with {@code ALTER TABLE ADD COLUMN} after data exists.
     */
    @Test(timeout = 120_000)
    public void testOneThreadBatchRoundsLifecycleWindowAndWalParquetAlter() throws Exception {
        // Part 1: 1-thread BatchRounds keyed FILL lifecycle under PARALLEL(1) on 4-worker pool (0 fiber launches).
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE k1 (
                        ts TIMESTAMP,
                        k SYMBOL,
                        v LONG,
                        d DOUBLE,
                        w VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO k1
                    SELECT
                        ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                        'k' || (x % 4),
                        x,
                        x * 1.25,
                        'w_' || x
                    FROM long_sequence(600)
                    """, context);

            final String[] keyedOneThreadQueries = {
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) sv, last(w) lw FROM k1 WHERE v <= $1 SAMPLE BY 1m FILL(PREV, PREV) ORDER BY ts, k",
                    "SELECT /*+ parallel(1) */ ts, k, sum(v) sv, avg(d) ad FROM k1 WHERE v <= $1 SAMPLE BY 1m FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T08:00:00.000000Z' FILL(LINEAR) ORDER BY ts, k",
            };
            for (String sql : keyedOneThreadQueries) {
                final String parallelSql = sql.replace("/*+ parallel(1) */ ", "");
                context.getBindVariableService().clear();
                context.getBindVariableService().setLong(0, 600);
                final String plan = rows(compiler, context, "EXPLAIN " + sql);
                Assert.assertFalse("unexpected Gather in 1T keyed plan:\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box in 1T keyed plan:\n" + plan, 3, countSeparatorLines(plan));
                assertOperationWorkers(plan, "Fill", 1);

                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Changing binds (including 0 = empty input!) + toTop() + 0 fiber launches!
                    for (long bound : new long[]{600, 0, 50, 600}) {
                        context.getBindVariableService().setLong(0, bound);
                        final String expected = rows(compiler, context, parallelSql);
                        final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final String actual = drain(cursor, factory);
                            TestUtils.assertEquals(sql + " bound=" + bound, expected, actual);
                            if (bound == 0) {
                                if (sql.contains("FROM '2024")) {
                                    Assert.assertEquals("ts\tk\tsv\tad\n", actual);
                                } else {
                                    Assert.assertEquals("ts\tk\tsv\tlw\n", actual);
                                }
                            } else if (bound == 50 && !sql.contains("FROM '2024")) {
                                final String[] lines = actual.split("\n", -1);
                                Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk0\tnull\t", lines[1]);
                                Assert.assertEquals("2024-01-01T00:00:00.000000Z\tk1\t1\tw_1", lines[2]);
                            }
                            cursor.toTop();
                            TestUtils.assertEquals(sql + " toTop bound=" + bound, expected, drain(cursor, factory));
                        }
                        Assert.assertEquals("expected 0 launches on 1T BatchRounds keyed FILL",
                                launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    }

                    // Mid-fill cancellation on 1T BatchRounds keyed FILL.
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                    binds.setLong(0, 600);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 0)) {
                        cancelCtx.with(context.getSecurityContext(), binds, null, -1, breaker);
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        boolean cancelled = false;
                        int yielded = 0;
                        try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                if (++yielded == 5) {
                                    breaker.cancel();
                                }
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isCancellation());
                            cancelled = true;
                        }
                        Assert.assertTrue("expected cancellation on 1T keyed FILL", cancelled);
                    }

                    // Tight MemoryTracker OOM on 1T BatchRounds keyed FILL -> 0 tracker leak + clean recovery!
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024);
                    try (
                            MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                                    context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY
                            );
                            SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 0)
                    ) {
                        oomCtx.with(context.getSecurityContext(), binds, null, -1, null);
                        oomCtx.setMemoryTracker(tight);
                        oomCtx.setQueryEngine(QueryEngine.BATCH);
                        boolean failed = false;
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                // drain until OOM
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            failed = true;
                        }
                        Assert.assertTrue("expected OOM on 1T keyed FILL", failed);
                        Assert.assertEquals("tracker leak after 1T keyed OOM", 0, tight.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // Clean recovery after cancel + OOM.
                    context.getBindVariableService().setLong(0, 600);
                    final String expAfter = rows(compiler, context, parallelSql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("1T keyed FILL recovery", expAfter, rows(factory, context));
                }
            }

            // Part 2: WINDOW over parallel unkeyed FILL on 4 workers.
            final String windowOverFillSql = """
                    SELECT
                        ts,
                        sv,
                        sum(sv) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS roll_sum,
                        lag(sv) OVER (ORDER BY ts) AS prev_sv
                    FROM (
                        SELECT ts, sum(v) AS sv
                        FROM k1
                        SAMPLE BY 1s
                        FILL(PREV)
                    )
                    """;
            final String windowActual = rows(compiler, context, windowOverFillSql);
            TestUtils.assertEquals("WINDOW over parallel unkeyed FILL",
                    serialRows(engine, compiler, context, windowOverFillSql),
                    windowActual);
            final String[] winLines = windowActual.split("\n", -1);
            // 600 rows every 40s -> 599 * 40 + 1 = 23_961 buckets.
            Assert.assertEquals(23_961 + 2, winLines.length);
            Assert.assertEquals("2024-01-01T00:00:40.000000Z\t1\t1.0\tnull", winLines[1]);
            Assert.assertEquals("2024-01-01T00:00:41.000000Z\t1\t2.0\t1", winLines[2]);
            Assert.assertEquals("2024-01-01T00:00:45.000000Z\t1\t6.0\t1", winLines[6]);
            Assert.assertEquals("2024-01-01T00:01:20.000000Z\t2\t7.0\t1", winLines[41]);
        });

        // Part 3: WAL table with Parquet partition + ALTER TABLE ADD COLUMN after data exists on 4 workers!
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-fill-wal-4", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration walConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE wal_pq (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG,
                            d DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """, context);
                // Day 1 partition (will be converted to Parquet BEFORE adding columns extra_d, extra_s!).
                engine.execute("""
                        INSERT INTO wal_pq
                        SELECT
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                            'k' || (x % 4),
                            x * 10,
                            x * 1.5
                        FROM long_sequence(500)
                        """, context);
                drainWalQueue(engine);
                engine.execute("ALTER TABLE wal_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00.000000Z'", context);
                drainWalQueue(engine);

                // Add new columns AFTER Day 1 Parquet data exists, then insert Day 2 native partition!
                engine.execute("ALTER TABLE wal_pq ADD COLUMN extra_d DOUBLE", context);
                engine.execute("ALTER TABLE wal_pq ADD COLUMN extra_s VARCHAR", context);
                drainWalQueue(engine);
                engine.execute("""
                        INSERT INTO wal_pq
                        SELECT
                            ('2024-01-02T00:00:00.000000Z'::TIMESTAMP + (x * 40) * 1_000_000L)::TIMESTAMP,
                            'k' || (x % 4),
                            (500 + x) * 10,
                            (500 + x) * 1.5,
                            x * 0.25,
                            'added_' || x
                        FROM long_sequence(500)
                        """, context);
                drainWalQueue(engine);

                final String[] walParquetQueries = {
                        // Unkeyed parallel FILL spanning Day 1 (Parquet, missing extra cols) -> Day 2 (native, populated extra cols)
                        "SELECT ts, sum(v), avg(d), avg(extra_d), last(extra_s) FROM wal_pq SAMPLE BY 10s FILL(PREV, LINEAR, LINEAR, 'missing')",
                        // Keyed parallel FILL across Parquet + native + ALTER ADD COLUMN
                        "SELECT ts, k, sum(v), last(extra_s) FROM wal_pq SAMPLE BY 1m FILL(PREV, 'missing') ORDER BY ts, k",
                        "SELECT ts, k, sum(v), avg(extra_d) FROM wal_pq SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k",
                };
                for (int q = 0; q < walParquetQueries.length; q++) {
                    final String sql = walParquetQueries[q];
                    final String actual = rows(compiler, context, sql);
                    TestUtils.assertEquals("WAL+Parquet+ALTER " + sql,
                            serialRows(engine, compiler, context, sql),
                            actual);
                    if (q == 0) {
                        final String[] lines = actual.split("\n", -1);
                        // Day 1 starts 2024-01-01T00:00:40Z (v=10, d=1.5, extra_d=null, extra_s=null)
                        // Day 2 ends 2024-01-02T05:33:20Z (v=10000, d=1500.0, extra_d=125.0, extra_s='added_500')
                        Assert.assertEquals("2024-01-01T00:00:40.000000Z\t10\t1.5\tnull\t", lines[1]);
                        Assert.assertEquals("2024-01-01T00:00:50.000000Z\t10\t1.875\tnull\tmissing", lines[2]);
                        Assert.assertEquals("2024-01-02T05:33:20.000000Z\t10000\t1500.0\t125.0\tadded_500", lines[lines.length - 2]);
                    }
                }
            }, walConfig, LOG);
        });
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-fill-par-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, pool.getFiberRuntime()), configuration, LOG);
        });
    }

    private static void assertOperationWorkers(String plan, String operation, int expectedWorkers) {
        final boolean hasSeg = plan.contains("| Seg |");
        final int opCol = hasSeg ? 3 : 2;
        final int workersCol = hasSeg ? 5 : 4;
        for (String line : plan.split("\n")) {
            if (line.startsWith("|") && line.contains(operation) && !line.contains("Operation")) {
                final String[] cols = line.split("\\|");
                if (cols.length > workersCol) {
                    final String op = cols[opCol].trim();
                    if (op.endsWith(operation)) {
                        final int workers = Integer.parseInt(cols[workersCol].trim());
                        Assert.assertEquals("unexpected Workers for " + operation + " in plan:\n" + plan, expectedWorkers, workers);
                        return;
                    }
                }
            }
        }
        Assert.fail("operation '" + operation + "' not found in plan:\n" + plan);
    }

    private static long countSeparatorLines(String plan) {
        final int tableEnd = plan.indexOf("\n\n");
        final String table = tableEnd > 0 ? plan.substring(0, tableEnd) : plan;
        return table.lines().filter(line -> line.startsWith("----")).count();
    }

    private static String drain(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink);
        return sink.toString();
    }

    private static boolean hasBetween(String plan, String upperOp, String lowerOp, String forbidden) {
        boolean inside = false;
        for (String line : plan.split("\n")) {
            if (!line.startsWith("|")) {
                continue;
            }
            if (!inside) {
                if (line.contains(upperOp)) {
                    inside = true;
                }
            } else {
                if (line.contains(lowerOp)) {
                    return false;
                }
                if (line.contains(forbidden)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return drain(cursor, factory);
        }
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static String serialRows(CairoEngine db, SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0)) {
            serialCtx.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, null);
            serialCtx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, serialCtx).getRecordCursorFactory()) {
                return rows(factory, serialCtx);
            }
        }
    }

    private String rows(String sql) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return rows(compiler, sqlExecutionContext, sql);
        }
    }

    private static String expectedLimitTableSlice(int startBucket, int endBucketExclusive, String mode) {
        final StringSink sink = new StringSink();
        sink.put("ts\tsum\tavg\n");
        final long baseUs = 1_704_067_200_000_000L + 40_000_000L; // 2024-01-01T00:00:40Z
        for (int b = startBucket; b < endBucketExclusive; b++) {
            final long ts = baseUs + b * 1_000_000L;
            MicrosFormatUtils.appendDateTimeUSec(sink, ts);
            final int x = b / 40 + 1;
            final int rem = b % 40;
            if (rem == 0) {
                sink.put('\t').put(x * 3L).put('\t').put(x * 0.5).put('\n');
            } else {
                switch (mode) {
                    case "PREV" -> sink.put('\t').put(x * 3L).put('\t').put(x * 0.5).put('\n');
                    case "LINEAR" -> {
                        final long sumVal = (long) (x * 3L + (3.0 / 40.0) * rem);
                        final double avgVal = x * 0.5 + (0.5 / 40.0) * rem;
                        sink.put('\t').put(sumVal).put('\t').put(avgVal).put('\n');
                    }
                    case "NULL" -> sink.put("\tnull\tnull\n");
                    case "CONST" -> sink.put("\t99\t1.5\n");
                    default -> throw new AssertionError(mode);
                }
            }
        }
        return sink.toString();
    }

    private static String expectedSmallT(boolean includeExtra) {
        final StringSink sink = new StringSink();
        sink.put("ts\tsum\tavg\n");
        final long baseUs = 1_704_067_200_000_000L + 50_000_000L; // 2024-01-01T00:00:50Z
        final int buckets = includeExtra ? 35_951 : 451;
        for (int b = 0; b < buckets; b++) {
            MicrosFormatUtils.appendDateTimeUSec(sink, baseUs + b * 1_000_000L);
            if (b <= 450) {
                final int x = b / 50 + 1;
                final int rem = b % 50;
                final long sumVal = x * 5L;
                final double avgVal = rem == 0
                        ? x * 0.25
                        : ((x * 0.25) * (50 - rem) + ((x + 1) * 0.25) * rem) / 50.0;
                sink.put('\t').put(sumVal).put('\t').put(avgVal).put('\n');
            }
        }
        return sink.toString();
    }

    private static void verifyDstHourFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        // 2024-03-30T22:00Z -> 2024-10-27T05:00Z: 210 days (1+30+31+30+31+31+30+26) * 24h + 7h + 1 = 5_048 buckets.
        Assert.assertEquals(5_048 + 2, lines.length);
        // Spring-forward: 6 UTC hours between 2024-03-30T22:00Z (10, 1.0) and 2024-03-31T04:00Z (70, 7.0).
        Assert.assertEquals("2024-03-30T22:00:00.000000Z\t10\t1.0", lines[1]);
        Assert.assertEquals("2024-03-30T23:00:00.000000Z\t10\t2.0", lines[2]);
        Assert.assertEquals("2024-03-31T00:00:00.000000Z\t10\t3.0", lines[3]);
        Assert.assertEquals("2024-03-31T01:00:00.000000Z\t10\t4.0", lines[4]);
        Assert.assertEquals("2024-03-31T02:00:00.000000Z\t10\t5.0", lines[5]);
        Assert.assertEquals("2024-03-31T03:00:00.000000Z\t10\t6.0", lines[6]);
        Assert.assertEquals("2024-03-31T04:00:00.000000Z\t70\t7.0", lines[7]);
        // Fall-back: 7 UTC hours between 2024-10-26T22:00Z (20, 2.0) and 2024-10-27T05:00Z (90, 9.0).
        Assert.assertEquals("2024-10-26T22:00:00.000000Z\t20\t2.0", lines[5_041]);
        Assert.assertEquals("2024-10-27T00:00:00.000000Z\t20\t4.0", lines[5_043]);
        Assert.assertEquals("2024-10-27T05:00:00.000000Z\t90\t9.0", lines[5_048]);
    }

    private static void verifyEmptyFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        // SAMPLE BY FROM..TO on an empty table emits 0 rows (header + trailing empty line).
        Assert.assertEquals(2, lines.length);
    }

    private static void verifyOneRowFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(21_600 + 2, lines.length);
        Assert.assertEquals("2024-01-01T00:00:00.000000Z\tnull\tnull\tone_const", lines[1]);
        Assert.assertEquals("2024-01-01T02:59:59.000000Z\tnull\tnull\tone_const", lines[10_800]);
        Assert.assertEquals("2024-01-01T03:00:00.000000Z\t42\t3.5\tonly", lines[10_801]);
        // FILL(LINEAR) holds the last observed value on trailing buckets after the final observation.
        Assert.assertEquals("2024-01-01T03:00:01.000000Z\t42\t3.5\tone_const", lines[10_802]);
        Assert.assertEquals("2024-01-01T05:59:59.000000Z\t42\t3.5\tone_const", lines[21_600]);
    }

    private static void verifySmallTLarge(String actual) {
        final String[] lines = actual.split("\n", -1);
        // 00:00:50Z .. 10:00:00Z inclusive = 35_951 buckets.
        Assert.assertEquals(35_951 + 2, lines.length);
        Assert.assertEquals("2024-01-01T00:00:50.000000Z\t5\t0.25", lines[1]);
        Assert.assertEquals("2024-01-01T00:08:20.000000Z\t50\t2.5", lines[451]);
        Assert.assertEquals("2024-01-01T10:00:00.000000Z\t999\t99.5", lines[35_951]);
    }

    private static void verifyTConstFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(39_961 + 2, lines.length);
        Assert.assertEquals("2024-03-31T00:00:40.000000Z\t10\t1.25\tval_1", lines[1]);
        Assert.assertEquals("2024-03-31T00:00:41.000000Z\t999\t1.25\tfallback", lines[2]);
        Assert.assertEquals("2024-03-31T11:06:40.000000Z\t10000\t1250.0\tval_1000", lines[39_961]);
    }

    private static void verifyTLinearFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(39_961 + 2, lines.length);
        Assert.assertEquals("2024-03-31T00:00:40.000000Z\t10\t1.25", lines[1]);
        // Halfway between x=1 (10, 1.25) and x=2 (20, 2.5) at +20s -> (15, 1.875).
        Assert.assertEquals("2024-03-31T00:01:00.000000Z\t15\t1.875", lines[21]);
        Assert.assertEquals("2024-03-31T00:01:20.000000Z\t20\t2.5", lines[41]);
        Assert.assertEquals("2024-03-31T11:06:40.000000Z\t10000\t1250.0", lines[39_961]);
    }

    private static void verifyTNullFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(39_961 + 2, lines.length);
        Assert.assertEquals("2024-03-31T00:00:40.000000Z\t10\t1.25\tval_1", lines[1]);
        Assert.assertEquals("2024-03-31T00:00:41.000000Z\tnull\tnull\t", lines[2]);
        Assert.assertEquals("2024-03-31T00:01:20.000000Z\t20\t2.5\tval_2", lines[41]);
        Assert.assertEquals("2024-03-31T11:06:40.000000Z\t10000\t1250.0\tval_1000", lines[39_961]);
    }

    private static void verifyTPrevFill(String actual) {
        final String[] lines = actual.split("\n", -1);
        Assert.assertEquals(39_961 + 2, lines.length);
        Assert.assertEquals("2024-03-31T00:00:40.000000Z\t10\t1.25\tval_1", lines[1]);
        Assert.assertEquals("2024-03-31T00:00:41.000000Z\t10\t1.25\tval_1", lines[2]);
        Assert.assertEquals("2024-03-31T11:06:40.000000Z\t10000\t1250.0\tval_1000", lines[39_961]);
    }

    private static void verifyTinyExpandRows(String actual) {
        final String[] lines = actual.split("\n", -1);
        // Half-open [00:00:00, 12:00:00) -> 43_200 buckets.
        Assert.assertEquals(43_200 + 2, lines.length);
        Assert.assertEquals("2024-01-01T00:00:00.000000Z\tnull\tnull\tgap", lines[1]);
        Assert.assertEquals("2024-01-01T00:58:19.000000Z\tnull\tnull\tgap", lines[3_500]);
        Assert.assertEquals("2024-01-01T00:58:20.000000Z\t100\t2.5\trow_1", lines[3_501]);
        // Halfway between row_1 (3500s, d=2.5) and row_2 (7000s, d=5.0) at 5250s -> d=3.75.
        Assert.assertEquals("2024-01-01T01:27:30.000000Z\t100\t3.75\tgap", lines[5_251]);
        Assert.assertEquals("2024-01-01T09:43:20.000000Z\t1000\t25.0\trow_10", lines[35_001]);
        Assert.assertEquals("2024-01-01T09:43:21.000000Z\t1000\t25.0\tgap", lines[35_002]);
        Assert.assertEquals("2024-01-01T11:59:59.000000Z\t1000\t25.0\tgap", lines[43_200]);
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
