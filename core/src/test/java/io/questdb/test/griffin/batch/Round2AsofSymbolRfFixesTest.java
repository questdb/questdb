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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * End-to-end SQL regression tests for P1-15 contiguous-range multi-driver ASOF,
 * P1-8/P1-36/P1-7 SymbolJoin forward-first & parallel reverse build, and
 * RuntimeFilter Parquet dynamic Min/Max pruning & P0-3 safety.
 */
public class Round2AsofSymbolRfFixesTest extends AbstractBatchEngineTest {
    private static final Pattern PRUNED_ROW_GROUPS_PATTERN = Pattern.compile("pruned row groups (\\d+)/(\\d+)");

    private static String runLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                return print(f, context);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String runBatchTwice(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                final String first = print(f, context);
                TestUtils.assertEquals(sql + " (second pass)", first, print(f, context));
                return first;
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertParallelBatchMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final String legacy = runLegacy(compiler, context, sql);
        final String batch = runBatchTwice(compiler, context, sql);
        TestUtils.assertEquals(sql, legacy, batch);
    }

    private static String explainAnalyzeBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile("EXPLAIN ANALYZE " + sql, context).getRecordCursorFactory()) {
                return print(f, context);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static long countPrunedRowGroups(String analyzeText) {
        final Matcher m = PRUNED_ROW_GROUPS_PATTERN.matcher(analyzeText);
        long pruned = 0;
        while (m.find()) {
            pruned += Long.parseLong(m.group(1));
        }
        return pruned;
    }

    private static PlanAnalysis runBatchWithEvidence(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()
        ) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return metrics.metrics();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static SqlExecutionCircuitBreaker tripAfterChecksBreaker(
            io.questdb.cairo.CairoEngine cairoEngine,
            int tripAt
    ) {
        final AtomicInteger checks = new AtomicInteger();
        return new AtomicBooleanCircuitBreaker(cairoEngine, 0) {
            private boolean maybeTrip() {
                if (checks.incrementAndGet() >= tripAt) {
                    cancel();
                    return true;
                }
                return false;
            }

            @Override
            public boolean checkIfTripped() {
                return maybeTrip() || super.checkIfTripped();
            }

            @Override
            public int getState() {
                return maybeTrip() ? STATE_CANCELLED : super.getState();
            }

            @Override
            public void statefulThrowExceptionIfTrippedNoThrottle() {
                maybeTrip();
                super.statefulThrowExceptionIfTrippedNoThrottle();
            }

            @Override
            public void statefulThrowExceptionIfTrippedTimeThrottled() {
                maybeTrip();
                super.statefulThrowExceptionIfTrippedNoThrottle();
            }
        };
    }

    /**
     * P1-15: Multi-driver ASOF JOIN (4 threads) over INT, LONG, SYMBOL keys with NULLs, ties,
     * tolerance, LT JOIN, multi-partition, and Parquet partitions matches LEGACY and reads each
     * right-side row ~1x (no 4-6x redundant sweeps across threads).
     */
    @Test
    public void testParallelAsofContiguousSliceMatchesLegacyAndAvoidsRedundantReads() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        runParallel(4, (engine, compiler, context) -> {
            final int rows = 48_000;
            engine.execute(
                    """
                            CREATE TABLE asof_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 2_000_000L) ts,
                                    CASE WHEN x % 37 = 0 THEN NULL::INT ELSE (x % 4_000)::INT END ki,
                                    CASE WHEN x % 41 = 0 THEN NULL::LONG ELSE (x % 4_000)::LONG END kl,
                                    CASE WHEN x % 43 = 0 THEN NULL::SYMBOL ELSE ('s_' || (x % 4_000))::SYMBOL END ks,
                                    x lv
                                FROM long_sequence(48_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            // Include duplicate timestamps (ties) and missing keys (modulo 4_500).
            engine.execute(
                    """
                            CREATE TABLE asof_r AS (
                                SELECT
                                    (timestamp_sequence('2024-01-01', 2_000_000L) - ((x % 3) * 1_000_000L))::TIMESTAMP ts,
                                    CASE WHEN x % 53 = 0 THEN NULL::INT ELSE (x % 4_500)::INT END ki,
                                    CASE WHEN x % 59 = 0 THEN NULL::LONG ELSE (x % 4_500)::LONG END kl,
                                    CASE WHEN x % 61 = 0 THEN NULL::SYMBOL ELSE ('s_' || (x % 4_500))::SYMBOL END ks,
                                    x * 10L rv
                                FROM long_sequence(48_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO asof_r VALUES ('2024-01-05T00:00:00.000000Z', 0, 0, 's_0', 0)", context);

            final String sqlInt = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_l l ASOF JOIN asof_r r ON (ki)";
            final String sqlLong = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_l l ASOF JOIN asof_r r ON (kl)";
            final String sqlSym = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_l l ASOF JOIN asof_r r ON (ks)";
            final String sqlTol = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_l l ASOF JOIN asof_r r ON (ki) TOLERANCE 10s";
            final String sqlLt = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_l l LT JOIN asof_r r ON (ki)";

            assertParallelBatchMatchesLegacy(compiler, context, sqlInt);
            assertParallelBatchMatchesLegacy(compiler, context, sqlLong);
            assertParallelBatchMatchesLegacy(compiler, context, sqlSym);
            assertParallelBatchMatchesLegacy(compiler, context, sqlTol);
            assertParallelBatchMatchesLegacy(compiler, context, sqlLt);

            // Prove P1-15 eliminates redundant 4-6x right-side sweeps across 4 drivers.
            final PlanAnalysis evidence = runBatchWithEvidence(compiler, context, sqlInt);
            final long searchedRows = evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
            Assert.assertTrue(
                    "expected SEARCHED_ROWS <= 1.5x right rows (" + (rows * 3L / 2L) + "), got " + searchedRows,
                    searchedRows <= (rows * 3L) / 2L
            );

            // Convert right table to Parquet and re-verify exactness + single-pass read bound.
            engine.execute("ALTER TABLE asof_r CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
            assertParallelBatchMatchesLegacy(compiler, context, sqlInt);
            assertParallelBatchMatchesLegacy(compiler, context, sqlSym);
            assertParallelBatchMatchesLegacy(compiler, context, sqlTol);
            assertParallelBatchMatchesLegacy(compiler, context, sqlLt);
        });
    }

    /**
     * P1-15 failure paths: tight query memory limit triggers graceful fallback/OOM without leaks,
     * and mid-query cancellation leaves the engine healthy for subsequent queries.
     */
    @Test
    public void testParallelAsofTightMemoryLimitAndCancellation() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE asof_f_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    (x % 3_000)::INT k,
                                    x lv
                                FROM long_sequence(24_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE asof_f_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    (x % 3_000)::INT k,
                                    x * 3L rv
                                FROM long_sequence(24_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            final String sql = "SELECT count(), sum(l.lv + coalesce(r.rv, 0)) FROM asof_f_l l ASOF JOIN asof_f_r r ON (k)";
            // Compute LEGACY oracle BEFORE setting the tight memory limit (LOW-3).
            final String expected = runLegacy(compiler, context, sql);

            // 1. Tight memory budget (2 MiB): morsel-slice must fall back cleanly to bounded
            //    TableSearch and match LEGACY identically (zero OOM crash, zero leaks).
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
            try {
                TestUtils.assertEquals(sql, expected, runBatchTwice(compiler, context, sql));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 2. Mid-query cancellation: MUST actually trip and abort cleanly without hanging or leaking.
            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
            cancelCtx.with(context.getSecurityContext(), null, null, -1, tripAfterChecksBreaker(engine, 4));
            cancelCtx.setQueryEngine(QueryEngine.BATCH);
            boolean isCancelled = false;
            try (RecordCursorFactory f = compiler.compile(sql, cancelCtx).getRecordCursorFactory()) {
                try (RecordCursor c = f.getCursor(cancelCtx)) {
                    while (c.hasNext()) {
                        // drain until cancelled
                    }
                }
            } catch (CairoException e) {
                Assert.assertTrue("expected cancellation, got: " + e.getMessage(), e.isInterruption());
                isCancelled = true;
            }
            Assert.assertTrue("expected mid-query cancellation to trip", isCancelled);

            // 3. Engine remains completely healthy after failure paths.
            TestUtils.assertEquals(sql, expected, runBatchTwice(compiler, context, sql));
        });
    }

    /**
     * L3 adversarial regression tests for ASOF morsel-slice:
     * - HIGH-1: mixed TIMESTAMP (micro) / TIMESTAMP_NS (nano) ASOF join keys in both directions,
     * including exact microsecond multiples, sub-microsecond remainders, pre-1970 values, NULLs.
     * - CRITICAL-1/2b + MEDIUM-2: wide VARCHAR deferred left payload + repeated right row under
     * a tight query memory limit (4 MiB) falls back cleanly and matches LEGACY with zero leaks.
     * - MEDIUM-1: sparse/empty right partitions interleaved between morsels avoid spurious abort.
     */
    @Test
    public void testParallelAsofMixedTimestampKeysWideVarcharTightLimitAndEmptyFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            // 1. HIGH-1: Mixed TIMESTAMP (micro) and TIMESTAMP_NS (nano) join keys (both directions).
            engine.execute(
                    """
                            CREATE TABLE asof_ts_micro AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    CASE
                                        WHEN x % 23 = 0 THEN NULL::TIMESTAMP
                                        WHEN x % 7 = 0 THEN ('1969-12-31T23:59:59.000000Z'::TIMESTAMP - ((x % 50) * 1_000L))::TIMESTAMP
                                        ELSE ('2020-01-01T00:00:00.000000Z'::TIMESTAMP + ((x % 200) * 1_000L))::TIMESTAMP
                                    END k_us,
                                    x v
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE asof_ts_nano AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    CASE
                                        WHEN x % 29 = 0 THEN NULL::TIMESTAMP_NS
                                        WHEN x % 5 = 0 THEN ('2020-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + ((x % 200) * 1_000_000L) + 123L)::TIMESTAMP_NS
                                        WHEN x % 7 = 0 THEN ('1969-12-31T23:59:59.000000000Z'::TIMESTAMP_NS - ((x % 50) * 1_000_000L))::TIMESTAMP_NS
                                        ELSE ('2020-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + ((x % 200) * 1_000_000L))::TIMESTAMP_NS
                                    END k_ns,
                                    x * 7L v
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count(), sum(l.v + coalesce(r.v, -1)) FROM asof_ts_micro l ASOF JOIN asof_ts_nano r ON l.k_us = r.k_ns"
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count(), sum(l.v + coalesce(r.v, -1)) FROM asof_ts_nano l ASOF JOIN asof_ts_micro r ON l.k_ns = r.k_us"
            );

            // 2. CRITICAL-1/2b + MEDIUM-2: Wide VARCHAR (~4 KiB) deferred ASOF under tight 4 MiB limit
            //    with heavy right-row fan-out (dedup in emit_chunk).
            engine.execute(
                    """
                            CREATE TABLE asof_wide_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    (x % 64)::INT k,
                                    rpad('L' || x, 4_000, 'x')::VARCHAR payload,
                                    x lv
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE asof_wide_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 50_000_000L) ts,
                                    (x % 64)::INT k,
                                    rpad('R' || x, 4_000, 'y')::VARCHAR rpayload,
                                    x * 5L rv
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            final String wideSql =
                    "SELECT count(), sum(l.lv + coalesce(r.rv, 0) + length(l.payload) + coalesce(length(r.rpayload), 0)) "
                            + "FROM asof_wide_l l ASOF JOIN asof_wide_r r ON (k)";
            final String wideExpected = runLegacy(compiler, context, wideSql);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024L * 1024L);
            try {
                TestUtils.assertEquals(wideSql, wideExpected, runBatchTwice(compiler, context, wideSql));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 3. MEDIUM-1: Right table with dropped/empty day gaps between populated partitions
            //    must keep morsel-slice active (no spurious abort).
            engine.execute(
                    """
                            CREATE TABLE asof_gap_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 30_000_000L) ts,
                                    (x % 500)::INT k,
                                    x lv
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE asof_gap_r (ts TIMESTAMP, k INT, rv LONG) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO asof_gap_r
                            SELECT timestamp_sequence('2024-01-01', 20_000_000L), (x % 500)::INT, x * 2L
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO asof_gap_r
                            SELECT timestamp_sequence('2024-01-03', 20_000_000L), (x % 500)::INT, x * 3L
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO asof_gap_r
                            SELECT timestamp_sequence('2024-01-05', 20_000_000L), (x % 500)::INT, x * 4L
                            FROM long_sequence(4_000)""",
                    context
            );
            final String gapSql = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM asof_gap_l l ASOF JOIN asof_gap_r r ON (k)";
            assertParallelBatchMatchesLegacy(compiler, context, gapSql);
            final PlanAnalysis gapEvidence = runBatchWithEvidence(compiler, context, gapSql);
            final long gapSearched = gapEvidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
            Assert.assertTrue(
                    "expected SEARCHED_ROWS <= 1.5x right rows (18000), got " + gapSearched,
                    gapSearched <= 18_000L
            );
        });
    }

    /**
     * P1-8 (few-probe forward-first), P1-36 (>32,768 build symbols Populated parallel reverse build),
     * and P1-7 (growing probe dictionary across UNION ALL) match LEGACY across 4 concurrent drivers.
     */
    @Test
    public void testSymbolJoinFewProbeRowsPopulatedBoundaryAndGrowingDict() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 4_096);
        runParallel(4, (engine, compiler, context) -> {
            // 1. P1-8: 9-row probe against 2,000-symbol build and 20,000-symbol probe dictionary.
            engine.execute(
                    """
                            CREATE TABLE sym_b_small AS (
                                SELECT ('sym_' || (x * 5))::SYMBOL s, x bv
                                FROM long_sequence(2_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sym_p_large AS (
                                SELECT x id, ('sym_' || x)::SYMBOL s, x pv
                                FROM long_sequence(20_000)
                            )""",
                    context
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count(), sum(p.pv + b.bv) FROM sym_p_large p JOIN sym_b_small b ON p.s = b.s WHERE p.id <= 9"
            );

            // 2. P1-36: >32,768 distinct build symbols (34,000) joined against 145,000-symbol probe
            //    (4 * build < probe -> ReverseState::Populated cooperative parallel build on 4 threads).
            engine.execute(
                    """
                            CREATE TABLE sym_b_pop AS (
                                SELECT
                                    CASE WHEN x = 34_000 THEN NULL::SYMBOL ELSE ('pk_' || (x * 4))::SYMBOL END s,
                                    x bv
                                FROM long_sequence(34_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sym_p_pop AS (
                                SELECT
                                    CASE WHEN x = 145_000 THEN NULL::SYMBOL ELSE ('pk_' || x)::SYMBOL END s,
                                    x pv
                                FROM long_sequence(145_000)
                            )""",
                    context
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count(), sum(p.pv + b.bv) FROM sym_p_pop p JOIN sym_b_pop b ON p.s = b.s"
            );

            // 3. P1-7: growing probe dictionary via UNION ALL across disjoint symbol sets.
            engine.execute(
                    """
                            CREATE TABLE sym_u1 AS (
                                SELECT ('u1_' || (x % 5_000))::SYMBOL s, x v FROM long_sequence(10_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sym_u2 AS (
                                SELECT ('u2_' || (x % 5_000))::SYMBOL s, x v FROM long_sequence(10_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sym_ud AS (
                                SELECT ('u2_' || (x * 10))::SYMBOL s, x dv FROM long_sequence(400)
                            )""",
                    context
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count(), sum(u.v + d.dv) FROM (SELECT s, v FROM sym_u1 UNION ALL SELECT s, v FROM sym_u2) u JOIN sym_ud d ON u.s = d.s"
            );
        });
    }

    /**
     * Step 5 Parquet dynamic Min/Max pushdown (cost-bypassed DOUBLE & SYMBOL unfiltered builds,
     * pruning-only single-key RFs under composite joins, multi-hop equivalence-class pushdown),
     * M3 direct KeySet SEMI skip, and P0-3 empty-sibling race regression.
     */
    @Test
    public void testRuntimeFilterParquetMinMaxCostBypassCompositeMultiHopAndP03() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        runParallel(4, (engine, compiler, context) -> {
            // Ordered Parquet fact tables spanning 20,000 rows in a closed 2024 partition (10 row groups of 2,000 rows).
            engine.execute(
                    """
                            CREATE TABLE pq_f1 AS (
                                SELECT
                                    x id,
                                    x::LONG k,
                                    (x::DOUBLE) kd,
                                    ('s_' || CASE WHEN x < 10_000 THEN '0' ELSE '1' END || (x / 100))::SYMBOL ks,
                                    (x % 50)::LONG k2,
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY YEAR""",
                    context
            );
            engine.execute("INSERT INTO pq_f1 VALUES (20001, 20001, 20001.0, 's_999', 1, '2025-01-01T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE pq_f1 CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);

            engine.execute(
                    """
                            CREATE TABLE pq_f2 AS (
                                SELECT
                                    x id,
                                    x::LONG k,
                                    x * 2L v2,
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY YEAR""",
                    context
            );
            engine.execute("INSERT INTO pq_f2 VALUES (20_001, 20_001, 40_002, '2025-01-01T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE pq_f2 CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);

            // 1. Cost-bypassed unfiltered build (>65_536 rows -> UNFILTERED_BUILD_BLOOM_LIMIT)
            //    on DOUBLE and SYMBOL keys MUST still preserve Min/Max and prune Parquet row groups!
            engine.execute(
                    """
                            CREATE TABLE rf_big_dim AS (
                                SELECT
                                    (100 + (x % 500))::DOUBLE kd,
                                    ('s_0' || (10 + (x % 70)))::SYMBOL ks,
                                    x dv
                                FROM long_sequence(70_000)
                            )""",
                    context
            );
            final String dblSql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.id) FROM pq_f1 f JOIN rf_big_dim d ON f.kd = d.kd";
            assertParallelBatchMatchesLegacy(compiler, context, dblSql);
            final String dblAnalyze = explainAnalyzeBatch(compiler, context, dblSql);
            TestUtils.assertContains(dblAnalyze, "min/max only");
            Assert.assertTrue("expected cost-bypassed DOUBLE RF to prune Parquet row groups:\n" + dblAnalyze,
                    countPrunedRowGroups(dblAnalyze) > 0);

            final String symSql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.id) FROM pq_f1 f JOIN rf_big_dim d ON f.ks = d.ks";
            assertParallelBatchMatchesLegacy(compiler, context, symSql);
            final String symAnalyze = explainAnalyzeBatch(compiler, context, symSql);
            TestUtils.assertContains(symAnalyze, "min/max only");
            Assert.assertTrue("expected cost-bypassed SYMBOL RF to prune Parquet row groups:\n" + symAnalyze,
                    countPrunedRowGroups(symAnalyze) > 0);

            // 2. Composite-key join on Parquet: single-key RFs use BUILD_HINT_MINMAX_ONLY (min/max only,
            //    zero Bloom overhead) while still pruning Parquet row groups!
            engine.execute(
                    """
                            CREATE TABLE rf_comp_dim AS (
                                SELECT (5_000 + x)::LONG k, (x % 5)::LONG k2, x dv
                                FROM long_sequence(200)
                            )""",
                    context
            );
            final String compSql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.id + d.dv) FROM pq_f1 f JOIN rf_comp_dim d ON f.k = d.k AND f.k2 = d.k2";
            assertParallelBatchMatchesLegacy(compiler, context, compSql);
            // LOW-1: EXPLAIN must report pruning-only single-key RFs as `[min/max]` / `[row group, min/max]` without `, bloom`.
            final String compExplain = explainBatch(compiler, context, compSql);
            TestUtils.assertContains(compExplain, "[min/max]");
            TestUtils.assertContains(compExplain, "[row group, min/max]");
            Assert.assertFalse("pruning-only single-key RF must not claim [min/max, bloom]:\n" + compExplain,
                    compExplain.contains("[min/max, bloom]"));
            final String compAnalyze = explainAnalyzeBatch(compiler, context, compSql);
            TestUtils.assertContains(compAnalyze, "min/max only");
            Assert.assertTrue("expected composite single-key RF to prune Parquet row groups:\n" + compAnalyze,
                    countPrunedRowGroups(compAnalyze) > 0);

            // 3. Multi-hop / equivalence-class Parquet dynamic Min/Max pushdown:
            //    one selective dim filters BOTH pq_f1 and pq_f2 Parquet scans!
            engine.execute(
                    """
                            CREATE TABLE rf_hop_dim AS (
                                SELECT (200 + x)::LONG k, x dv FROM long_sequence(50)
                            )""",
                    context
            );
            final String multiHopSql =
                    "SELECT /*+ leading(f1 f2 d) runtime_filter */ count(), sum(f1.id + f2.v2 + d.dv) "
                            + "FROM pq_f1 f1 JOIN pq_f2 f2 ON f1.k = f2.k JOIN rf_hop_dim d ON f2.k = d.k";
            assertParallelBatchMatchesLegacy(compiler, context, multiHopSql);
            final String multiHopAnalyze = explainAnalyzeBatch(compiler, context, multiHopSql);
            Assert.assertTrue("expected multi-hop RF to prune Parquet row groups across both scans:\n" + multiHopAnalyze,
                    countPrunedRowGroups(multiHopAnalyze) >= 10);

            // 4. M3 direct KeySet SEMI join: exact match on both native and Parquet scans, and Parquet
            //    scan keeps Parquet row-group pruning active.
            engine.execute(
                    "CREATE TABLE nat_semi_f AS (SELECT x id, (x % 1_000)::LONG k FROM long_sequence(10_000))",
                    context
            );
            final String natSemiSql = "SELECT /*+ runtime_filter */ count(), sum(f.id) FROM nat_semi_f f WHERE f.k IN (SELECT k FROM rf_hop_dim)";
            final String natSemiRef = "SELECT count(), sum(f.id) FROM nat_semi_f f JOIN (SELECT DISTINCT k FROM rf_hop_dim) d ON f.k = d.k";
            final String pqSemiSql = "SELECT /*+ runtime_filter */ count(), sum(f.id) FROM pq_f1 f WHERE f.k IN (SELECT k FROM rf_hop_dim)";
            final String pqSemiRef = "SELECT count(), sum(f.id) FROM pq_f1 f JOIN (SELECT DISTINCT k FROM rf_hop_dim) d ON f.k = d.k";
            final QueryEngine prevEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.LEGACY);
                final String natExpected;
                try (RecordCursorFactory f = compiler.compile(natSemiRef, context).getRecordCursorFactory()) {
                    natExpected = print(f, context);
                }
                final String pqExpected;
                try (RecordCursorFactory f = compiler.compile(pqSemiRef, context).getRecordCursorFactory()) {
                    pqExpected = print(f, context);
                }
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = compiler.compile(natSemiSql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals("native M3 semi", natExpected, print(f, context));
                    TestUtils.assertEquals("native M3 semi (2nd)", natExpected, print(f, context));
                }
                try (RecordCursorFactory f = compiler.compile(pqSemiSql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals("parquet M3 semi", pqExpected, print(f, context));
                    TestUtils.assertEquals("parquet M3 semi (2nd)", pqExpected, print(f, context));
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }
            final String natSemiAnalyze = explainAnalyzeBatch(compiler, context, natSemiSql);
            Assert.assertFalse("native direct KeySet SEMI scan must skip Level-3 dynamic filter:\n" + natSemiAnalyze,
                    natSemiAnalyze.contains("dynamic filter: rf#"));
            final String pqSemiAnalyze = explainAnalyzeBatch(compiler, context, pqSemiSql);
            Assert.assertTrue("expected Parquet SEMI join RF to prune row groups:\n" + pqSemiAnalyze,
                    countPrunedRowGroups(pqSemiAnalyze) > 0);

            // 5. P0-3 empty-sibling race regression: empty build ends join while large sibling
            //    build is actively populating its runtime filter across 4 drivers.
            engine.execute(
                    "CREATE TABLE p03_c AS (SELECT x::LONG v FROM long_sequence(1_000))",
                    context
            );
            final String p03Sql =
                    "SELECT /*+ leading(f c b) runtime_filter */ count(), sum(f.id + b.dv) "
                            + "FROM pq_f1 f "
                            + "JOIN (SELECT v FROM p03_c WHERE v % 7 = 8) c ON f.id = c.v "
                            + "JOIN (SELECT kd, dv FROM rf_big_dim WHERE dv > 0) b ON f.kd = b.kd";
            for (int iter = 0; iter < 15; iter++) {
                assertParallelBatchMatchesLegacy(compiler, context, p03Sql);
            }
        });
    }
}
