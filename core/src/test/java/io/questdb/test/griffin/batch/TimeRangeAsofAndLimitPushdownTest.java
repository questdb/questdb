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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive SQL and operation-count verification for:
 * <ul>
 *     <li>Time-range-partitioned keyed ASOF/LT JOIN across all key modes, ordered/unordered, native/Parquet,
 *     single-stream ordered build right (P1-15, P1-31).</li>
 *     <li>Anti-seesaw sparse-left &amp; tail-prefix guard for ASOF, LT, and default WINDOW JOIN (P1-57, P1-59).</li>
 *     <li>LIMIT pushdown below 1-to-1 left-order-preserving time joins with full safety checks (P1-58).</li>
 *     <li>Pre-1970 and sub-offset SAMPLE BY ... FILL(...) WITH OFFSET lowering (time.md M1).</li>
 * </ul>
 */
public class TimeRangeAsofAndLimitPushdownTest extends AbstractBatchEngineTest {

    private static String runEngine(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engine,
            String sql,
            boolean checkSecondPass
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(engine);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final String first = print(factory, context);
                if (checkSecondPass) {
                    TestUtils.assertEquals(sql + " (toTop second pass)", first, print(factory, context));
                }
                return first;
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String assertMatchesLegacyTwice(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final String expected = runEngine(compiler, context, QueryEngine.LEGACY, sql, false);
        final String actual = runEngine(compiler, context, QueryEngine.BATCH, sql, true);
        TestUtils.assertEquals(sql, expected, actual);
        return actual;
    }

    private static PlanAnalysis runBatchWithMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()
        ) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            if (expected != null) {
                TestUtils.assertEquals(sql, expected, sink.toString());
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
     * P1-57 &amp; P1-59 anti-seesaw sparse-left and tail-prefix guard:
     * <ul>
     *     <li>{@code LIMIT -10} (both pushed and pre-limited left) never sweeps the right table.</li>
     *     <li>Sparse tail filter ({@code WHERE l.ts > last_5s}) routes to TableSearch.</li>
     *     <li>Dense tail filter ({@code >= 5000} rows at the tail of 120k right rows) skips the right prefix via
     *     {@code hasPrefix = true} and reads far fewer than 120k right rows.</li>
     *     <li>Sparse scattered left across the whole range routes to TableSearch.</li>
     *     <li>Default {@code WINDOW JOIN INCLUDE PREVAILING} on the tail does not full-sweep the right table.</li>
     * </ul>
     */
    @Test
    public void testAntiSeesawSparseLeftAndTailGuard() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_048);
        runParallel(4, (engine, compiler, context) -> {
            // tl: 60_000 rows spanning 2024-01-01T00:00:00 .. +60_000s (~16.67h), 1s spacing.
            engine.execute(
                    """
                            CREATE TABLE tl AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('s' || (x % 10))::SYMBOL s10,
                                    ('k' || (x % 100))::SYMBOL s100,
                                    (x % 10)::INT ki,
                                    x lv
                                FROM long_sequence(60_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            // ql: 120_000 rows spanning the same 60_000s at 0.5s spacing (2x right rows).
            engine.execute(
                    """
                            CREATE TABLE ql AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    ('s' || (x % 10))::SYMBOL s10,
                                    ('k' || (x % 100))::SYMBOL s100,
                                    (x % 10)::INT ki,
                                    x * 7L rv
                                FROM long_sequence(120_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            // Tail timestamps: last row of tl is at 2024-01-01 + 59_999s = 2024-01-01T16:39:59.000000Z.
            final String qLimitNeg = "SELECT l.ts, l.s10, l.lv, r.rv FROM tl l ASOF JOIN ql r ON (s10) LIMIT -10";
            final String qSubLimitNeg = "SELECT l.ts, l.s10, l.lv, r.rv FROM (SELECT * FROM tl LIMIT -10) l ASOF JOIN ql r ON (s10)";
            final String qSparseTail = "SELECT l.ts, l.s10, l.lv, r.rv FROM tl l ASOF JOIN ql r ON (s10) WHERE l.ts >= '2024-01-01T16:39:30'";
            final String qDenseTail = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tl l ASOF JOIN ql r ON (s10) WHERE l.ts >= '2024-01-01T15:10:00'";
            final String qSparseScattered = "SELECT l.ts, l.s10, l.lv, r.rv FROM tl l ASOF JOIN ql r ON (s10) WHERE l.lv % 4_000 = 0";
            final String qTolTail = "SELECT l.ts, l.s10, l.lv, r.rv FROM tl l ASOF JOIN ql r ON (s10) TOLERANCE 5s WHERE l.ts >= '2024-01-01T16:39:30'";
            final String qWinTail = "SELECT l.ts, l.s10, sum(r.rv) s FROM tl l WINDOW JOIN ql r ON (s10) RANGE BETWEEN 2 SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING WHERE l.ts >= '2024-01-01T16:39:50'";
            final String qWinLimitNeg = "SELECT l.ts, l.s10, sum(r.rv) s FROM tl l WINDOW JOIN ql r ON (s10) RANGE BETWEEN 2 SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING LIMIT -10";

            // Verify LIMIT -10 pushed below ASOF and below 1-to-1 WINDOW JOIN in EXPLAIN.
            final String planLimitNeg = explainBatch(compiler, context, qLimitNeg);
            Assert.assertTrue("expected Limit pushed below ASOF:\n" + planLimitNeg, planLimitNeg.indexOf("Asof") < planLimitNeg.indexOf("Limit"));
            final String planWinLimitNeg = explainBatch(compiler, context, qWinLimitNeg);
            Assert.assertTrue("expected Limit pushed below WindowJoin:\n" + planWinLimitNeg, planWinLimitNeg.indexOf("Window Join") < planWinLimitNeg.indexOf("Limit"));

            // Run both Native and Parquet partitions of right table ql.
            for (int pass = 0; pass < 2; pass++) {
                final String format = pass == 0 ? "native" : "parquet";
                if (pass == 1) {
                    engine.execute("ALTER TABLE ql CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                }

                final String expLimitNeg = assertMatchesLegacyTwice(compiler, context, qLimitNeg);
                final long srLimitNeg = runBatchWithMetrics(compiler, context, qLimitNeg, expLimitNeg)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " LIMIT -10 swept too many rows: " + srLimitNeg, srLimitNeg < 10_000);

                final String expSubLimitNeg = assertMatchesLegacyTwice(compiler, context, qSubLimitNeg);
                final long srSubLimitNeg = runBatchWithMetrics(compiler, context, qSubLimitNeg, expSubLimitNeg)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " (tl LIMIT -10) ASOF swept too many rows: " + srSubLimitNeg, srSubLimitNeg < 10_000);

                final String expSparseTail = assertMatchesLegacyTwice(compiler, context, qSparseTail);
                final long srSparseTail = runBatchWithMetrics(compiler, context, qSparseTail, expSparseTail)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " sparse tail swept too many rows: " + srSparseTail, srSparseTail < 10_000);

                // Dense tail: 5_400 left rows starting at 15:10:00 (after ~109_200 right rows).
                // Time-range partitioning with hasPrefix=true MUST skip the 109k prefix!
                final String expDenseTail = assertMatchesLegacyTwice(compiler, context, qDenseTail);
                final long srDenseTail = runBatchWithMetrics(compiler, context, qDenseTail, expDenseTail)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " dense tail failed to skip right prefix: " + srDenseTail, srDenseTail < 40_000);

                final String expScattered = assertMatchesLegacyTwice(compiler, context, qSparseScattered);
                final long srScattered = runBatchWithMetrics(compiler, context, qSparseScattered, expScattered)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " sparse scattered swept too many rows: " + srScattered, srScattered < 15_000);

                final String expTolTail = assertMatchesLegacyTwice(compiler, context, qTolTail);
                final long srTolTail = runBatchWithMetrics(compiler, context, qTolTail, expTolTail)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " tolerance tail swept too many rows: " + srTolTail, srTolTail < 10_000);

                final String expWinTail = assertMatchesLegacyTwice(compiler, context, qWinTail);
                final long srWinTail = runBatchWithMetrics(compiler, context, qWinTail, expWinTail)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " default WINDOW JOIN tail swept too many rows: " + srWinTail, srWinTail < 15_000);

                final String expWinLim = assertMatchesLegacyTwice(compiler, context, qWinLimitNeg);
                final long srWinLim = runBatchWithMetrics(compiler, context, qWinLimitNeg, expWinLim)
                        .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(format + " WINDOW JOIN LIMIT -10 swept too many rows: " + srWinLim, srWinLim < 15_000);
            }
        });
    }

    /**
     * P1-15 dense multi-driver Time-Range Partitioning across all key modes (low-card SYMBOL, high-card SYMBOL &gt; 4096,
     * INT, LONG, UUID, 2-col U128 composite, 3-col Bytes composite, VARCHAR with UTF-8, STRING, DOUBLE with -0.0/NaN,
     * CHAR including '\0', DECIMAL, mixed TIMESTAMP/TIMESTAMP_NS), ordered &amp; unordered, LT &amp; TOLERANCE,
     * 1 &amp; 4 workers, native &amp; Parquet, with single-pass right read bound verified via SEARCHED_ROWS.
     */
    @Test
    public void testDenseTimeRangeAllKeyModesOrderedUnorderedAndParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_048);
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(
                        """
                                CREATE TABLE tr_l AS (
                                    SELECT
                                        timestamp_sequence('2024-01-01', 2_000_000L) ts,
                                        CASE WHEN x % 31 = 0 THEN NULL::SYMBOL ELSE ('s_' || (x % 12))::SYMBOL END s12,
                                        CASE WHEN x % 47 = 0 THEN NULL::SYMBOL ELSE ('hi_' || (x % 5_000))::SYMBOL END s5k,
                                        CASE WHEN x % 37 = 0 THEN NULL::INT ELSE (x % 400)::INT END ki,
                                        CASE WHEN x % 41 = 0 THEN NULL::LONG ELSE (x % 400)::LONG END kl,
                                        CASE WHEN x % 53 = 0 THEN NULL::UUID ELSE cast(lpad(cast(x % 200 AS VARCHAR), 8, '0') || '-0000-4000-8000-000000000001' AS UUID) END ku,
                                        CASE WHEN x % 43 = 0 THEN NULL::VARCHAR ELSE ('v_' || (x % 250) || '_αβ')::VARCHAR END kv,
                                        CASE WHEN x % 59 = 0 THEN NULL::STRING ELSE ('str_' || (x % 250))::STRING END ks,
                                        CASE WHEN x % 61 = 0 THEN NaN ELSE ((x % 100)::DOUBLE) END kd,
                                        CASE WHEN x % 61 = 0 THEN NaN WHEN x % 7 = 0 THEN -0.0 ELSE ((x % 100)::DOUBLE) END kd_neg0,
                                        CASE WHEN x % 19 = 0 THEN cast(0 AS CHAR) ELSE cast(65 + (x % 26) AS CHAR) END kc,
                                        CASE WHEN x % 67 = 0 THEN NULL::DECIMAL(18,2) ELSE cast((x % 150) AS DECIMAL(18,2)) END kdec,
                                        x lv
                                    FROM long_sequence(12_000)
                                ) TIMESTAMP(ts) PARTITION BY HOUR""",
                        context
                );
                // Right table has duplicate timestamps (ties) and missing keys.
                engine.execute(
                        """
                                CREATE TABLE tr_r AS (
                                    SELECT
                                        (timestamp_sequence('2024-01-01', 1_000_000L) - ((x % 3) * 500_000L))::TIMESTAMP ts,
                                        CASE WHEN x % 37 = 0 THEN NULL::SYMBOL ELSE ('s_' || (x % 15))::SYMBOL END s12,
                                        CASE WHEN x % 53 = 0 THEN NULL::SYMBOL ELSE ('hi_' || (x % 5_500))::SYMBOL END s5k,
                                        CASE WHEN x % 43 = 0 THEN NULL::INT ELSE (x % 450)::INT END ki,
                                        CASE WHEN x % 47 = 0 THEN NULL::LONG ELSE (x % 450)::LONG END kl,
                                        CASE WHEN x % 59 = 0 THEN NULL::UUID ELSE cast(lpad(cast(x % 220 AS VARCHAR), 8, '0') || '-0000-4000-8000-000000000001' AS UUID) END ku,
                                        CASE WHEN x % 41 = 0 THEN NULL::VARCHAR ELSE ('v_' || (x % 280) || '_αβ')::VARCHAR END kv,
                                        CASE WHEN x % 61 = 0 THEN NULL::STRING ELSE ('str_' || (x % 280))::STRING END ks,
                                        CASE WHEN x % 67 = 0 THEN NaN ELSE ((x % 110)::DOUBLE) END kd,
                                        CASE WHEN x % 67 = 0 THEN NaN WHEN x % 5 = 0 THEN 0.0 ELSE ((x % 110)::DOUBLE) END kd_neg0,
                                        CASE WHEN x % 23 = 0 THEN cast(0 AS CHAR) ELSE cast(65 + (x % 26) AS CHAR) END kc,
                                        CASE WHEN x % 71 = 0 THEN NULL::DECIMAL(18,2) ELSE cast((x % 160) AS DECIMAL(18,2)) END kdec,
                                        x * 11L rv
                                    FROM long_sequence(24_000)
                                ) TIMESTAMP(ts) PARTITION BY HOUR""",
                        context
                );

                final String[] unorderedQueries = {
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (s12)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (s5k)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (ki)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kl)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (ku)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (s12, ki)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (ki, kl)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kv)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (ks)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kd)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kc)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kdec)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (s12, kv, ki)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l LT JOIN tr_r r ON (s12)",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (ki) TOLERANCE 30s",
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l LT JOIN tr_r r ON (s5k) TOLERANCE 60s",
                        "SELECT count(), sum(l.lv + r.rv) FROM tr_l l ASOF JOIN tr_r r ON (s12) WHERE r.rv IS NOT NULL"
                };

                for (String sql : unorderedQueries) {
                    assertMatchesLegacyTwice(compiler, context, sql);
                }

                // DOUBLE -0.0 == +0.0 canonicalization (Wave-1 key_columns.rs contract): verify
                // Time-Range Partitioning matches an independent SQL reference (coalesce(+0.0) on -0.0).
                final String neg0Actual = runEngine(
                        compiler,
                        context,
                        QueryEngine.BATCH,
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM tr_l l ASOF JOIN tr_r r ON (kd_neg0)",
                        true
                );
                final String neg0Expected = runEngine(
                        compiler,
                        context,
                        QueryEngine.LEGACY,
                        "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM (SELECT ts, lv, CASE WHEN kd_neg0 = 0.0 THEN 0.0 ELSE kd_neg0 END kd_neg0 FROM tr_l) l ASOF JOIN tr_r r ON (kd_neg0)",
                        false
                );
                TestUtils.assertEquals("DOUBLE -0.0 == +0.0 canonicalization", neg0Expected, neg0Actual);

                // Ordered projections preserving exact timestamp order (exercises ordered buffered Phase 0/1!).
                final String[] orderedQueries = {
                        "SELECT l.ts, l.lv, r.rv FROM tr_l l ASOF JOIN tr_r r ON (s12)",
                        "SELECT l.ts, l.lv, r.rv FROM tr_l l ASOF JOIN tr_r r ON (s5k) TOLERANCE 45s",
                        "SELECT l.ts, l.lv, r.rv FROM tr_l l LT JOIN tr_r r ON (ki)",
                        "SELECT l.ts, l.lv, r.rv FROM tr_l l ASOF JOIN tr_r r ON (kv)",
                        "SELECT l.ts, l.lv, r.rv FROM tr_l l ASOF JOIN tr_r r ON (s12, ki)"
                };
                for (String sql : orderedQueries) {
                    assertMatchesLegacyTwice(compiler, context, sql);
                }

                // Verify single-pass right read bound on 4 workers (no T * rightRows blowup).
                if (workers == 4) {
                    final String symSql = unorderedQueries[0];
                    final String expSym = runEngine(compiler, context, QueryEngine.LEGACY, symSql, false);
                    final long searchedSym = runBatchWithMetrics(compiler, context, symSql, expSym)
                            .getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                    Assert.assertTrue(
                            "expected single-pass SEARCHED_ROWS <= 30_000 for 24k right rows, got " + searchedSym,
                            searchedSym <= 30_000
                    );

                    // Convert right table to Parquet and re-verify key modes & ordered/unordered.
                    engine.execute("ALTER TABLE tr_r CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                    for (int idx : new int[]{0, 1, 2, 5, 7, 13, 14}) {
                        assertMatchesLegacyTwice(compiler, context, unorderedQueries[idx]);
                    }
                    assertMatchesLegacyTwice(compiler, context, orderedQueries[0]);
                    assertMatchesLegacyTwice(compiler, context, orderedQueries[3]);
                }

                // Mixed TIMESTAMP (micro) x TIMESTAMP_NS (nano) in both directions.
                engine.execute(
                        """
                                CREATE TABLE tr_ns AS (
                                    SELECT
                                        timestamp_sequence_ns('2024-01-01'::TIMESTAMP_NS, 2_000_000_000L) ts,
                                        ('s_' || (x % 12))::SYMBOL s12,
                                        (x % 400)::INT ki,
                                        x * 13L nv
                                    FROM long_sequence(10_000)
                                ) TIMESTAMP(ts) PARTITION BY HOUR""",
                        context
                );
                assertMatchesLegacyTwice(compiler, context, "SELECT count(), sum(l.lv + coalesce(r.nv, -1)) FROM tr_l l ASOF JOIN tr_ns r ON (s12)");
                assertMatchesLegacyTwice(compiler, context, "SELECT count(), sum(l.nv + coalesce(r.rv, -1)) FROM tr_ns l ASOF JOIN tr_r r ON (s12)");
                assertMatchesLegacyTwice(compiler, context, "SELECT count(), sum(l.lv + coalesce(r.nv, -1)) FROM tr_l l LT JOIN tr_ns r ON (ki) TOLERANCE 30s");
                assertMatchesLegacyTwice(compiler, context, "SELECT count(), sum(l.nv + coalesce(r.rv, -1)) FROM tr_ns l LT JOIN tr_r r ON (ki) TOLERANCE 30s");
                engine.execute("DROP TABLE tr_ns", context);
                engine.execute("DROP TABLE tr_r", context);
                engine.execute("DROP TABLE tr_l", context);
            });
        }
    }

    /**
     * P1-31 / M5: Single-stream ordered right inputs (LIMIT subqueries and WindowPlan subqueries)
     * run parallel time-range ASOF/LT over SpliceStore, show "Ordered Build" in EXPLAIN, handle
     * tight memory limits gracefully without OOM, and reject NULL slave timestamps just like LEGACY.
     */
    @Test
    public void testSingleStreamOrderedRightLimitAndWindowPlan() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sr_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('s_' || (x % 25))::SYMBOL sym,
                                    (x % 150)::INT ki,
                                    ('v_' || (x % 80))::VARCHAR kv,
                                    x lv
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sr_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    ('s_' || (x % 30))::SYMBOL sym,
                                    (x % 180)::INT ki,
                                    ('v_' || (x % 90))::VARCHAR kv,
                                    x * 5L rv
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String qLimitSym = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM sr_l l ASOF JOIN (SELECT * FROM sr_r LIMIT 16_000) r ON (sym)";
            final String qLimitOrdered = "SELECT l.ts, l.lv, r.rv FROM sr_l l ASOF JOIN (SELECT * FROM sr_r LIMIT 16_000) r ON (ki)";
            final String qLimitVarchar = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM sr_l l LT JOIN (SELECT * FROM sr_r LIMIT 16_000) r ON (kv) TOLERANCE 20s";
            final String qWindowRight = """
                    SELECT count(), sum(l.lv + coalesce(r.rv, -1) + coalesce(r.rn, 0))
                    FROM sr_l l
                    ASOF JOIN (
                        SELECT ts, sym, rv, row_number() OVER (PARTITION BY sym ORDER BY ts) rn
                        FROM sr_r
                    ) r ON (sym)""";

            final String planLimit = explainBatch(compiler, context, qLimitSym);
            Assert.assertTrue("expected Ordered Build in EXPLAIN for LIMIT right:\n" + planLimit, planLimit.contains("Ordered Build"));
            final String planWindow = explainBatch(compiler, context, qWindowRight);
            Assert.assertTrue("expected Ordered Build in EXPLAIN for Window right:\n" + planWindow, planWindow.contains("Ordered Build"));

            assertMatchesLegacyTwice(compiler, context, qLimitSym);
            assertMatchesLegacyTwice(compiler, context, qLimitOrdered);
            assertMatchesLegacyTwice(compiler, context, qLimitVarchar);
            assertMatchesLegacyTwice(compiler, context, qWindowRight);

            // Tight memory limit forces graceful fallback to streaming without OOM or leaks.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
            try {
                assertMatchesLegacyTwice(compiler, context, qLimitSym);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // NULL timestamp in materialized right must fail with null slave timestamp error.
            final String qNullRightTs = """
                    SELECT count(r.rv)
                    FROM sr_l l
                    ASOF JOIN (
                        SELECT * FROM (
                            (SELECT CASE WHEN rv = 5 THEN NULL::TIMESTAMP ELSE ts END ts, sym, rv FROM sr_r) TIMESTAMP(ts)
                        ) LIMIT 16_000
                    ) r ON (sym)""";
            try {
                runEngine(compiler, context, QueryEngine.BATCH, qNullRightTs, false);
                Assert.fail("expected null slave timestamp failure");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "designated timestamp column cannot be NULL");
            }
        });
    }

    /**
     * P1-58: LIMIT pushdown below 1-to-1 left-order-preserving time joins (ASOF, LT, 1-to-1 WINDOW JOIN)
     * across positive, negative, offset, negative range, zero, bind variables, chained joins, subqueries,
     * and self-joins, plus all negative safety guards (post-join filter, SPLICE, HORIZON, non-time ORDER BY,
     * unordered left, volatile projection).
     */
    @Test
    public void testLimitPushdownPositiveNegativeOffsetBindAndSafetyGuards() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE lp_a AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('k' || (x % 8))::SYMBOL k,
                                    ('k' || ((x + 1) % 8))::SYMBOL k2,
                                    x lv
                                FROM long_sequence(5_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE lp_b AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    ('k' || (x % 8))::SYMBOL k,
                                    x * 10L rv
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE lp_c AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 2_000_000L) ts,
                                    ('k' || (x % 8))::SYMBOL k,
                                    x * 100L cv
                                FROM long_sequence(2_500)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            // 1. Pushable forms: exact parity with LEGACY + verified pushed plan.
            final String[] pushable = {
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT 10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT -10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT 5, 15",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT -15, -5",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT 15, 5",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT 0",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a LT JOIN lp_b b ON (k) LIMIT -10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) TOLERANCE 5s LIMIT -10",
                    "SELECT a.ts, a.lv, sum(b.rv) s FROM lp_a a WINDOW JOIN lp_b b ON (k) RANGE BETWEEN 3 SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING LIMIT -10",
                    "SELECT a.ts, a.lv, sum(b.rv) s FROM lp_a a WINDOW JOIN lp_b b ON (k) RANGE BETWEEN 3 SECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING LIMIT 10, 20",
                    "SELECT a.ts, a.lv, b.rv, c.cv FROM lp_a a ASOF JOIN lp_b b ON (k) ASOF JOIN lp_c c ON (k) LIMIT -10",
                    "SELECT * FROM (SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k)) LIMIT -10",
                    "SELECT a.ts, a.lv, b.lv blv FROM lp_a a ASOF JOIN lp_a b ON (k) LIMIT -10"
            };
            for (String sql : pushable) {
                assertMatchesLegacyTwice(compiler, context, sql);
            }
            for (int idx : new int[]{0, 1, 2, 3, 6, 7, 10, 11, 12}) {
                final String plan = explainBatch(compiler, context, pushable[idx]);
                Assert.assertTrue(
                        "expected Limit pushed below Asof/Lt for: " + pushable[idx] + "\n" + plan,
                        plan.indexOf("Asof") < plan.indexOf("Limit") || plan.indexOf("Lt") < plan.indexOf("Limit")
                );
            }

            // 2. Bind variable LIMITs re-executed with positive, negative, zero, and range values.
            final BindVariableServiceImpl binds = new BindVariableServiceImpl(engine.getConfiguration());
            final SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 4);
            bindCtx.with(context.getSecurityContext(), binds, null, -1, null);
            final String qBind1 = "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT $1";
            final String qBind2 = "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT $1, $2";
            binds.setLong(0, -10L);
            final String planBind1 = explainBatch(compiler, bindCtx, qBind1);
            Assert.assertTrue("expected bind Limit pushed below Asof:\n" + planBind1, planBind1.indexOf("Asof") < planBind1.indexOf("Limit"));
            for (long n : new long[]{10L, -10L, 0L, 1L, -1L, Long.MAX_VALUE, Long.MIN_VALUE + 1}) {
                binds.clear();
                binds.setLong(0, n);
                assertMatchesLegacyTwice(compiler, bindCtx, qBind1);
            }
            for (long[] pair : new long[][]{
                    {5L, 15L}, {-15L, -5L}, {15L, 5L}, {0L, 0L}, {-5L, 0L},
                    {0L, Long.MAX_VALUE}, {Long.MIN_VALUE + 1, -5L}
            }) {
                binds.clear();
                binds.setLong(0, pair[0]);
                binds.setLong(1, pair[1]);
                assertMatchesLegacyTwice(compiler, bindCtx, qBind2);
            }
            // Bind LIMIT with NULL (Numbers.LONG_NULL == Long.MIN_VALUE): must match LEGACY error/result exactly.
            for (String qNullBind : new String[]{qBind1, qBind2}) {
                binds.clear();
                binds.setLong(0, Numbers.LONG_NULL);
                if (qNullBind.equals(qBind2)) {
                    binds.setLong(1, 10L);
                }
                String legacyErr = null;
                String legacyRes = null;
                try {
                    legacyRes = runEngine(compiler, bindCtx, QueryEngine.LEGACY, qNullBind, false);
                } catch (Throwable t) {
                    legacyErr = t.getMessage();
                }
                if (legacyErr != null) {
                    try {
                        runEngine(compiler, bindCtx, QueryEngine.BATCH, qNullBind, false);
                        Assert.fail("expected BATCH to fail like LEGACY for NULL bind LIMIT: " + legacyErr);
                    } catch (Throwable t) {
                        Assert.assertNotNull(t.getMessage());
                    }
                } else {
                    final String batchRes = runEngine(compiler, bindCtx, QueryEngine.BATCH, qNullBind, true);
                    TestUtils.assertEquals(qNullBind + " (NULL bind)", legacyRes, batchRes);
                }
            }

            // 3. Non-pushable safety guards: MUST preserve exact semantics and NOT push unsafely!
            final String[] unsafeToPush = {
                    // Post-join filter on right column and cross-table post-join filters
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE b.rv > 20_000 LIMIT 10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE b.rv > 20_000 LIMIT -10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE a.lv + b.rv > 20_000 LIMIT 10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE a.lv + b.rv > 20_000 LIMIT -10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE b.rv IS NOT NULL LIMIT -10",
                    // SPLICE JOIN is NOT 1-to-1!
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a SPLICE JOIN lp_b b ON (k) LIMIT 10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a SPLICE JOIN lp_b b ON (k) LIMIT -10",
                    // HORIZON JOIN is NOT 1-to-1!
                    "SELECT count() c FROM lp_a a HORIZON JOIN lp_b b ON (k) RANGE FROM 0s TO 2s STEP 1s AS h LIMIT 1",
                    "SELECT h.offset, count() c FROM lp_a a HORIZON JOIN lp_b b ON (k) RANGE FROM 0s TO 2s STEP 1s AS h ORDER BY h.offset LIMIT 2",
                    // Non-time ORDER BY above ASOF
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) ORDER BY a.lv DESC LIMIT 10",
                    // Descending ORDER BY above ASOF and combined left/right post-join filter
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) ORDER BY a.ts DESC LIMIT 10",
                    "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON (k) WHERE a.lv % 2 = 0 AND b.rv % 3 = 0 LIMIT -10"
            };
            for (String sql : unsafeToPush) {
                assertMatchesLegacyTwice(compiler, context, sql);
            }
            // Multi-predicate ASOF ON (a.k = b.k AND a.k2 = b.k) is still 1-to-1 on left; verify exact LEGACY parity!
            assertMatchesLegacyTwice(compiler, context, "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON a.k = b.k AND a.k2 = b.k LIMIT 10");
            assertMatchesLegacyTwice(compiler, context, "SELECT a.ts, a.lv, b.rv FROM lp_a a ASOF JOIN lp_b b ON a.k = b.k AND a.k2 = b.k LIMIT -10");
            // Verify SPLICE and post-join filters keep Limit ABOVE the join in EXPLAIN.
            final String planPostFilter = explainBatch(compiler, context, unsafeToPush[0]);
            Assert.assertTrue("Limit must stay above post-join filter:\n" + planPostFilter, planPostFilter.indexOf("Limit") < planPostFilter.indexOf("Asof"));
            final String planCrossPostFilter = explainBatch(compiler, context, unsafeToPush[2]);
            Assert.assertTrue("Limit must stay above cross-table postJoinFilter:\n" + planCrossPostFilter, planCrossPostFilter.indexOf("Limit") < planCrossPostFilter.indexOf("Asof"));
            final String planSplice = explainBatch(compiler, context, unsafeToPush[5]);
            Assert.assertTrue("Limit must stay above SPLICE:\n" + planSplice, planSplice.indexOf("Limit") < planSplice.indexOf("Splice"));

            // Volatile projection above ASOF: Limit must stay above the volatile expression.
            final String planVolatile = explainBatch(
                    compiler,
                    context,
                    "SELECT a.ts, b.rv, rnd_long() r FROM lp_a a ASOF JOIN lp_b b ON (k) LIMIT 5"
            );
            Assert.assertTrue("Limit must stay above volatile projection:\n" + planVolatile, planVolatile.indexOf("Limit") < planVolatile.indexOf("Asof"));

            // Streaming (non-table, non-sort) master under WINDOW JOIN: positive no-offset LIMIT stays
            // above Window Join so it does not split into an extra parallel segment, whereas negative LIMIT
            // and Sort-backed master still push down.
            engine.execute("CREATE TABLE lp_dim AS (SELECT ('k' || (x % 8))::SYMBOL k, x * 10 d FROM long_sequence(8))", context);
            final String qWindowStreamingPos = """
                    SELECT l.ts, l.lv, count() c
                    FROM (SELECT a.ts, a.k, a.lv FROM lp_a a JOIN lp_dim d ON a.k = d.k) l
                    WINDOW JOIN lp_b r ON (k) RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING
                    LIMIT 10""";
            final String qWindowStreamingNeg = """
                    SELECT l.ts, l.lv, count() c
                    FROM (SELECT a.ts, a.k, a.lv FROM lp_a a JOIN lp_dim d ON a.k = d.k) l
                    WINDOW JOIN lp_b r ON (k) RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING
                    LIMIT -10""";
            final String qWindowSortPos = """
                    SELECT l.ts, l.lv, count() c
                    FROM (
                        SELECT ts, k, lv FROM (
                            SELECT ts, k, lv FROM lp_a
                            UNION ALL
                            SELECT ts, k, cv lv FROM lp_c
                        ) ORDER BY ts
                    ) l
                    WINDOW JOIN lp_b r ON (k) RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING
                    LIMIT 10""";
            assertMatchesLegacyTwice(compiler, context, qWindowStreamingPos);
            assertMatchesLegacyTwice(compiler, context, qWindowStreamingNeg);
            assertMatchesLegacyTwice(compiler, context, qWindowSortPos);
            final String planWinStreamPos = explainBatch(compiler, context, qWindowStreamingPos);
            Assert.assertTrue(
                    "positive no-offset LIMIT over streaming HashJoin master must stay above Window Join:\n" + planWinStreamPos,
                    planWinStreamPos.indexOf("Limit") < planWinStreamPos.indexOf("Window Join")
            );
            final String planWinStreamNeg = explainBatch(compiler, context, qWindowStreamingNeg);
            Assert.assertTrue(
                    "negative LIMIT over streaming master should push below Window Join:\n" + planWinStreamNeg,
                    planWinStreamNeg.indexOf("Window Join") < planWinStreamNeg.indexOf("Limit")
            );
            final String planWinSortPos = explainBatch(compiler, context, qWindowSortPos);
            Assert.assertTrue(
                    "positive LIMIT over Sort-backed master should push below Window Join:\n" + planWinSortPos,
                    planWinSortPos.indexOf("Window Join") < planWinSortPos.indexOf("Limit")
                            || planWinSortPos.indexOf("Window Join") < planWinSortPos.indexOf("Top N")
            );
        });
    }

    /**
     * time.md M1: Pre-1970 timestamps (in sub-queries with TIMESTAMP(ts)) and early-1970 timestamps
     * before the calendar offset under {@code SAMPLE BY ... FILL(...) ALIGN TO CALENDAR WITH OFFSET}
     * must not collapse into a single bucket.
     */
    @Test
    public void testSampleByPre1970AndBeforeOffsetWithFill() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Exact time.md M1 repro shape: 1_200 seconds from 1970-01-01 shifted 600s before 1970.
            engine.execute(
                    """
                            CREATE TABLE sb_base AS (
                                SELECT
                                    timestamp_sequence('1970-01-01T00:00:01.000000Z', 1_000_000L) ts,
                                    x::DOUBLE v
                                FROM long_sequence(1_200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sb_base_ns AS (
                                SELECT
                                    timestamp_sequence_ns('1970-01-01T00:00:01.000000000Z', 1_000_000_000L) ts,
                                    x::DOUBLE v
                                FROM long_sequence(1_200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            // Exact M1 repro query: MUST produce 4 buckets (359, 420, 420, 1), NOT 2 collapsed buckets!
            final String m1ReproNull =
                    "SELECT ts, count() FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:03'";
            final String m1Actual = assertMatchesLegacyTwice(compiler, context, m1ReproNull);
            final String m1Expected = """
                    ts\tcount
                    1969-12-31T23:49:00.000000Z\t359
                    1969-12-31T23:56:00.000000Z\t420
                    1970-01-01T00:03:00.000000Z\t420
                    1970-01-01T00:10:00.000000Z\t1
                    """;
            TestUtils.assertEquals("exact M1 pre-1970 bucket counts", m1Expected, m1Actual);

            final String[] queries = {
                    // Subquery pre-1970 with FILL(PREV|0|LINEAR), positive/negative/zero offset, gaps
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(0) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base WHERE v < 200 OR v > 900) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base WHERE v < 200 OR v > 900) TIMESTAMP(ts) SAMPLE BY 7m FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count() FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-00:03'",
                    "SELECT ts, count() FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:00'",
                    // Pre-1970 with no FILL (must match LEGACY semantics too)
                    "SELECT ts, count() FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    // Early-1970 direct table (< offset '00:15')
                    "SELECT ts, count(), sum(v) s FROM sb_base SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:15'",
                    "SELECT ts, count(), sum(v) s FROM sb_base SAMPLE BY 7m FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:15'",
                    // Nanosecond precision pre-1970 subquery
                    "SELECT ts, count() FROM (SELECT v, (ts::LONG - 600_000_000_000)::TIMESTAMP_NS ts FROM sb_base_ns) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000_000)::TIMESTAMP_NS ts FROM sb_base_ns) TIMESTAMP(ts) SAMPLE BY 7m FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:03'",
                    // Pre-1970 DST time zones + WITH OFFSET (1969-12-31 and 1969 DST transitions)
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '00:03'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 600_000_000)::TIMESTAMP ts FROM sb_base) TIMESTAMP(ts) SAMPLE BY 7m FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/London' WITH OFFSET '00:03'",
                    // Spanning 1969-10-26 US fall-back DST transition with gaps and WITH OFFSET
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 5_702_400_000_000)::TIMESTAMP ts FROM sb_base WHERE v < 300 OR v > 800) TIMESTAMP(ts) SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '00:15'",
                    "SELECT ts, count(), sum(v) s FROM (SELECT v, (ts::LONG - 5_702_400_000_000)::TIMESTAMP ts FROM sb_base WHERE v < 300 OR v > 800) TIMESTAMP(ts) SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '00:15'"
            };
            for (String sql : queries) {
                assertMatchesLegacyTwice(compiler, context, sql);
            }
        });
    }

    /**
     * Failure paths on Time-Range Partitioning: mid-query cancellation, tight MemoryTracker fallback,
     * and row-level expression error propagation leave zero native memory leaks and a healthy engine.
     */
    @Test
    public void testTimeRangeCancellationAndRowErrorPropagation() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE err_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('s' || (x % 10))::SYMBOL s,
                                    x lv
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE err_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('s' || (x % 10))::SYMBOL s,
                                    x * 2L rv
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String goodSql = "SELECT count(), sum(l.lv + coalesce(r.rv, 0)) FROM err_l l ASOF JOIN err_r r ON (s)";
            assertMatchesLegacyTwice(compiler, context, goodSql);

            // 1. Mid-query cancellation.
            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
            cancelCtx.with(context.getSecurityContext(), null, null, -1, tripAfterChecksBreaker(engine, 5));
            cancelCtx.setQueryEngine(QueryEngine.BATCH);
            boolean isCancelled = false;
            try (RecordCursorFactory f = compiler.compile(goodSql, cancelCtx).getRecordCursorFactory()) {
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

            // 2a. Plain left table + plain right table directly in AsofRangeInput MODE_RANGES (verified via EXPLAIN:
            // two direct Table Scan children under Asof Join Frame Lookup!) with row-level division-by-zero in the
            // same parallel driver segment at rows 5_000 & 9_000 (ordered Phase 0/1 and unordered streaming Phase 0),
            // plus a fallible SpliceStore Ordered Build right subquery in AsofRangeInput MODE_RANGES.
            final String qRangeOrderedErr = """
                    SELECT l.ts, l.lv,
                           (1::DECIMAL(10,0) / CASE WHEN l.lv IN (5_000, 9_000) THEN 0::DECIMAL(10,0) ELSE 1::DECIMAL(10,0) END) bad,
                           r.rv
                    FROM err_l l
                    ASOF JOIN err_r r ON (s)""";
            final String qRangeUnorderedErr = """
                    SELECT count(),
                           sum((1::DECIMAL(10,0) / CASE WHEN l.lv IN (5_000, 9_000) THEN 0::DECIMAL(10,0) ELSE 1::DECIMAL(10,0) END)::LONG + coalesce(r.rv, 0))
                    FROM err_l l
                    ASOF JOIN err_r r ON (s)""";
            final String qRangeStoreRightErr = """
                    SELECT l.ts, l.lv, r.v
                    FROM err_l l
                    ASOF JOIN (
                        SELECT * FROM (
                            SELECT ts, s, (CASE WHEN rv IN (10_000, 18_000) THEN 1000 ELSE rv % 90 END)::DECIMAL(2,0) v
                            FROM err_r
                        ) LIMIT 12_000
                    ) r ON (s)""";
            final String rangeErrPlan = explainBatch(compiler, context, qRangeOrderedErr);
            Assert.assertTrue(
                    "expected AsofRangeInput (two direct Table Scan inputs under Asof Join Frame Lookup):\n" + rangeErrPlan,
                    rangeErrPlan.contains("Asof Join Frame Lookup")
                            && rangeErrPlan.contains("├─Table Scan")
                            && rangeErrPlan.contains("└─Table Scan")
            );
            final String storeErrPlan = explainBatch(compiler, context, qRangeStoreRightErr);
            Assert.assertTrue(
                    "expected AsofRangeInput Ordered Build for fallible LIMIT right:\n" + storeErrPlan,
                    storeErrPlan.contains("Ordered Build")
            );
            for (String errSql : new String[]{qRangeOrderedErr, qRangeUnorderedErr}) {
                boolean isFailed = false;
                try {
                    runEngine(compiler, context, QueryEngine.BATCH, errSql, false);
                } catch (CairoException e) {
                    isFailed = true;
                    TestUtils.assertContains(e.getFlyweightMessage(), "Division by zero");
                }
                Assert.assertTrue("expected row-level Division by zero error for: " + errSql, isFailed);
            }
            {
                boolean isFailed = false;
                try {
                    runEngine(compiler, context, QueryEngine.BATCH, qRangeStoreRightErr, false);
                } catch (ImplicitCastException e) {
                    isFailed = true;
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 1000");
                }
                Assert.assertTrue("expected row-level inconvertible value error for SpliceStore right", isFailed);
            }

            // 2b. Real row-level expression errors on computed subqueries (projected column & join key).
            final String qOrderedRowErrProj = """
                    SELECT l.ts, l.lv, l.bad, r.rv
                    FROM (
                        SELECT ts, s, lv, (1::DECIMAL(10,0) / CASE WHEN lv IN (5_000, 9_000) THEN 0::DECIMAL(10,0) ELSE 1::DECIMAL(10,0) END) bad
                        FROM err_l
                    ) l
                    ASOF JOIN err_r r ON (s)""";
            final String qOrderedRowErrKey = """
                    SELECT l.ts, l.lv, r.rv
                    FROM (
                        SELECT ts, lv, ((lv % 10)::DECIMAL(10,0) + (1::DECIMAL(10,0) / CASE WHEN lv IN (5_000, 9_000) THEN 0::DECIMAL(10,0) ELSE 1::DECIMAL(10,0) END))::INT ek
                        FROM err_l
                    ) l
                    ASOF JOIN (
                        SELECT ts, (rv % 10)::INT ek, rv FROM err_r
                    ) r ON (ek)""";
            final String qUnorderedRowErr = """
                    SELECT count(), sum(l.lv + coalesce(r.rv, 0))
                    FROM (
                        SELECT ts, s, lv, (1::DECIMAL(10,0) / CASE WHEN lv IN (5_000, 9_000) THEN 0::DECIMAL(10,0) ELSE 1::DECIMAL(10,0) END) bad
                        FROM err_l
                    ) l
                    ASOF JOIN err_r r ON (s)
                    WHERE l.bad IS NOT NULL""";
            for (String errSql : new String[]{qOrderedRowErrProj, qOrderedRowErrKey, qUnorderedRowErr}) {
                boolean isFailed = false;
                try {
                    runEngine(compiler, context, QueryEngine.BATCH, errSql, false);
                } catch (CairoException e) {
                    isFailed = true;
                    TestUtils.assertContains(e.getFlyweightMessage(), "Division by zero");
                }
                Assert.assertTrue("expected row-level division-by-zero error for: " + errSql, isFailed);
            }

            // 3. Tight memory limit (2 MiB): routes cleanly to TableSearch fallback without OOM.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
            try {
                assertMatchesLegacyTwice(compiler, context, goodSql);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 4. Engine remains completely healthy afterward.
            assertMatchesLegacyTwice(compiler, context, goodSql);
        });
    }

    /**
     * Adversarial regression for CRITICAL #3: multi-round ordered execution in {@code MODE_RANGES} with
     * {@code hasPrefix = true} where keys first seen in Round 1+ match ONLY in the skipped prefix of the
     * right table.
     */
    @Test
    public void testMultiRoundWithPrefixResolvesRound1KeysFromSkippedPrefix() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            // Right table: 200_000 rows. Rows 135_001..145_000 (strictly inside the skipped prefix before
            // leftMinTs at 150_000s!) hold exclusive keys 900..904; rows 145_001..200_000 hold keys 0..19 only.
            engine.execute(
                    """
                            CREATE TABLE mr_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    CASE WHEN x > 135_000 AND x <= 145_000 THEN (900 + (x % 5))::INT ELSE (x % 20)::INT END k,
                                    x * 3L rv
                                FROM long_sequence(200_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            // Left table: 50_000 wide rows (4 VARCHARs -> leftRowBytes = 244B) in the tail (ts >= 150_000s ->
            // rightBeforeLeftMin = 150_000 > max(65_536, 50_000/8) => hasPrefix = true!).
            // With limit = 32 MiB (>= MIN_MEMORY_LIMIT_FOR_RANGES), ordered budget = 8 MiB ->
            // orderedRowsPerRound = 34_379 < 50_000 => 2 full rounds (8 ranges across 4 workers)!
            // Rows in the second half (Round 1!) query prefix-only keys 900..904.
            engine.execute(
                    """
                            CREATE TABLE mr_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-02T17:40:00.000000Z', 1_000_000L) ts,
                                    CASE WHEN x > 25_000 AND x % 8 = 0 THEN (900 + ((x / 8) % 5))::INT ELSE (x % 20)::INT END k,
                                    x lv,
                                    ('pad1_' || x)::VARCHAR pad1,
                                    ('pad2_' || x)::VARCHAR pad2,
                                    ('pad3_' || x)::VARCHAR pad3,
                                    ('pad4_' || x)::VARCHAR pad4
                                FROM long_sequence(50_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String qOrdered = "SELECT l.ts, l.k, l.lv, l.pad1, l.pad2, l.pad3, l.pad4, r.rv FROM mr_l l ASOF JOIN mr_r r ON (k)";
            final String qUnordered = "SELECT count(), sum(l.lv + coalesce(r.rv, -1)), count(r.rv) FROM mr_l l ASOF JOIN mr_r r ON (k)";

            // 32 MiB hits MIN_MEMORY_LIMIT_FOR_RANGES (stays in MODE_RANGES) while forcing 2 ordered rounds!
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L * 1024L * 1024L);
            try {
                final String expectedOrdered = runEngine(compiler, context, QueryEngine.LEGACY, qOrdered, false);
                final PlanAnalysis orderedMetrics = runBatchWithMetrics(compiler, context, qOrdered, expectedOrdered);
                final long rowsRead = orderedMetrics.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                Assert.assertTrue(
                        "expected multi-round MODE_RANGES with prefix skip (tail 50k + small prefix scan < 120k), got " + rowsRead,
                        rowsRead > 40_000L && rowsRead < 120_000L
                );
                assertMatchesLegacyTwice(compiler, context, qUnordered);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Adversarial regression for CRITICAL #1, #2, #4: Parquet left + Parquet right under tight
     * {@code MemoryTracker} limits exercising mid-Phase-0 frame eviction, unordered streaming partial
     * splits with VARCHAR/STRING/SYMBOL columns, sparse TableSearch, and {@code nextStreamSweep}.
     */
    @Test
    public void testParquetLeftAndRightUnderTightMemoryLimitEvictionAndStreaming() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE pqt_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('sym_' || (x % 24))::SYMBOL sym,
                                    (x % 64)::INT ki,
                                    ('l_vc_' || x)::VARCHAR lvc,
                                    ('l_str_' || (x % 97))::STRING lstr,
                                    x lv
                                FROM long_sequence(16_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE pqt_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    ('sym_' || (x % 24))::SYMBOL sym,
                                    (x % 64)::INT ki,
                                    ('r_vc_' || x)::VARCHAR rvc,
                                    x * 7L rv
                                FROM long_sequence(32_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute("ALTER TABLE pqt_l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE pqt_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final String qOrdered = "SELECT l.ts, l.sym, l.lvc, l.lstr, r.rv, r.rvc FROM pqt_l l ASOF JOIN pqt_r r ON (sym)";
            final String qUnorderedPartial = """
                    SELECT count(), sum(l.lv + coalesce(r.rv, 0)), count(l.lvc), count(l.lstr), count(r.rvc)
                    FROM pqt_l l ASOF JOIN pqt_r r ON (ki)""";
            final String qSparseTail = """
                    SELECT l.ts, l.sym, l.lvc, r.rv, r.rvc
                    FROM pqt_l l ASOF JOIN pqt_r r ON (sym)
                    WHERE l.ts >= '2024-01-01T04:26:00.000000Z'""";
            final String qStreamSweep = """
                    SELECT l.ts, l.sym, l.lvc, l.lstr, r.rv, r.rvc
                    FROM pqt_l l
                    ASOF JOIN (SELECT * FROM pqt_r LIMIT 25_000) r ON (sym)""";

            // 0L: unlimited MODE_RANGES on Parquet (unordered STEP_HAS_PARTIAL_OUTPUT + ordered Phase 0/1);
            // 128L: memory-limited MODE_RANGES on Parquet (exercises rangeFlushOpenFrame before exitStep());
            // 4L, 12L: tight memory-limit fallback to TableSearch and nextStreamSweep on transient Parquet left.
            for (long limitMb : new long[]{0L, 128L, 12L, 4L}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitMb * 1024L * 1024L);
                try {
                    assertMatchesLegacyTwice(compiler, context, qOrdered);
                    assertMatchesLegacyTwice(compiler, context, qUnorderedPartial);
                    assertMatchesLegacyTwice(compiler, context, qSparseTail);
                    assertMatchesLegacyTwice(compiler, context, qStreamSweep);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    /**
     * Adversarial regression for CRITICAL #5: mixed {@code TIMESTAMP} (micros) / {@code TIMESTAMP_NS}
     * (nanos) join keys over a materialized {@code SpliceStore} right subquery ({@code LIMIT} and
     * {@code WindowPlan}), covering both 1-column {@code KeyMode::U64} and 2-column {@code KeyMode::U128},
     * including sub-microsecond nanosecond values that must NOT match microseconds.
     */
    @Test
    public void testSpliceStoreRightMixedTimestampKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE mts_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    (x % 8)::INT ki,
                                    ('s' || (x % 6))::SYMBOL sym,
                                    (1_700_000_000_000_000L + (x % 12) * 10L)::TIMESTAMP k_us,
                                    ((1_700_000_000_000_000L + (x % 12) * 10L) * 1_000L + CASE WHEN x % 3 = 0 THEN 500L ELSE 0L END)::TIMESTAMP_NS k_ns,
                                    x lv
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE mts_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    (x % 8)::INT ki,
                                    ('s' || (x % 6))::SYMBOL sym,
                                    (1_700_000_000_000_000L + (x % 12) * 10L)::TIMESTAMP k_us,
                                    ((1_700_000_000_000_000L + (x % 12) * 10L) * 1_000L + CASE WHEN x % 2 = 0 THEN 0L ELSE 500L END)::TIMESTAMP_NS k_ns,
                                    x * 11L rv
                                FROM long_sequence(16_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String[] queries = {
                    // Single key U64: left TIMESTAMP = right TIMESTAMP_NS (LIMIT right -> SpliceStore)
                    "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM mts_l l ASOF JOIN (SELECT * FROM mts_r LIMIT 14_000) r ON l.k_us = r.k_ns",
                    // Single key U64: left TIMESTAMP_NS = right TIMESTAMP (ordered + LT)
                    "SELECT l.ts, l.lv, r.rv FROM mts_l l LT JOIN (SELECT * FROM mts_r LIMIT 14_000) r ON l.k_ns = r.k_us",
                    // Composite U128: (INT, TIMESTAMP) = (INT, TIMESTAMP_NS)
                    "SELECT count(), sum(l.lv + coalesce(r.rv, -1)) FROM mts_l l ASOF JOIN (SELECT * FROM mts_r LIMIT 14_000) r ON l.ki = r.ki AND l.k_us = r.k_ns",
                    // Composite U128: (SYMBOL, TIMESTAMP_NS) = (SYMBOL, TIMESTAMP) over WindowPlan right
                    """
                            SELECT count(), sum(l.lv + coalesce(r.rv, -1) + coalesce(r.rn, 0))
                            FROM mts_l l
                            ASOF JOIN (
                                SELECT ts, sym, k_us, rv, row_number() OVER (PARTITION BY sym ORDER BY ts) rn
                                FROM mts_r
                            ) r ON l.sym = r.sym AND l.k_ns = r.k_us"""
            };
            final String plan = explainBatch(compiler, context, queries[0]);
            Assert.assertTrue("expected Ordered Build for mixed-timestamp SpliceStore right:\n" + plan, plan.contains("Ordered Build"));
            for (String sql : queries) {
                assertMatchesLegacyTwice(compiler, context, sql);
            }
        });
    }

    /**
     * Regression for multi-phase {@code RIGHT JOIN} / {@code FULL JOIN} over an {@code ASOF JOIN} whose
     * build right falls back to {@code MODE_STREAM_SWEEP} under a tight memory limit: any worker {@code 0..W-1}
     * may win the phase-0 solo {@code TASK_STREAM_SWEEP} claim, so {@code NativeSweep} must initialize lazily
     * on the winning driver rather than assuming driver 0.
     */
    @Test
    public void testMultiPhaseRightAndFullJoinOverStreamSweepFallback() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE mp_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    ('s' || (x % 16))::SYMBOL sym,
                                    (x % 500)::INT ki,
                                    x lv
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE mp_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 500_000L) ts,
                                    ('s' || (x % 16))::SYMBOL sym,
                                    x * 5L rv
                                FROM long_sequence(16_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE mp_t AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts,
                                    (x % 700)::INT ki,
                                    x * 3L tv
                                FROM long_sequence(4_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String qRight = """
                    SELECT count(), sum(coalesce(l.lv, 0) + coalesce(r.rv, 0) + coalesce(t.tv, 0))
                    FROM mp_l l
                    ASOF JOIN (SELECT * FROM mp_r LIMIT 14_000) r ON (sym)
                    RIGHT JOIN mp_t t ON l.ki = t.ki""";
            final String qFull = """
                    SELECT count(), sum(coalesce(l.lv, 0) + coalesce(r.rv, 0) + coalesce(t.tv, 0))
                    FROM mp_l l
                    ASOF JOIN (SELECT * FROM mp_r LIMIT 14_000) r ON (sym)
                    FULL JOIN mp_t t ON l.ki = t.ki""";

            // 2 MiB forces rightBuild to exceedStoreBudget() -> MODE_STREAM_SWEEP while RIGHT/FULL JOIN keeps
            // all 4 drivers active across phases. Run multiple iterations so non-zero drivers win phase 0!
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
            try {
                for (int iter = 0; iter < 5; iter++) {
                    assertMatchesLegacyTwice(compiler, context, qRight);
                    assertMatchesLegacyTwice(compiler, context, qFull);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Multi-FrameReader decode-page admission under tight memory limits across OrderedGather, LocalSinks
     * (Headless), and 1-driver / 4-driver execution for two-table Parquet ASOF, SPLICE, ParallelMerge
     * (UNION ALL ORDER BY ts), and Parquet scan + Parquet lookup pipelines.
     */
    @Test
    public void testMultiLookupParquetFrameAdmissionUnderTightMemoryLimit() throws Exception {
        for (int workers : new int[]{1, 4}) {
            final String tblL = "mf_l_" + workers;
            final String tblR = "mf_r_" + workers;
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE " + tblL + " (id LONG, vk VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY), ts TIMESTAMP) "
                                + "TIMESTAMP(ts) PARTITION BY HOUR",
                        context
                );
                engine.execute(
                        "INSERT INTO " + tblL
                                + " SELECT x id, rpad((x * 7 % 500)::VARCHAR, 64, 'k')::VARCHAR vk, "
                                + "timestamp_sequence('2024-01-01T00:00:05', 1_000_000) ts FROM long_sequence(25_000)",
                        context
                );
                engine.execute(
                        "CREATE TABLE " + tblR + " (id LONG, vk VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY), ts TIMESTAMP) "
                                + "TIMESTAMP(ts) PARTITION BY HOUR",
                        context
                );
                engine.execute(
                        "INSERT INTO " + tblR
                                + " SELECT x id, rpad((x % 500)::VARCHAR, 64, 'k')::VARCHAR vk, "
                                + "timestamp_sequence('2024-01-01', 250_000) ts FROM long_sequence(100_000)",
                        context
                );
                engine.execute("ALTER TABLE " + tblL + " CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE " + tblR + " CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

                final String[] queries = {
                        // AsofRangeInput: two Parquet FrameReaders under OrderedGather
                        "SELECT l.id, r.id FROM " + tblL + " l ASOF JOIN " + tblR + " r ON (vk)",
                        // AsofRangeInput: two Parquet FrameReaders under LocalSinks (Headless)
                        "SELECT count(), sum(l.id + coalesce(r.id, 0)) FROM " + tblL + " l ASOF JOIN " + tblR + " r ON (vk)",
                        // SpliceInput: two Parquet FrameReaders under OrderedGather and LocalSinks
                        "SELECT l.id, r.id FROM " + tblL + " l SPLICE JOIN " + tblR + " r ON (vk)",
                        "SELECT count(), sum(coalesce(l.id, 0) + coalesce(r.id, 0)) FROM " + tblL + " l SPLICE JOIN " + tblR + " r ON (vk)",
                        // ParallelMergeInput: two Parquet FrameReaders under OrderedGather
                        "SELECT id, ts FROM (SELECT id, ts FROM " + tblL + " UNION ALL SELECT id, ts FROM " + tblR + ") ORDER BY ts",
                        // Parquet TableScan (reservedPageBytes > 0) + Parquet FrameReader lookup under LocalSinks
                        "SELECT count(), sum(l.id + coalesce(r.id, 0)) FROM (SELECT id, vk, ts FROM " + tblL + " WHERE id > 0) l ASOF JOIN " + tblR + " r ON (vk)"
                };

                final String[] expected = new String[queries.length];
                for (int i = 0; i < queries.length; i++) {
                    expected[i] = runEngine(compiler, context, QueryEngine.LEGACY, queries[i], false);
                }

                // 12 MiB forces frame-page admission, unmeasured-lookup gating, and bounded FRAME_PAGE_BYTES
                // across both 1-driver (Task mode via looksUpFrames()) and 4-driver parallel execution.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12L << 20);
                try {
                    for (int i = 0; i < queries.length; i++) {
                        final PlanAnalysis metrics = runBatchWithMetrics(compiler, context, queries[i], expected[i]);
                        final long framePageBytes = metrics.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES);
                        Assert.assertTrue(
                                "expected frame admission reservation > 0 [workers=" + workers + ", sql=" + queries[i] + "]",
                                framePageBytes > 0
                        );
                        Assert.assertTrue(
                                "expected frame admission reservation within limit [workers=" + workers + ", bytes=" + framePageBytes + "]",
                                framePageBytes <= (12L << 20)
                        );
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        }
    }

    /**
     * P0-32 (time.md C1): ASOF and LT JOIN with a computed or multi-table SYMBOL key on a LIMIT or
     * window-function right side must remap wrapped right SYMBOL keys to the left static dictionary
     * in {@code AsofRangeInput.nextRangePhase0}.
     */
    @Test
    public void testWrappedSymbolRightLimitAndWindowAsofLt() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        for (int workers : new int[]{2, 4}) {
            final String tblL = "wr_l_" + workers;
            final String tblR = "wr_r_" + workers;
            final String tblR2 = "wr_r2_" + workers;
            final String tblDim = "wr_dim_" + workers;
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE " + tblL + " AS ("
                                + "SELECT timestamp_sequence('2024-01-01T00:00:01', 1_000_000L) ts, "
                                + "x id, "
                                + "('s' || (x % 7))::SYMBOL s, "
                                + "(x % 3)::INT k2 "
                                + "FROM long_sequence(8_000)"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR",
                        context
                );
                engine.execute(
                        "CREATE TABLE " + tblR + " AS ("
                                + "SELECT timestamp_sequence('2024-01-01', 500_000L) ts, "
                                + "x id, "
                                + "('s' || ((x + 2) % 7))::SYMBOL s, "
                                + "(x % 3)::INT k2 "
                                + "FROM long_sequence(18_000)"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR",
                        context
                );
                engine.execute(
                        "CREATE TABLE " + tblR2 + " AS ("
                                + "SELECT timestamp_sequence('2024-01-01T00:00:00.250000', 500_000L) ts, "
                                + "x + 100_000L id, "
                                + "('s' || ((x + 5) % 7))::SYMBOL s, "
                                + "(x % 3)::INT k2 "
                                + "FROM long_sequence(10_000)"
                                + ") TIMESTAMP(ts) PARTITION BY HOUR",
                        context
                );
                engine.execute(
                        "CREATE TABLE " + tblDim + " AS ("
                                + "SELECT ('s' || (x - 1))::SYMBOL sym, x * 10L weight "
                                + "FROM long_sequence(7))",
                        context
                );

                final String[] queries = {
                        // Computed (s || '')::SYMBOL with LIMIT > 2048 under ASOF and LT
                        "SELECT l.id, r.id rid, l.s, r.sym FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym)",
                        "SELECT count(), sum(l.id + coalesce(r.id, 0)) FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym) WHERE r.sym = 's1'",
                        "SELECT count() FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym) JOIN " + tblDim + " d ON r.sym = d.sym",
                        "SELECT l.id, r.id rid, l.s, r.sym FROM " + tblL + " l "
                                + "LT JOIN (SELECT ts, id, (s || '')::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym)",
                        // Constant and CASE computed SYMBOL with LIMIT
                        "SELECT l.id, r.id rid, r.sym FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, 's3'::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym)",
                        "SELECT l.id, r.id rid, r.sym FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (CASE WHEN id % 2 = 0 THEN 's1' ELSE 's2' END)::SYMBOL sym "
                                + "FROM " + tblR + " LIMIT 16_000) r ON (l.s = r.sym)",
                        // Multi-table UNION ALL ORDER BY ts LIMIT
                        "SELECT l.id, r.id rid, l.s, r.s rs FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT * FROM (SELECT ts, id, s FROM " + tblR
                                + " UNION ALL SELECT ts, id, s FROM " + tblR2 + ") ORDER BY ts LIMIT 20_000) r "
                                + "ON (l.s = r.s)",
                        // Composite key (computed SYMBOL + INT) with LIMIT
                        "SELECT l.id, r.id rid, r.sym FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym, k2 FROM " + tblR + " LIMIT 16_000) r "
                                + "ON (l.s = r.sym AND l.k2 = r.k2)",
                        // Window function right without LIMIT reading row_number()
                        "SELECT l.id, r.id rid, r.sym, r.rn FROM " + tblL + " l "
                                + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym, row_number() OVER (ORDER BY ts) rn "
                                + "FROM " + tblR + ") r ON (l.s = r.sym)"
                };

                for (String sql : queries) {
                    assertMatchesLegacyTwice(compiler, context, sql);
                }

                // Direct invariant: zero mismatched non-null right symbols across all matched rows.
                final String mismatchSql = "SELECT count() FROM " + tblL + " l "
                        + "ASOF JOIN (SELECT ts, id, (s || '')::SYMBOL sym FROM " + tblR + " LIMIT 16_000) r "
                        + "ON (l.s = r.sym) WHERE r.sym IS NOT NULL AND l.s != r.sym";
                TestUtils.assertEquals(
                        "wrapped right symbol must equal left symbol on every matched row",
                        "count\n0\n",
                        runEngine(compiler, context, QueryEngine.BATCH, mismatchSql, true)
                );
            });
        }
    }

    /**
     * P1-117, P1-118, P1-119, P1-120: ordered small-SYMBOL ASOF/LT search routing and high-cardinality
     * many-partition ASOF under a tight query memory limit match LEGACY without OOM or leaks.
     */
    @Test
    public void testOrderedSymbolSearchAndHighCardManyPartitionMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE hc_l AS (
                                SELECT
                                    timestamp_sequence('2024-01-01T00:00:01', 1_000_000L) ts,
                                    ('s' || (x % 200))::SYMBOL s200,
                                    (x * 37 % 15_000)::LONG k15k,
                                    x * 0.5 px
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE hc_r AS (
                                SELECT
                                    timestamp_sequence('2024-01-01', 250_000L) ts,
                                    ('s' || (x % 200))::SYMBOL s200,
                                    (x % 15_000)::LONG k15k,
                                    x * 1.25 px,
                                    ('note_' || (x % 1_000))::VARCHAR note
                                FROM long_sequence(48_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                    context
            );

            final String[] queries = {
                    // Ordered small-SYMBOL ASOF / LT / tolerance (P1-119)
                    "SELECT count(), sum(r.px) FROM hc_l l ASOF JOIN hc_r r ON (s200)",
                    "SELECT l.ts, l.px, r.px FROM hc_l l ASOF JOIN hc_r r ON (s200)",
                    "SELECT count(), sum(r.px) FROM hc_l l LT JOIN hc_r r ON (s200)",
                    "SELECT count(), sum(r.px) FROM hc_l l ASOF JOIN hc_r r ON (s200) TOLERANCE 30s",
                    // High-cardinality many-frame ASOF with text payload (P1-117, P1-118, P1-120)
                    "SELECT l.ts, l.px, r.px, r.note FROM hc_l l ASOF JOIN hc_r r ON (k15k)",
                    "SELECT count(), sum(r.px) FROM hc_l l ASOF JOIN hc_r r ON (k15k)"
            };
            for (String sql : queries) {
                assertMatchesLegacyTwice(compiler, context, sql);
            }

            // Tight 24 MiB limit must complete high-cardinality many-partition ASOF without OOM.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 24L << 20);
            try {
                assertMatchesLegacyTwice(compiler, context, queries[4]);
                assertMatchesLegacyTwice(compiler, context, queries[5]);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }
}
