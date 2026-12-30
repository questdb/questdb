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
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end SQL regression tests covering Round-2 Rust core fixes across BATCH and LEGACY engines.
 */
public class Round2RustCoreFixesTest extends AbstractBatchEngineTest {

    private void assertBatchAndLegacy(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String legacy;
            try (RecordCursorFactory f = select(sql)) {
                legacy = print(f);
            }
            TestUtils.assertEquals(sql + " (LEGACY)", expected, legacy);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertBatchMatchesLegacyExact(String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String legacy;
            final String timestamp;
            try (RecordCursorFactory f = select(sql)) {
                final int tsIdx = f.getMetadata().getTimestampIndex();
                timestamp = tsIdx < 0 ? null : f.getMetadata().getColumnName(tsIdx);
                legacy = print(f);
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().timestamp(timestamp).returns(legacy);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private SqlExecutionCircuitBreaker tripAfterChecksBreaker(int tripAt) {
        final AtomicInteger checks = new AtomicInteger();
        return new AtomicBooleanCircuitBreaker(engine, 0) {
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
        };
    }

    private static void assertParallelBatchMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        final String legacy;
        final String batch;
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                legacy = print(f, context);
            }
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                batch = print(f, context);
                // Re-read the compiled cursor a second time to verify deterministic repeatability.
                TestUtils.assertEquals(sql + " (second pass)", batch, print(f, context));
            }
        } finally {
            context.setQueryEngine(prev);
        }
        TestUtils.assertEquals(sql, legacy, batch);
    }

    /**
     * P0-5: multi-morsel single-bucket SAMPLE BY with mode, count_distinct, and string_distinct_agg
     * keeps memory bounded and matches LEGACY across 4 drivers.
     */
    @Test
    public void testSampleByLongBucketModeDistinctAndStringDistinctAgg() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sb_p05 AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 100L)::TIMESTAMP ts,
                                    CASE WHEN x % 200 < 4 THEN (10_000 + (x % 4))::LONG ELSE (x % 1024)::LONG END v,
                                    ('s_' || (x % 256))::VARCHAR s,
                                    (x % 4)::INT g
                                FROM long_sequence(80_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT ts, mode(v) m, count_distinct(v) cd, length(string_distinct_agg(s, ',')) sl "
                            + "FROM sb_p05 SAMPLE BY 1y"
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT ts, g, mode(v) m, count_distinct(v) cd "
                            + "FROM sb_p05 SAMPLE BY 1y ORDER BY ts, g"
            );
        });
    }

    /**
     * P1-4 + C5: counted regex classes on 2/3/4-byte UTF-8 characters (emojis) and impossible
     * mid-pattern start anchors (`^foo^bar`, `^foo\A`).
     */
    @Test
    public void testCountedRegexClassOnEmojiAndMidPatternStartAnchor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE re_p14 (id INT, v VARCHAR, s STRING)");
            execute(
                    """
                            INSERT INTO re_p14 VALUES
                                (1, '😔', '😔'),
                                (2, 'd丰😔', 'd丰😔'),
                                (3, '😔😔', '😔😔'),
                                (4, 'a😔', 'a😔'),
                                (5, 'a,😔', 'a,😔'),
                                (6, 'foobar', 'foobar'),
                                (7, NULL, NULL)
                            """
            );
            assertBatchAndLegacy(
                    """
                            SELECT
                                id,
                                regexp_replace(v, '\\D{2}', 'X') r_d,
                                regexp_replace(v, '\\W{2}', 'X') r_w,
                                regexp_replace(v, '\\S{2}', 'X') r_s,
                                regexp_replace(v, '[^,]{2}', 'X') r_c,
                                v ~ '^\\D{2}(?!x)' lk,
                                v ~ '^foo^bar' c5a,
                                v ~ '^foo\\A' c5b,
                                regexp_replace(s, '\\D{2}', 'X') rs_d
                            FROM re_p14
                            ORDER BY id
                            """,
                    """
                            id\tr_d\tr_w\tr_s\tr_c\tlk\tc5a\tc5b\trs_d
                            1\t😔\t😔\t😔\t😔\tfalse\tfalse\tfalse\t😔
                            2\tX😔\tdX\tX😔\tX😔\ttrue\tfalse\tfalse\tX😔
                            3\tX\tX\tX\tX\ttrue\tfalse\tfalse\tX
                            4\tX\ta😔\tX\tX\ttrue\tfalse\tfalse\tX
                            5\tX😔\taX\tX😔\ta,😔\ttrue\tfalse\tfalse\tX😔
                            6\tXXX\tfoobar\tXXX\tXXX\ttrue\tfalse\tfalse\tXXX
                            7\t\t\t\t\tfalse\tfalse\tfalse\t
                            """
            );
        });
    }

    /**
     * P1-5: PIVOT over FLOAT with >16 values plus NULL/NaN/-0.0/+/-Inf must not misassign NULL rows.
     */
    @Test
    public void testPivotOverFloatMoreThan16ValuesAndNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE piv_p15 (f FLOAT, v LONG)");
            execute(
                    """
                            INSERT INTO piv_p15 VALUES
                                (1.0f, 1),
                                (2.0f, 10),
                                (NULL, 100),
                                (17.0f, 170),
                                (18.0f, 180),
                                (0.0f, 5),
                                (-0.0f, 6)
                            """
            );
            assertBatchAndLegacy(
                    """
                            SELECT * FROM piv_p15
                            PIVOT (
                                sum(v) FOR f IN (
                                    0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0,
                                    10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0,
                                    NULL AS n
                                )
                            )
                            """,
                    "0.0\t1.0\t2.0\t3.0\t4.0\t5.0\t6.0\t7.0\t8.0\t9.0\t10.0\t11.0\t12.0\t13.0\t14.0\t15.0\t16.0\t17.0\t18.0\tn\n"
                            + "11\t1\t10\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t170\t180\t100\n"
            );
        });
    }

    /**
     * P1-7 & P1-8: SYMBOL join over UNION ALL (growing dictionary) and stored SYMBOL table with
     * many probe symbols vs small build side (reverse SymbolMap lookup) including NULL & unseen symbols.
     */
    @Test
    public void testSymbolJoinGrowingUnionAllAndManyProbeSymbols() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sym_big AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 1000L)::TIMESTAMP ts,
                                    CASE WHEN x % 500 = 0 THEN NULL ELSE ('sym_' || (x % 8000))::SYMBOL END s,
                                    x v
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sym_small AS (
                                SELECT
                                    CASE WHEN x = 1 THEN NULL ELSE ('sym_' || (x * 200))::SYMBOL END s,
                                    x * 10 w
                                FROM long_sequence(25)
                            )
                            """,
                    context
            );
            // P1-8: large stored SYMBOL probe (8,000 symbols) vs small build (25 symbols + NULL).
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv, sum(b.w) sw FROM sym_big a JOIN sym_small b ON a.s = b.s"
            );
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv FROM sym_big a LEFT JOIN sym_small b ON a.s = b.s"
            );
            // P1-7: UNION ALL growing dictionary on probe side.
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    """
                            SELECT count() c, sum(u.v) sv
                            FROM (
                                SELECT s, v FROM sym_big WHERE v <= 10_000
                                UNION ALL
                                SELECT s, v FROM sym_big WHERE v > 10_000
                            ) u
                            JOIN sym_small b ON u.s = b.s
                            """
            );
        });
    }

    /**
     * P1-15, C4, M5, F4: multi-thread keyed ASOF JOIN (LONG, INT, sparse >4096 SYMBOL), multi-table
     * HORIZON JOIN sharing DirectFixed, and generous per-query memory limit.
     */
    @Test
    public void testKeyedAsofMultiTableHorizonAndLargeMemoryLimit() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE tj_left AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 5_000L)::TIMESTAMP ts,
                                    (x % 2048)::LONG k,
                                    ('k_' || (x % 5000))::SYMBOL sym,
                                    x v
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE tj_r1 AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 1_000L)::TIMESTAMP ts,
                                    (x % 2048)::LONG k,
                                    ('k_' || (x % 5000))::SYMBOL sym,
                                    (x * 3)::LONG r1v
                                FROM long_sequence(40_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE tj_r2 AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 1_000L)::TIMESTAMP ts,
                                    ((x + 17) % 2048)::LONG k,
                                    (x * 7)::LONG r2v
                                FROM long_sequence(40_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """,
                    context
            );

            // P1-15: multi-thread keyed ASOF JOIN on LONG (`DirectFixed` + `SharedSegments`).
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv, sum(b.r1v) sr FROM tj_left a ASOF JOIN tj_r1 b ON (k)"
            );
            // Time M5: sparse >4,096 SYMBOL keyed ASOF JOIN.
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    "SELECT count() c, sum(b.r1v) sr FROM (SELECT * FROM tj_left LIMIT 50) a ASOF JOIN tj_r1 b ON (sym)"
            );
            // C4: multi-table HORIZON JOIN sharing DirectFixed key state across two right tables.
            assertParallelBatchMatchesLegacy(
                    compiler,
                    context,
                    """
                            SELECT h.offset, count() c, sum(r1.r1v) s1, sum(r2.r2v) s2
                            FROM (SELECT * FROM tj_left LIMIT 500) l
                            HORIZON JOIN tj_r1 r1 ON (k)
                            HORIZON JOIN tj_r2 r2 ON (k)
                            RANGE FROM -1s TO 1s STEP 1s AS h
                            ORDER BY h.offset
                            """
            );
            // F4: ASOF JOIN with a large per-query memory limit (64 MiB).
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                assertParallelBatchMatchesLegacy(
                        compiler,
                        context,
                        "SELECT count() c, sum(a.v) sv, sum(b.r1v) sr FROM tj_left a ASOF JOIN tj_r1 b ON (k)"
                );
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Scheduler F5: cooperative mode() finish cancellation completes promptly and leaks zero memory.
     */
    @Test
    public void testModeFinishCancellationNoLeak() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE mode_cancel AS (
                                SELECT (x % 2)::INT g, x v FROM long_sequence(200_000)
                            )
                            """
            );
            final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine, 0);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, cb)) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = engine.select("SELECT g, mode(v) FROM mode_cancel GROUP BY g", ctx);
                     RecordCursor c = f.getCursor(ctx)) {
                    cb.cancel();
                    while (c.hasNext()) {
                        // poll until cooperative cancellation stops execution
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled exception, got: " + e.getMessage(), e.isInterruption());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            // Also trip mid-execution via a counting breaker to exercise HashGroupBy/GroupReader finish.
            final SqlExecutionCircuitBreaker countingCb = tripAfterChecksBreaker(3);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, countingCb)) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = engine.select("SELECT g, mode(v) FROM mode_cancel GROUP BY g", ctx);
                     RecordCursor c = f.getCursor(ctx)) {
                    while (c.hasNext()) {
                        // poll until breaker trips
                    }
                    Assert.fail("expected counting cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled exception, got: " + e.getMessage(), e.isInterruption());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            // Normal execution after cancellation must succeed cleanly.
            assertBatchAndLegacy(
                    "SELECT g, count(v) c FROM mode_cancel GROUP BY g ORDER BY g",
                    "g\tc\n0\t100000\n1\t100000\n"
            );
        });
    }

    /**
     * Expr M1, M2, M3, H7, P3: weak-filter plain-column aggregates, anchored & class-run regex on
     * VARCHAR/STRING/Parquet, BETWEEN behind another condition (+ bad cast), strpos(text, short),
     * strpos > 0, lower(x) = 'ascii' (with U+0130 & U+212A), and CONCAT behind guard.
     */
    @Test
    public void testExprWeakFilterRegexBetweenStrposLowerAndConcat() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE ex_p3 AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 1_000_000L)::TIMESTAMP ts,
                                    x::INT i,
                                    (x % 10)::INT j,
                                    (x * 3)::LONG l2,
                                    (x * 0.5)::DOUBLE d,
                                    CASE WHEN x % 7 = 0 THEN NULL ELSE (1_700_000_000_000L + x * 1_000L)::DATE END dt,
                                    CASE
                                        WHEN x % 6 = 0 THEN 'https://www.example.com/item/1234567/final'
                                        WHEN x % 6 = 1 THEN 'http://www.example.com/123456/end'
                                        WHEN x % 6 = 2 THEN 'https://api.example.com/final'
                                        WHEN x % 6 = 3 THEN 'KİLO'
                                        WHEN x % 6 = 4 THEN 'İD'
                                        ELSE 'other_abc_value'
                                    END::VARCHAR v,
                                    CASE
                                        WHEN x % 6 = 0 THEN 'https://www.example.com/item/1234567/final'
                                        WHEN x % 6 = 1 THEN 'http://www.example.com/123456/end'
                                        WHEN x % 6 = 2 THEN 'https://api.example.com/final'
                                        WHEN x % 6 = 3 THEN 'KİLO'
                                        WHEN x % 6 = 4 THEN 'İD'
                                        ELSE 'other_abc_value'
                                    END::STRING s,
                                    CASE WHEN x % 3 = 0 THEN 99::SHORT WHEN x % 3 = 1 THEN 0::SHORT ELSE 97::SHORT END sh
                                FROM long_sequence(4_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            // Convert partition to Parquet to also exercise Parquet VARCHAR_SLICE regex/LIKE paths (M2).
            execute("ALTER TABLE ex_p3 CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // M1: weak filter + plain-column aggregate.
            // sum(101..4000) = (101 + 4000) * 3900 / 2 = 7_996_950; *3 = 23_990_850; *0.5 = 3_998_475.0
            assertBatchAndLegacy(
                    "SELECT count() c, sum(l2) sl, sum(d) sd FROM ex_p3 WHERE i > 100",
                    "c\tsl\tsd\n3900\t23990850\t3998475.0\n"
            );

            // M2: anchored & class-run regex on Parquet VARCHAR_SLICE and STRING.
            final String[] regexSqls = {
                    "SELECT count() c FROM ex_p3 WHERE v ~ '^https?://www'",
                    "SELECT count() c FROM ex_p3 WHERE v ~ '^https'",
                    "SELECT count() c FROM ex_p3 WHERE v ~ 'final$'",
                    "SELECT count() c FROM ex_p3 WHERE v ~ '[0-9]{6}'",
                    "SELECT count() c FROM ex_p3 WHERE v ~ '/[0-9]{7}'",
                    "SELECT count() c FROM ex_p3 WHERE s ~ '[0-9]{6}'",
                    "SELECT count() c FROM ex_p3 WHERE s ~ '/[0-9]{7}'",
                    "SELECT count() c FROM ex_p3 WHERE s ~ '^https?://www'",
                    "SELECT count() c FROM ex_p3 WHERE s ~ 'final$'"
            };
            for (String sql : regexSqls) {
                assertBatchMatchesLegacyExact(sql);
            }

            // M3: DATE / LONG / TIMESTAMP BETWEEN behind another condition (with NULLs).
            final String[] betweenSqls = {
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND dt BETWEEN '2023-11-14T22:15:00.000000Z' AND '2023-11-14T22:45:00.000000Z'",
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND l2 BETWEEN 300 AND 9000",
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND ts BETWEEN '2023-11-14T22:15:00.000000Z' AND '2023-11-14T22:45:00.000000Z'"
            };
            for (String sql : betweenSqls) {
                assertBatchMatchesLegacyExact(sql);
            }

            // P3: strpos(text, short_col), strpos > 0, lower(col) = 'kilo'/'id' with U+0130 & U+212A.
            final String[] textSqls = {
                    "SELECT sum(strpos(s, sh)) ps, sum(strpos(v, sh)) pv FROM ex_p3",
                    "SELECT count() c FROM ex_p3 WHERE strpos(v, 'abc') > 0",
                    "SELECT count() c FROM ex_p3 WHERE strpos(v, 'abc') >= 1",
                    "SELECT sum(strpos(v, 'abc')) p, count() c FROM ex_p3 WHERE strpos(v, 'abc') > 0",
                    "SELECT count() c FROM ex_p3 WHERE strpos(s, 'abc') > 0",
                    "SELECT count() c FROM ex_p3 WHERE lower(v) = 'kilo'",
                    "SELECT count() c FROM ex_p3 WHERE lower(v) = 'id'",
                    "SELECT count() c FROM ex_p3 WHERE lower(s) = 'kilo'",
                    "SELECT count() c FROM ex_p3 WHERE lower(s) = 'id'"
            };
            for (String sql : textSqls) {
                assertBatchMatchesLegacyExact(sql);
            }
        });
    }

    /**
     * Group V2, Time L3, Time M7, H6: cancelling +-1e308 sums, exact avg(LONG) > 2^53, WINDOW JOIN
     * text first/last/min/max on Parquet under memory limit, and WindowSlices cancellation under -ea.
     */
    @Test
    public void testExtremeSumsExactLongAvgAndWindowJoinTextOnParquet() throws Exception {
        assertMemoryLeak(() -> {
            // Group V2 & Time L3.
            execute("CREATE TABLE v2_l3 (g INT, d DOUBLE, l LONG)");
            execute(
                    """
                            INSERT INTO v2_l3
                            SELECT
                                (x % 2)::INT,
                                CASE WHEN x % 2 = 0 THEN 1e308 ELSE -1e308 END,
                                CASE WHEN x % 2 = 0 THEN 9007199254740993L ELSE 9007199254740995L END
                            FROM long_sequence(128)
                            """
            );
            assertBatchAndLegacy(
                    "SELECT sum(d) sd, avg(d) ad, ksum(d) kd, nsum(d) nd FROM v2_l3",
                    "sd\tad\tkd\tnd\n0.0\t0.0\t0.0\t0.0\n"
            );
            // Verify exact i128 avg(LONG) above 2^53 where naive f64 accumulation loses low bits.
            execute("CREATE TABLE l3_exact (l LONG)");
            execute(
                    """
                            INSERT INTO l3_exact
                            SELECT CASE WHEN x = 1 THEN 9007199254741121L ELSE 9007199254740993L END
                            FROM long_sequence(128)
                            """
            );
            final QueryEngine prevL3 = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT avg(l) al FROM v2_l3")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns("al\n9.007199254740994E15\n");
                assertQuery("SELECT avg(l) al FROM l3_exact")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns("al\n9.007199254740994E15\n");
            } finally {
                sqlExecutionContext.setQueryEngine(prevL3);
            }

            // Time M7 + H6: WINDOW JOIN on Parquet with text min/max/first/last under a memory limit,
            // plus cancellation mid-WINDOW JOIN to confirm `-ea` never trips on `hasPendingFrameBatch`.
            execute(
                    """
                            CREATE TABLE wj_l AS (
                                SELECT (1_700_000_000_000_000L + x * 10_000L)::TIMESTAMP ts, (x % 4)::SYMBOL sym
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            CREATE TABLE wj_r AS (
                                SELECT
                                    (1_700_000_000_000_000L + x * 1_000L)::TIMESTAMP ts,
                                    (x % 4)::SYMBOL sym,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE ('txt_' || (x % 23))::VARCHAR END v,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE ('str_' || (x % 19))::STRING END s,
                                    x::INT flag
                                FROM long_sequence(2_500)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute("ALTER TABLE wj_r CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final String wjSql = """
                    SELECT
                        a.ts,
                        first(b.v) fv,
                        first_not_null(b.v) fnv,
                        last(b.v) lv,
                        last_not_null(b.v) lnv,
                        min(b.v) minv,
                        max(b.v) maxv,
                        min(b.s) mins,
                        max(b.s) maxs
                    FROM wj_l a
                    WINDOW JOIN wj_r b
                        ON a.sym = b.sym AND b.flag >= 0
                        RANGE BETWEEN 200000 PRECEDING AND 50000 FOLLOWING
                    ORDER BY a.ts
                    """;
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                assertBatchMatchesLegacyExact(wjSql);

                // H6: cancel WINDOW JOIN over Parquet with a right-side filter stage under a memory
                // limit at several trip points (including mid-slice); must throw cancellation cleanly
                // without tripping `-ea` FrameReader `hasPendingFrameBatch` assertion.
                for (int tripAt : new int[]{1, 3, 6}) {
                    final SqlExecutionCircuitBreaker cb = tripAfterChecksBreaker(tripAt);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1)
                            .with(sqlExecutionContext.getSecurityContext(), null, null, -1, cb)) {
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory f = engine.select(wjSql, cancelCtx);
                             RecordCursor c = f.getCursor(cancelCtx)) {
                            while (c.hasNext()) {
                                // keep advancing until circuit breaker trips
                            }
                            Assert.fail("expected cancellation on WindowSlices at tripAt=" + tripAt);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected interruption at tripAt=" + tripAt + ", got: " + e.getMessage(), e.isInterruption());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    /**
     * Join M5: keyless SEMI/ANTI inequality joins (`Fold::Extremes`) return exact results with NULLs.
     */
    @Test
    public void testKeylessInequalitySemiAntiJoinExtremes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ex_a (v LONG)");
            execute("CREATE TABLE ex_b (v LONG)");
            execute("INSERT INTO ex_a VALUES (1), (5), (10), (20), (NULL)");
            execute("INSERT INTO ex_b VALUES (3), (12), (NULL), (7), (15)");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                // Cross-check QuestDB's NULL >= NULL / NULL <= NULL semantics against LEGACY CROSS JOIN.
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String ltOracle;
                final String geOracle;
                try (RecordCursorFactory f = select("SELECT DISTINCT a.v FROM ex_a a CROSS JOIN ex_b b WHERE a.v < b.v ORDER BY a.v")) {
                    ltOracle = print(f);
                }
                try (RecordCursorFactory f = select("SELECT DISTINCT a.v FROM ex_a a CROSS JOIN ex_b b WHERE a.v >= b.v ORDER BY a.v")) {
                    geOracle = print(f);
                }
                TestUtils.assertEquals("v\n1\n5\n10\n", ltOracle);
                TestUtils.assertEquals("v\nnull\n5\n10\n20\n", geOracle);

                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT a.v FROM ex_a a WHERE EXISTS (SELECT 1 FROM ex_b b WHERE a.v < b.v) ORDER BY a.v")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns(ltOracle);
                assertQuery("SELECT a.v FROM ex_a a WHERE NOT EXISTS (SELECT 1 FROM ex_b b WHERE a.v > b.v) ORDER BY a.v")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns("v\nnull\n1\n");
                assertQuery("SELECT a.v FROM ex_a a WHERE EXISTS (SELECT 1 FROM ex_b b WHERE a.v >= b.v) ORDER BY a.v")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns(geOracle);
                assertQuery("SELECT a.v FROM ex_a a WHERE NOT EXISTS (SELECT 1 FROM ex_b b WHERE a.v <= b.v) ORDER BY a.v")
                        .noLeakCheck().noRandomAccess().sizeMayVary()
                        .returns("v\n20\n");
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }
}
