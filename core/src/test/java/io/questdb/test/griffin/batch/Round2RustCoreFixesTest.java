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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end SQL regression tests covering Round-2 Rust core fixes on the batch engine.
 */
public class Round2RustCoreFixesTest extends AbstractBatchEngineTest {

    private void assertBatch(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    protected void assertBatch(String sql, String expected, String timestampColumn) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().timestamp(timestampColumn).returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static String runParallelBatchTwice(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                final String batch = print(f, context);
                // Re-read the compiled cursor a second time to verify deterministic repeatability.
                TestUtils.assertEquals(sql + " (second pass)", batch, print(f, context));
                return batch;
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertParallelBatchTwice(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        TestUtils.assertEquals(sql, expected, runParallelBatchTwice(compiler, context, sql));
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

    /**
     * P0-5: multi-morsel single-bucket SAMPLE BY with mode, count_distinct, and string_distinct_agg
     * keeps memory bounded and produces exact results across 4 drivers.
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
            // Values 10_000..10_003 each appear 400 times (4-way mode tie); 1,024 + 4 = 1,028 distinct values;
            // string_distinct_agg of 's_0'..'s_255' joined by ',' has length 10*3 + 90*4 + 156*5 + 255 = 1,425.
            final String ungroupedActual = runParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT ts, mode(v) m, count_distinct(v) cd, length(string_distinct_agg(s, ',')) sl "
                            + "FROM sb_p05 SAMPLE BY 1y"
            );
            final String[] lines = ungroupedActual.split("\n", -1);
            Assert.assertEquals("ts\tm\tcd\tsl", lines[0]);
            Assert.assertEquals(3, lines.length);
            final String[] cells = lines[1].split("\t", -1);
            Assert.assertEquals("2023-01-01T00:00:00.000000Z", cells[0]);
            final long modeVal = Long.parseLong(cells[1]);
            Assert.assertTrue("expected mode in [10000, 10003], got " + modeVal, modeVal >= 10_000L && modeVal <= 10_003L);
            Assert.assertEquals("1028", cells[2]);
            Assert.assertEquals("1425", cells[3]);

            // Per group g in 0..3: mode(v) is uniquely 10_000 + g (count 400), count_distinct(v) = 256 + 1 = 257.
            assertParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT ts, g, mode(v) m, count_distinct(v) cd "
                            + "FROM sb_p05 SAMPLE BY 1y ORDER BY ts, g",
                    """
                            ts\tg\tm\tcd
                            2023-01-01T00:00:00.000000Z\t0\t10000\t257
                            2023-01-01T00:00:00.000000Z\t1\t10001\t257
                            2023-01-01T00:00:00.000000Z\t2\t10002\t257
                            2023-01-01T00:00:00.000000Z\t3\t10003\t257
                            """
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
            assertBatch(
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
            assertBatch(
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
            // Independent Java reference model (QuestDB JOIN matches NULL = NULL on SYMBOL keys).
            final Map<String, Long> smallMap = new HashMap<>();
            smallMap.put(null, 10L);
            for (int y = 2; y <= 25; y++) {
                smallMap.put("sym_" + (y * 200), y * 10L);
            }
            long joinCount = 0;
            long joinSv = 0;
            long joinSw = 0;
            long leftSv = 0;
            for (int x = 1; x <= 20_000; x++) {
                leftSv += x;
                final String sym = (x % 500 == 0) ? null : ("sym_" + (x % 8_000));
                if (smallMap.containsKey(sym)) {
                    joinCount++;
                    joinSv += x;
                    joinSw += smallMap.get(sym);
                }
            }

            // P1-8: large stored SYMBOL probe (8,000 symbols) vs small build (25 symbols + NULL).
            assertParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv, sum(b.w) sw FROM sym_big a JOIN sym_small b ON a.s = b.s",
                    "c\tsv\tsw\n" + joinCount + "\t" + joinSv + "\t" + joinSw + "\n"
            );
            assertParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv FROM sym_big a LEFT JOIN sym_small b ON a.s = b.s",
                    "c\tsv\n20000\t" + leftSv + "\n"
            );
            // P1-7: UNION ALL growing dictionary on probe side.
            assertParallelBatchTwice(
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
                            """,
                    "c\tsv\n" + joinCount + "\t" + joinSv + "\n"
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

            // Independent two-pointer reference for keyed ASOF (LONG k).
            final long[] lastR1ByK = new long[2048];
            Arrays.fill(lastR1ByK, Long.MIN_VALUE);
            int r = 1;
            long asofSv = 0;
            long asofSr = 0;
            for (int x = 1; x <= 8_000; x++) {
                final long lts = x * 5_000L;
                while (r <= 40_000 && r * 1_000L <= lts) {
                    lastR1ByK[r % 2048] = r * 3L;
                    r++;
                }
                asofSv += x;
                final long rv = lastR1ByK[x % 2048];
                if (rv != Long.MIN_VALUE) {
                    asofSr += rv;
                }
            }
            final String expectedAsofK = "c\tsv\tsr\n8000\t" + asofSv + "\t" + asofSr + "\n";

            // Independent two-pointer reference for sparse SYMBOL keyed ASOF (LIMIT 50).
            final long[] lastR1BySym = new long[5000];
            Arrays.fill(lastR1BySym, Long.MIN_VALUE);
            r = 1;
            long symSr = 0;
            for (int x = 1; x <= 50; x++) {
                final long lts = x * 5_000L;
                while (r <= 40_000 && r * 1_000L <= lts) {
                    lastR1BySym[r % 5000] = r * 3L;
                    r++;
                }
                final long rv = lastR1BySym[x % 5000];
                if (rv != Long.MIN_VALUE) {
                    symSr += rv;
                }
            }
            final String expectedAsofSym = "c\tsr\n50\t" + symSr + "\n";

            // Independent two-pointer reference for multi-table HORIZON JOIN (LIMIT 500, offsets -1s, 0s, 1s).
            final StringSink expectedHorizon = new StringSink();
            expectedHorizon.put("offset\tc\ts1\ts2\n");
            for (long offset : new long[]{-1_000_000L, 0L, 1_000_000L}) {
                final long[] last1 = new long[2048];
                final long[] last2 = new long[2048];
                Arrays.fill(last1, Long.MIN_VALUE);
                Arrays.fill(last2, Long.MIN_VALUE);
                int r1 = 1;
                int r2 = 1;
                long s1 = 0;
                long s2 = 0;
                boolean has1 = false;
                boolean has2 = false;
                for (int x = 1; x <= 500; x++) {
                    final long targetTs = x * 5_000L + offset;
                    while (r1 <= 40_000 && r1 * 1_000L <= targetTs) {
                        last1[r1 % 2048] = r1 * 3L;
                        r1++;
                    }
                    while (r2 <= 40_000 && r2 * 1_000L <= targetTs) {
                        last2[(r2 + 17) % 2048] = r2 * 7L;
                        r2++;
                    }
                    final long v1 = last1[x % 2048];
                    if (v1 != Long.MIN_VALUE) {
                        s1 += v1;
                        has1 = true;
                    }
                    final long v2 = last2[x % 2048];
                    if (v2 != Long.MIN_VALUE) {
                        s2 += v2;
                        has2 = true;
                    }
                }
                expectedHorizon.put(offset).put("\t500\t");
                if (has1) {
                    expectedHorizon.put(s1);
                } else {
                    expectedHorizon.put("null");
                }
                expectedHorizon.put('\t');
                if (has2) {
                    expectedHorizon.put(s2);
                } else {
                    expectedHorizon.put("null");
                }
                expectedHorizon.put('\n');
            }

            // P1-15: multi-thread keyed ASOF JOIN on LONG (`DirectFixed` + `SharedSegments`).
            assertParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT count() c, sum(a.v) sv, sum(b.r1v) sr FROM tj_left a ASOF JOIN tj_r1 b ON (k)",
                    expectedAsofK
            );
            // Time M5: sparse >4,096 SYMBOL keyed ASOF JOIN.
            assertParallelBatchTwice(
                    compiler,
                    context,
                    "SELECT count() c, sum(b.r1v) sr FROM (SELECT * FROM tj_left LIMIT 50) a ASOF JOIN tj_r1 b ON (sym)",
                    expectedAsofSym
            );
            // C4: multi-table HORIZON JOIN sharing DirectFixed key state across two right tables.
            assertParallelBatchTwice(
                    compiler,
                    context,
                    """
                            SELECT h.offset, count() c, sum(r1.r1v) s1, sum(r2.r2v) s2
                            FROM (SELECT * FROM tj_left LIMIT 500) l
                            HORIZON JOIN tj_r1 r1 ON (k)
                            HORIZON JOIN tj_r2 r2 ON (k)
                            RANGE FROM -1s TO 1s STEP 1s AS h
                            ORDER BY h.offset
                            """,
                    expectedHorizon.toString()
            );
            // F4: ASOF JOIN with a large per-query memory limit (64 MiB).
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                assertParallelBatchTwice(
                        compiler,
                        context,
                        "SELECT count() c, sum(a.v) sv, sum(b.r1v) sr FROM tj_left a ASOF JOIN tj_r1 b ON (k)",
                        expectedAsofK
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
            assertBatch(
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
            assertBatch(
                    "SELECT count() c, sum(l2) sl, sum(d) sd FROM ex_p3 WHERE i > 100",
                    "c\tsl\tsd\n3900\t23990850\t3998475.0\n"
            );

            // Independent reference counts over x = 1..4_000 for M2, M3, and P3.
            final long loTs = MicrosTimestampDriver.floor("2023-11-14T22:15:00.000000Z");
            final long hiTs = MicrosTimestampDriver.floor("2023-11-14T22:45:00.000000Z");
            final long loDt = loTs / 1_000L;
            final long hiDt = hiTs / 1_000L;
            long httpsWww = 0;
            long httpsPrefix = 0;
            long finalSuffix = 0;
            long digits6 = 0;
            long slashDigits7 = 0;
            long betweenDt = 0;
            long betweenL2 = 0;
            long betweenTs = 0;
            long sumStrposSh = 0;
            long abcCount = 0;
            long abcPosSum = 0;
            long lowerKilo = 0;
            long lowerId = 0;
            for (int x = 1; x <= 4_000; x++) {
                final int r6 = x % 6;
                final String text = switch (r6) {
                    case 0 -> "https://www.example.com/item/1234567/final";
                    case 1 -> "http://www.example.com/123456/end";
                    case 2 -> "https://api.example.com/final";
                    case 3 -> "KİLO";
                    case 4 -> "İD";
                    default -> "other_abc_value";
                };
                if (r6 == 0 || r6 == 1) {
                    httpsWww++;
                    digits6++;
                }
                if (r6 == 0 || r6 == 2) {
                    httpsPrefix++;
                    finalSuffix++;
                }
                if (r6 == 0) {
                    slashDigits7++;
                }
                final long ts = 1_700_000_000_000_000L + x * 1_000_000L;
                final long l2 = x * 3L;
                if (x % 10 != 5) {
                    if (x % 7 != 0) {
                        final long dt = 1_700_000_000_000L + x * 1_000L;
                        if (dt >= loDt && dt <= hiDt) {
                            betweenDt++;
                        }
                    }
                    if (l2 >= 300L && l2 <= 9_000L) {
                        betweenL2++;
                    }
                    if (ts >= loTs && ts <= hiTs) {
                        betweenTs++;
                    }
                }
                // sh: 99 ('c') when x%3==0, 0 (CharConstant.ZERO -> NULL) when x%3==1, 97 ('a') when x%3==2
                final int r3 = x % 3;
                if (r3 != 1) {
                    final char needle = (char) (r3 == 0 ? 99 : 97);
                    final int pos = text.indexOf(needle);
                    sumStrposSh += (pos >= 0 ? pos + 1 : 0);
                }
                final int abcIdx = text.indexOf("abc");
                if (abcIdx >= 0) {
                    abcCount++;
                    abcPosSum += abcIdx + 1;
                }
                if (r6 == 3) {
                    lowerKilo++;
                } else if (r6 == 4) {
                    lowerId++;
                }
            }

            // M2: anchored & class-run regex on Parquet VARCHAR_SLICE and STRING.
            assertBatch("SELECT count() c FROM ex_p3 WHERE v ~ '^https?://www'", "c\n" + httpsWww + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE v ~ '^https'", "c\n" + httpsPrefix + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE v ~ 'final$'", "c\n" + finalSuffix + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE v ~ '[0-9]{6}'", "c\n" + digits6 + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE v ~ '/[0-9]{7}'", "c\n" + slashDigits7 + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE s ~ '[0-9]{6}'", "c\n" + digits6 + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE s ~ '/[0-9]{7}'", "c\n" + slashDigits7 + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE s ~ '^https?://www'", "c\n" + httpsWww + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE s ~ 'final$'", "c\n" + finalSuffix + "\n");

            // M3: DATE / LONG / TIMESTAMP BETWEEN behind another condition (with NULLs).
            assertBatch(
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND dt BETWEEN '2023-11-14T22:15:00.000000Z' AND '2023-11-14T22:45:00.000000Z'",
                    "c\n" + betweenDt + "\n"
            );
            assertBatch(
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND l2 BETWEEN 300 AND 9000",
                    "c\n" + betweenL2 + "\n"
            );
            assertBatch(
                    "SELECT count() c FROM ex_p3 WHERE j <> 5 AND ts BETWEEN '2023-11-14T22:15:00.000000Z' AND '2023-11-14T22:45:00.000000Z'",
                    "c\n" + betweenTs + "\n"
            );

            // P3: strpos(text, short_col), strpos > 0, lower(col) = 'kilo'/'id' with U+0130 & U+212A.
            assertBatch(
                    "SELECT sum(strpos(s, sh)) ps, sum(strpos(v, sh)) pv FROM ex_p3",
                    "ps\tpv\n" + sumStrposSh + "\t" + sumStrposSh + "\n"
            );
            assertBatch("SELECT count() c FROM ex_p3 WHERE strpos(v, 'abc') > 0", "c\n" + abcCount + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE strpos(v, 'abc') >= 1", "c\n" + abcCount + "\n");
            assertBatch(
                    "SELECT sum(strpos(v, 'abc')) p, count() c FROM ex_p3 WHERE strpos(v, 'abc') > 0",
                    "p\tc\n" + abcPosSum + "\t" + abcCount + "\n"
            );
            assertBatch("SELECT count() c FROM ex_p3 WHERE strpos(s, 'abc') > 0", "c\n" + abcCount + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE lower(v) = 'kilo'", "c\n" + lowerKilo + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE lower(v) = 'id'", "c\n" + lowerId + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE lower(s) = 'kilo'", "c\n" + lowerKilo + "\n");
            assertBatch("SELECT count() c FROM ex_p3 WHERE lower(s) = 'id'", "c\n" + lowerId + "\n");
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
            assertBatch(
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
            final StringSink expectedWj = new StringSink();
            expectedWj.put("ts\tfv\tfnv\tlv\tlnv\tminv\tmaxv\tmins\tmaxs\n");
            for (int x = 1; x <= 200; x++) {
                final long aTs = 1_700_000_000_000_000L + x * 10_000L;
                final int sym = x % 4;
                final int yLo = x * 10 - 200;
                final int yHi = Math.min(2_500, x * 10 + 50);
                boolean hasAny = false;
                String fv = null;
                String fnv = null;
                String lv = null;
                String lnv = null;
                String minv = null;
                String maxv = null;
                String mins = null;
                String maxs = null;

                // Default WINDOW JOIN includes the prevailing row (< yLo) when no matching row exists at exact yLo.
                final boolean hasMatchAtLo = yLo >= 1 && yLo <= 2_500 && (yLo % 4) == sym;
                int prevailingY = -1;
                if (!hasMatchAtLo && yLo > 1) {
                    for (int py = Math.min(2_500, yLo - 1); py >= 1; py--) {
                        if ((py % 4) == sym) {
                            prevailingY = py;
                            break;
                        }
                    }
                }
                final int startY = Math.max(1, yLo);
                for (int phase = 0; phase < 2; phase++) {
                    final int fromY = phase == 0 ? prevailingY : startY;
                    final int toY = phase == 0 ? prevailingY : yHi;
                    if (fromY < 1) {
                        continue;
                    }
                    for (int y = fromY; y <= toY; y++) {
                        if ((y % 4) != sym) {
                            continue;
                        }
                        final String v = (y % 5 == 0) ? null : ("txt_" + (y % 23));
                        final String s = (y % 5 == 0) ? null : ("str_" + (y % 19));
                        if (!hasAny) {
                            hasAny = true;
                            fv = v;
                        }
                        lv = v;
                        if (v != null) {
                            if (fnv == null) {
                                fnv = v;
                            }
                            lnv = v;
                            if (minv == null || v.compareTo(minv) < 0) {
                                minv = v;
                            }
                            if (maxv == null || v.compareTo(maxv) > 0) {
                                maxv = v;
                            }
                        }
                        if (s != null) {
                            if (mins == null || s.compareTo(mins) < 0) {
                                mins = s;
                            }
                            if (maxs == null || s.compareTo(maxs) > 0) {
                                maxs = s;
                            }
                        }
                    }
                }
                MicrosTimestampDriver.INSTANCE.append(expectedWj, aTs);
                expectedWj.put('\t').put(fv != null ? fv : "")
                        .put('\t').put(fnv != null ? fnv : "")
                        .put('\t').put(lv != null ? lv : "")
                        .put('\t').put(lnv != null ? lnv : "")
                        .put('\t').put(minv != null ? minv : "")
                        .put('\t').put(maxv != null ? maxv : "")
                        .put('\t').put(mins != null ? mins : "")
                        .put('\t').put(maxs != null ? maxs : "")
                        .put('\n');
            }

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                assertBatch(wjSql, expectedWj.toString(), "ts");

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

            // QuestDB's NULL >= NULL / NULL <= NULL semantics match CROSS JOIN directly.
            final String ltExpected = "v\n1\n5\n10\n";
            final String geExpected = "v\nnull\n5\n10\n20\n";
            assertBatch("SELECT DISTINCT a.v FROM ex_a a CROSS JOIN ex_b b WHERE a.v < b.v ORDER BY a.v", ltExpected);
            assertBatch("SELECT DISTINCT a.v FROM ex_a a CROSS JOIN ex_b b WHERE a.v >= b.v ORDER BY a.v", geExpected);
            assertBatch("SELECT a.v FROM ex_a a WHERE EXISTS (SELECT 1 FROM ex_b b WHERE a.v < b.v) ORDER BY a.v", ltExpected);
            assertBatch("SELECT a.v FROM ex_a a WHERE NOT EXISTS (SELECT 1 FROM ex_b b WHERE a.v > b.v) ORDER BY a.v", "v\nnull\n1\n");
            assertBatch("SELECT a.v FROM ex_a a WHERE EXISTS (SELECT 1 FROM ex_b b WHERE a.v >= b.v) ORDER BY a.v", geExpected);
            assertBatch("SELECT a.v FROM ex_a a WHERE NOT EXISTS (SELECT 1 FROM ex_b b WHERE a.v <= b.v) ORDER BY a.v", "v\n20\n");
        });
    }
}
