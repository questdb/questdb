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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.plan.BatchPlannerTestHooks;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive parity, execution-mode, failure-path, and resource-lifecycle tests for zero-materialization
 * fused HORIZON JOIN + GROUP BY across Modes A0 (direct-single) and A1 (direct-offset), plus
 * clean fallback of hash-keyed GROUP BY to the ordinary HORIZON JOIN + Hash Group By plan.
 */
public class FusedHorizonAggregateTest extends AbstractCairoTest {

    @After
    public void resetFusionHook() {
        BatchPlannerTestHooks.setHorizonAggFusionDisabled(false);
    }

    @Test(timeout = 120_000)
    public void testAllAggregateFamiliesAndFilterAndDecimal() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            ('s' || (x % 5))::SYMBOL sym,
                            (x % 7)::INT grp,
                            (x * 1.5)::DOUBLE tprice,
                            ((x % 11) * 1.25)::DECIMAL(18, 4) tdec,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(800)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT
                            ('s' || (x % 5))::SYMBOL sym,
                            (CASE WHEN x % 3 = 0 THEN 'v0' ELSE ('v' || (x % 4)) END)::SYMBOL venue,
                            (CASE WHEN x % 3 = 0 THEN 1 ELSE (x % 9) END)::INT qbucket,
                            (100.0 + (x % 37) * 0.5)::DOUBLE bid,
                            ((x % 37) * 10_000 + x)::DOUBLE bid_key,
                            ((x % 13) * 2.5)::DECIMAL(18, 4) qdec,
                            ((x % 17) * 3.125)::DECIMAL(38, 6) qdec38,
                            ('txt_' || (x % 11))::VARCHAR vtxt,
                            ('str_' || (x % 7))::STRING stxt,
                            ('2024-01-01'::TIMESTAMP + x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                // Mode A1 (direct-offset): core aggregates + ordered token aggregates + FILTER + DECIMAL
                assertFusedParity(compiler, context, """
                        SELECT %sh.offset,
                               count() c_all,
                               count(q.bid) c_bid,
                               count(DISTINCT q.venue) cd_sym,
                               count(DISTINCT q.qbucket) cd_int,
                               sum(q.bid) s_bid,
                               avg(q.bid) a_bid,
                               min(q.bid) mn_bid,
                               max(q.bid) mx_bid,
                               first(q.bid) f_bid,
                               last(q.bid) l_bid,
                               first_not_null(q.venue) fnn_sym,
                               last_not_null(q.venue) lnn_sym,
                               arg_min(q.venue, q.bid_key) amin_v,
                               arg_max(q.venue, q.bid_key) amax_v,
                               round(stddev_samp(q.bid), 6) sd_bid,
                               percentile_disc(q.bid, 0.5) p50,
                               mode(q.qbucket) m_int,
                               mode(q.venue) m_sym,
                               sum(q.qdec) s_dec18,
                               avg(q.qdec38) a_dec38,
                               count() FILTER (WHERE q.qbucket > 3) c_filt,
                               sum(q.bid - t.tprice) FILTER (WHERE q.bid > 105.0) s_filt_expr
                        FROM t
                        HORIZON JOIN q ON (sym) RANGE FROM -2s TO 2s STEP 1s AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""".formatted(hint), "direct-offset");

                // Mode A0 (direct-single): ungrouped deterministic aggregates + isOrdered (Morsels path)
                assertFusedParity(compiler, context, """
                        SELECT %scount() c_all,
                               sum(q.bid) s_bid,
                               avg(q.bid) a_bid,
                               first(q.bid) f_bid,
                               last(q.bid) l_bid,
                               sum(q.qdec) s_dec,
                               count() FILTER (WHERE h.offset >= 0) c_nonneg
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 5s) AS h""".formatted(hint), "direct-single");
                assertFusedParity(compiler, context, """
                        SELECT %scount() c_all,
                               isOrdered(t.ts) ord_ts,
                               sum(q.bid) s_bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 5s) AS h""".formatted(hint), "direct-single");

                // Hash-keyed GROUP BY (t.sym, h.offset) falls back to ordinary HORIZON JOIN + Hash Group By
                assertFallbackParity(compiler, context, """
                        SELECT %st.sym,
                               h.offset,
                               count() c,
                               sum(q.bid) s,
                               first(q.vtxt) f_v,
                               last(q.vtxt) l_v,
                               string_agg(q.vtxt, ',') sa_vc,
                               mode(q.venue) m_v,
                               sum(q.qdec) FILTER (WHERE q.qbucket %% 2 = 0) s_dec_even
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (-1s, 0s, 2s) AS h
                        GROUP BY t.sym, h.offset
                        ORDER BY t.sym, h.offset""".formatted(hint));
            }

            // Verify string_agg max buffer length error propagates cleanly in fused Mode A1.
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 32);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("""
                    SELECT h.offset, string_agg(q.stxt, ',') sa
                    FROM t
                    HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY h.offset""", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected string_agg max size error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "exceeds max size");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 1_048_576);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testDirectSingleDirectOffsetAndFallbackRangesListsLimits() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE trades AS (
                        SELECT
                            ('sym' || (x % 6))::SYMBOL sym,
                            (x * 1.1)::DOUBLE price,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE quotes AS (
                        SELECT
                            ('sym' || (x % 6))::SYMBOL sym,
                            ('v' || (x % 3))::SYMBOL venue,
                            (100.0 + (x % 50))::DOUBLE bid,
                            (101.0 + (x % 50))::DOUBLE ask,
                            ('2024-01-01'::TIMESTAMP + x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                // K = 1 (single offset)
                final String k1Out = assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, avg(q.bid) a, sum(q.ask - q.bid) spread
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) LIST (0s) AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""".formatted(hint), "direct-offset");
                TestUtils.assertContains(k1Out, "0\t1200\t");
                TestUtils.assertContains(k1Out, "\t1200.0\n");

                // K = 5 with ORDER BY DESC, positive LIMIT, and negative LIMIT
                assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, round(avg(q.bid - t.price), 6) markout
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) LIST (-5s, -1s, 0s, 1s, 5s) AS h
                        GROUP BY h.offset
                        ORDER BY h.offset DESC
                        LIMIT 3""".formatted(hint), "direct-offset");

                assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, round(avg(q.bid - t.price), 6) markout
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) LIST (-5s, -1s, 0s, 1s, 5s) AS h
                        GROUP BY h.offset
                        ORDER BY h.offset ASC
                        LIMIT -2""".formatted(hint), "direct-offset");

                // K = 61 (RANGE -30s..30s STEP 1s)
                assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, avg(q.bid) a
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) RANGE FROM -30s TO 30s STEP 1s AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""".formatted(hint), "direct-offset");

                // Hash-keyed GROUP BY (q.venue, h.offset) and timestamp_floor(h.timestamp) fall back cleanly
                assertFallbackParity(compiler, context, """
                        SELECT %sq.venue, h.offset, count() c, sum(q.bid) s
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) LIST (-2s, 0s, 2s) AS h
                        GROUP BY q.venue, h.offset
                        ORDER BY q.venue, h.offset""".formatted(hint));

                assertFallbackParity(compiler, context, """
                        SELECT %stimestamp_floor('10m', h.timestamp) bucket, count() c, avg(q.bid) a
                        FROM trades t
                        HORIZON JOIN quotes q ON (sym) LIST (0s, 5s) AS h
                        GROUP BY bucket
                        ORDER BY bucket""".formatted(hint));
            }

            // Large K = 1000 offsets (tests DirectOffset multi-chunk parallel merge + cooperative Yield)
            assertFusedParity(compiler, context, """
                    SELECT /*+ parallel(4) */ h.offset, count() c, sum(q.bid) s
                    FROM trades t
                    HORIZON JOIN quotes q ON (sym) RANGE FROM 0s TO 999s STEP 1s AS h
                    GROUP BY h.offset
                    ORDER BY h.offset
                    LIMIT 25""".strip(), "direct-offset");
        });
    }

    @Test(timeout = 120_000)
    public void testEdgeCasesEmptyNullsCrossResolutionMultiSlaveCollectedWalParquetO3() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1. Empty master & empty right
            engine.execute("CREATE TABLE empty_m (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE empty_r (sym SYMBOL, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    CREATE TABLE non_empty_m AS (
                        SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE ('s' || (x % 3))::SYMBOL END sym,
                               x::DOUBLE v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE non_empty_r AS (
                        SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE ('s' || (x % 3))::SYMBOL END sym,
                               (50.0 + x)::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Empty master: Mode A0 emits 1 row (count=0, sum=null); Mode A1 and hash-keyed fallback emit 0 rows.
            TestUtils.assertEquals("c\ts\n0\tnull\n", assertFusedParity(compiler, context,
                    "SELECT count() c, sum(r.bid) s FROM empty_m m HORIZON JOIN non_empty_r r ON (sym) LIST (0s, 1s) AS h",
                    "direct-single"));
            TestUtils.assertEquals("offset\tc\ts\n", assertFusedParity(compiler, context,
                    "SELECT h.offset, count() c, sum(r.bid) s FROM empty_m m HORIZON JOIN non_empty_r r ON (sym) LIST (0s, 1s) AS h GROUP BY h.offset ORDER BY h.offset",
                    "direct-offset"));
            TestUtils.assertEquals("sym\toffset\tc\n", assertFallbackParity(compiler, context,
                    "SELECT m.sym, h.offset, count() c FROM empty_m m HORIZON JOIN non_empty_r r ON (sym) LIST (0s, 1s) AS h GROUP BY m.sym, h.offset ORDER BY m.sym, h.offset"));

            // Empty right + NULL keys
            TestUtils.assertEquals(
                    "offset\tc\tcb\ts\n-1000000\t200\t0\tnull\n0\t200\t0\tnull\n1000000\t200\t0\tnull\n",
                    assertFusedParity(compiler, context,
                            "SELECT h.offset, count() c, count(r.bid) cb, sum(r.bid) s FROM non_empty_m m HORIZON JOIN empty_r r ON (sym) LIST (-1s, 0s, 1s) AS h GROUP BY h.offset ORDER BY h.offset",
                            "direct-offset")
            );
            assertFallbackParity(compiler, context,
                    "SELECT m.sym, h.offset, count() c, sum(r.bid) s FROM non_empty_m m HORIZON JOIN non_empty_r r ON (sym) LIST (0s, 2s) AS h GROUP BY m.sym, h.offset ORDER BY m.sym, h.offset");

            // 2. Cross-resolution TIMESTAMP (micro) x TIMESTAMP_NS (nano)
            engine.execute("""
                    CREATE TABLE r_ns AS (
                        SELECT ('s' || (x % 3))::SYMBOL sym,
                               (10.0 + x)::DOUBLE px,
                               ('2024-01-01'::TIMESTAMP_NS + x * 1_000_000_000L)::TIMESTAMP_NS ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            assertFusedParity(compiler, context, """
                    SELECT h.offset, count() c, avg(r.px) a
                    FROM non_empty_m m
                    HORIZON JOIN r_ns r ON (sym) LIST (-1s, 0s, 1s) AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""", "direct-offset");
            assertFusedParity(compiler, context, """
                    SELECT h.offset, count() c, avg(m.v) a
                    FROM r_ns r
                    HORIZON JOIN non_empty_m m ON (sym) LIST (-1s, 0s, 1s) AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""", "direct-offset");

            // 3. Filtered-slave (FrameReader EVALUATE path) + Multi-slave with Collected subquery
            engine.execute("""
                    CREATE TABLE r2 AS (
                        SELECT ('s' || (x % 3))::SYMBOL sym,
                               (200.0 + x)::DOUBLE ask,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(250)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            assertFusedParity(compiler, context, """
                    SELECT h.offset, count() c, avg(r.bid) b
                    FROM non_empty_m m
                    HORIZON JOIN (non_empty_r WHERE bid > 100.0) r ON (sym)
                    LIST (-2s, 0s, 2s) AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""", "direct-offset");
            assertFusedParity(compiler, context, """
                    SELECT h.offset, count() c, avg(r.bid) b, avg(r2.ask) a
                    FROM non_empty_m m
                    HORIZON JOIN (non_empty_r WHERE bid > 100.0) r ON (sym)
                    HORIZON JOIN (SELECT sym, ask + 1.0 ask, ts FROM r2 WHERE ask % 2 = 0) r2 ON (sym)
                    LIST (-2s, 0s, 2s) AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""", "direct-offset");
        });

        // 4. WAL + O3 + Parquet partitions on a dedicated dbRoot (avoids tables.d.lock clash with AbstractCairoTest.engine)
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration walConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final TestWorkerPool pool = new TestWorkerPool("fused-horizon-wal", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (walEngine, walCompiler, walContext) -> {
                walEngine.execute("CREATE TABLE wm (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL", walContext);
                walEngine.execute("CREATE TABLE wr (sym SYMBOL, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL", walContext);
                walEngine.execute("""
                        INSERT INTO wm
                        SELECT ('s' || (x % 4))::SYMBOL, x::DOUBLE, ('2024-01-01'::TIMESTAMP + x * 20_000_000)::TIMESTAMP
                        FROM long_sequence(500)""", walContext);
                // Out-of-order insert into earlier hour
                walEngine.execute("""
                        INSERT INTO wm
                        SELECT ('s' || (x % 4))::SYMBOL, (x * 2)::DOUBLE, ('2024-01-01T00:05:00'::TIMESTAMP + x * 5_000_000)::TIMESTAMP
                        FROM long_sequence(100)""", walContext);
                walEngine.execute("""
                        INSERT INTO wr
                        SELECT ('s' || (x % 4))::SYMBOL, (10.0 + x)::DOUBLE, ('2024-01-01'::TIMESTAMP + x * 10_000_000)::TIMESTAMP
                        FROM long_sequence(1_000)""", walContext);
                drainWalQueue(walEngine);
                walEngine.execute("ALTER TABLE wm CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02:00:00'", walContext);
                walEngine.execute("ALTER TABLE wr CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02:00:00'", walContext);
                drainWalQueue(walEngine);

                assertFusedParity(walCompiler, walContext, """
                        SELECT h.offset, count() c, sum(r.bid) s, first(r.bid) f, last(r.bid) l
                        FROM wm m
                        HORIZON JOIN wr r ON (sym) RANGE FROM -10s TO 10s STEP 5s AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""", "direct-offset");
            }, walConfig, LOG);
        });
    }

    @Test(timeout = 120_000)
    public void testFallbacksToUnfused() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT ('s' || (x % 3))::SYMBOL sym,
                               (40.0 + (x % 5) * 0.01)::DOUBLE lat,
                               (-74.0 + (x % 5) * 0.01)::DOUBLE lon,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT ('s' || (x % 3))::SYMBOL sym,
                               (10.0 + x)::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // 1. GROUPING SETS above HORIZON JOIN -> must NOT fuse
            // Same sym appears every 3s in both t and q, so both 0s and 1s match q_x = t_x (bid = 10 + x).
            // s0: x=3,6,...,198 (66 rows, sum=7293); s1: x=1,4,...,199 (67 rows, sum=7370); s2: x=2,5,...,200 (67 rows, sum=7437).
            TestUtils.assertEquals("""
                    sym\toff\tc\ts
                    \tnull\t400\t44200.0
                    \t0\t200\t22100.0
                    \t1000000\t200\t22100.0
                    s0\t0\t66\t7293.0
                    s0\t1000000\t66\t7293.0
                    s1\t0\t67\t7370.0
                    s1\t1000000\t67\t7370.0
                    s2\t0\t67\t7437.0
                    s2\t1000000\t67\t7437.0
                    """, assertFallbackParity(compiler, context, """
                    SELECT sym, off, count() c, sum(bid) s
                    FROM (
                        SELECT t.sym sym, h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    )
                    GROUP BY GROUPING SETS ((sym, off), (off), ())
                    ORDER BY sym, off"""));

            // 2. IS_ORDERED with grouping key (hasMergesInOrder with keys) -> must NOT fuse
            TestUtils.assertEquals(
                    "off\tord\tc\n0\ttrue\t200\n1000000\ttrue\t200\n",
                    assertFallbackParity(compiler, context, """
                            SELECT off, isOrdered(ts) ord, count() c
                            FROM (
                                SELECT t.ts ts, h.offset off
                                FROM t
                                HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                            )
                            GROUP BY off
                            ORDER BY off""")
            );

            // 3. HAVERSINE_DIST_DEG with grouping key (hasMergesInOrder with keys) -> must NOT fuse
            final String haversineOut = assertFallbackParity(compiler, context, """
                    SELECT off, haversine_dist_deg(lat, lon, ts) d
                    FROM (
                        SELECT t.lat lat, t.lon lon, t.ts ts, h.offset off
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    )
                    GROUP BY off
                    ORDER BY off""");
            final String haversineDirect = batchRows(compiler, context, "SELECT haversine_dist_deg(lat, lon, ts) d FROM t");
            final String expectedDist = haversineDirect.split("\n")[1];
            TestUtils.assertEquals("off\td\n0\t" + expectedDist + "\n1000000\t" + expectedDist + "\n", haversineOut);

            // 4. Volatile rnd_double() in post-horizon filter -> must NOT fuse
            final String volatileSql = """
                    SELECT off, count() c
                    FROM (
                        SELECT h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    )
                    WHERE rnd_double() >= 0.0
                    GROUP BY off
                    ORDER BY off""";
            final String plan = explainBatch(compiler, context, volatileSql);
            Assert.assertFalse("volatile post-horizon filter must not fuse:\n" + plan, plan.contains("FusedHorizonAggregate"));
            TestUtils.assertEquals("off\tc\n0\t200\n1000000\t200\n", assertFallbackParity(compiler, context, volatileSql));
        });
    }

    @Test(timeout = 120_000)
    public void testOuterSqlContextsAndExplainAnalyzeAndBindVariables() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               x::DOUBLE px,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               (50.0 + (x % 30))::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE labels AS (
                        SELECT (x * 1_000_000L) off_us, ('L' || x)::STRING lbl
                        FROM long_sequence(5)
                    )""", context);

            // HAVING + CTE + post-horizon WHERE + JOIN above fused horizon aggregate
            assertFusedParity(compiler, context, """
                    WITH agg AS (
                        SELECT off, count() c, avg(bid) a
                        FROM (
                            SELECT h.offset off, q.bid bid
                            FROM t
                            HORIZON JOIN q ON (sym) LIST (0s, 1s, 2s, 3s, 4s) AS h
                        )
                        WHERE bid > 55.0
                        GROUP BY off
                        HAVING count() > 50
                    )
                    SELECT agg.off, agg.c, agg.a, l.lbl
                    FROM agg
                    JOIN labels l ON agg.off = l.off_us
                    ORDER BY agg.off""", "direct-offset");

            // Subquery + UNION ALL above fused horizon aggregate
            TestUtils.assertEquals("""
                    offset\tc
                    0\t400
                    1000000\t400
                    2000000\t400
                    3000000\t400
                    """, assertFusedParity(compiler, context, """
                    SELECT offset, c FROM (
                        SELECT h.offset offset, count() c
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                        GROUP BY h.offset
                    )
                    UNION ALL
                    SELECT offset, c FROM (
                        SELECT h.offset offset, count() c
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (2s, 3s) AS h
                        GROUP BY h.offset
                    )
                    ORDER BY offset""", "direct-offset"));

            // EXPLAIN ANALYZE executes cleanly and reports FusedHorizonAggregate with exact row counts (no double-counting).
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("""
                    EXPLAIN ANALYZE
                    SELECT off, count() c, avg(bid) a
                    FROM (
                        SELECT h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 2s) AS h
                    )
                    WHERE bid > 60.0
                    GROUP BY off
                    ORDER BY off""", context).getRecordCursorFactory()) {
                final String analyzeOut = rows(factory, context);
                TestUtils.assertContains(analyzeOut, "FusedHorizonAggregate");
                TestUtils.assertContains(analyzeOut, "expanded rows: 1200");
                TestUtils.assertContains(analyzeOut, "filtered rows:");
                // Outer Group By must report exactly 3 output groups (not double-counted with partial groups).
                boolean sawGroupBy3 = false;
                for (String line : analyzeOut.split("\n")) {
                    if (line.contains("Group By") && line.contains("|       4 |    3 |")) {
                        sawGroupBy3 = true;
                    }
                }
                Assert.assertTrue("expected outer Group By to report exact 3 rows in:\n" + analyzeOut, sawGroupBy3);
            }

            // Bind variable $1 inside post-horizon WHERE, reused with two bind values!
            context.getBindVariableService().clear();
            context.getBindVariableService().setDouble(0, 60.0);
            final String bindSql = """
                    SELECT off, count() c, sum(bid) s
                    FROM (
                        SELECT h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 2s) AS h
                    )
                    WHERE bid > $1
                    GROUP BY off
                    ORDER BY off""";
            TestUtils.assertEquals(
                    "off\tc\ts\n0\t247\t17290.0\n1000000\t247\t17290.0\n2000000\t247\t17290.0\n",
                    assertFusedParity(compiler, context, bindSql, "direct-offset")
            );
            context.getBindVariableService().setDouble(0, 72.0);
            TestUtils.assertEquals(
                    "off\tc\ts\n0\t91\t6916.0\n1000000\t91\t6916.0\n2000000\t91\t6916.0\n",
                    assertFusedParity(compiler, context, bindSql, "direct-offset")
            );
        });
    }

    @Test(timeout = 120_000)
    public void testPostHorizonFilterShortCircuitsFallibleProject() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT 'A'::SYMBOL sym, '2024-01-01T00:00:00'::TIMESTAMP ts
                        FROM long_sequence(1)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE q (sym SYMBOL, bid DOUBLE, tag CHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO q VALUES
                        ('A', 0.0, 'x', '2024-01-01T00:00:00'),
                        ('A', 4.0, '7', '2024-01-01T00:00:01')""", context);

            // Offset 0s matches bid=0.0, tag='x' -> dropped by post-horizon WHERE bid > 0 BEFORE CAST(tag AS LONG) runs!
            // Offset 1s matches bid=4.0, tag='7' -> passes and projects CAST('7' AS LONG) = 7.
            final String guardedSql = """
                    SELECT off, sum(tag::LONG) s, count() c
                    FROM (
                        SELECT h.offset off, q.bid bid, q.tag tag
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    )
                    WHERE bid > 0.0
                    GROUP BY off
                    ORDER BY off""";
            TestUtils.assertEquals(
                    "off\ts\tc\n1000000\t7\t1\n",
                    assertFusedParity(compiler, context, guardedSql, "direct-offset")
            );

            // Without the guard filter, offset 0s hits CAST('x' AS LONG) and MUST raise a cast error!
            final String unguardedSql = """
                    SELECT h.offset, sum(q.tag::LONG) s
                    FROM t
                    HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY h.offset""";
            final String plan = explainBatch(compiler, context, unguardedSql);
            TestUtils.assertContains(plan, "FusedHorizonAggregate");
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(unguardedSql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected cast failure on 'x'::LONG");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible");
                }
            }

            // Filter itself failing on 'x'::LONG must propagate the exact error cleanly.
            final String failingFilterSql = """
                    SELECT off, count() c
                    FROM (
                        SELECT h.offset off, q.tag tag
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    )
                    WHERE tag::LONG > 0
                    GROUP BY off""";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(failingFilterSql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected filter cast failure on 'x'::LONG");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible");
                }
            }
        });
    }

    /**
     * The groups that the drivers found stay for the next execution. The tracker of the one that found them pays for none of
     * them once it ended, whichever driver they are from: it serves another query then.
     */
    @Test(timeout = 120_000)
    public void testTheTrackerPaysForNoGroupsThatStay() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        final String[][] queryCases = {
                {
                        "SELECT count() c, sum(q.bid) s FROM @ t HORIZON JOIN q ON (sym) LIST (0s, 2s) AS h",
                        "c\ts\n2000\t1001000.0\n"
                },
                {
                        "SELECT h.offset, count() c, sum(q.bid) s FROM @ t HORIZON JOIN q ON (sym) LIST (0s, 2s) AS h GROUP BY h.offset ORDER BY h.offset",
                        "offset\tc\ts\n0\t1000\t500500.0\n2000000\t1000\t500500.0\n"
                },
                {
                        "SELECT t.sym, h.offset, count() c, sum(q.bid) s FROM @ t HORIZON JOIN q ON (sym) LIST (0s, 2s) AS h"
                                + " GROUP BY t.sym, h.offset ORDER BY t.sym, h.offset",
                        """
                                sym\toffset\tc\ts
                                s0\t0\t200\t100500.0
                                s0\t2000000\t200\t100500.0
                                s1\t0\t200\t99700.0
                                s1\t2000000\t200\t99700.0
                                s2\t0\t200\t99900.0
                                s2\t2000000\t200\t99900.0
                                s3\t0\t200\t100100.0
                                s3\t2000000\t200\t100100.0
                                s4\t0\t200\t100300.0
                                s4\t2000000\t200\t100300.0
                                """
                },
        };
        final DriverMeeting meeting = new DriverMeeting();
        TestLatchedCounterFunctionFactory.reset(meeting);
        try {
            assertOnWorkers(4, (engine, compiler, context, _) -> {
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT ('s' || (x % 5))::SYMBOL sym, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(1_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("""
                        CREATE TABLE q AS (
                            SELECT ('s' || (x % 5))::SYMBOL sym, x::DOUBLE bid, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(1_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                final PerQueryMemoryTrackerProvider trackers = (PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider();
                // what the trackers still count as they go back to the pool
                final List<Long> charged = new CopyOnWriteArrayList<>();
                engine.getBatchTestHooks().setSmallDataShared(true);
                try {
                    for (String[] tc : queryCases) {
                        final String sql = tc[0];
                        final String expected = tc[1];
                        final String shared = sql.replace("@", "(t WHERE test_latched_counter())");
                        if (!sql.contains("GROUP BY t.sym")) {
                            TestUtils.assertContains(explainBatch(compiler, context, shared), "FusedHorizonAggregate");
                        }
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(shared, context).getRecordCursorFactory()) {
                            for (int i = 0; i < 3; i++) {
                                meeting.begin();
                                charged.clear();
                                trackers.setReleaseListener(tracker -> charged.add(tracker.getUsed()));
                                try {
                                    TestUtils.assertEquals(sql, expected, rows(factory, context));
                                } finally {
                                    trackers.setReleaseListener(null);
                                }
                                Assert.assertEquals(sql + ", execution " + i, List.of(0L), charged);
                            }
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    @Test(timeout = 120_000)
    public void testZeroFiberLaunches1TRewindMemoryLimitAndCancellation() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT ('s' || (x % 5))::SYMBOL sym,
                               x::DOUBLE px,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(1_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT ('s' || (x % 5))::SYMBOL sym,
                               (100.0 + x)::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            // 1. Verify ZERO fiber launches on /*+ parallel(1) */ across Modes A0, A1, B!
            final String[][] singleThreadCases = {
                    {
                            "SELECT /*+ parallel(1) */ count() c, sum(q.bid) s FROM t HORIZON JOIN q ON (sym) LIST (0s, 1s, 5s) AS h",
                            expectedZeroFiberSingle()
                    },
                    {
                            "SELECT /*+ parallel(1) */ h.offset, count() c, avg(q.bid) a FROM t HORIZON JOIN q ON (sym) RANGE FROM -5s TO 5s STEP 1s AS h GROUP BY h.offset ORDER BY h.offset",
                            expectedZeroFiberRangeAvg(-5, 5)
                    },
                    {
                            "SELECT /*+ parallel(1) */ t.sym, h.offset, count() c, sum(q.bid) s FROM t HORIZON JOIN q ON (sym) LIST (0s, 2s) AS h GROUP BY t.sym, h.offset ORDER BY t.sym, h.offset",
                            expectedZeroFiberBySym()
                    }
            };
            for (String[] tc : singleThreadCases) {
                final String sql = tc[0];
                final String expected = tc[1];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final long before = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    // Execute 3 times including toTop() reuse on same factory!
                    for (int run = 0; run < 3; run++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            TestUtils.assertEquals("run " + run + " " + sql, expected, sink.toString());
                            cursor.toTop();
                            sink.clear();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            TestUtils.assertEquals("toTop run " + run + " " + sql, expected, sink.toString());
                        }
                    }
                    Assert.assertEquals("expected 0 fiber launches on 1T fused horizon agg: " + sql,
                            before, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }

            // 2. Tight MemoryTracker OOM + Parquet FrameAdmission eviction sweep -> 0 leaks, clean recovery!
            final String oomSql = """
                    SELECT /*+ parallel(4) */ h.offset, count() c, sum(q.bid) s
                    FROM t
                    HORIZON JOIN q ON (sym) RANGE FROM -10s TO 10s STEP 1s AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""";
            assertBatchMemoryLimit(engine, context, oomSql, 16 * 1024L);
            final String expectedOom = expectedZeroFiberRangeSum(-10, 10);
            try {
                for (long limit : new long[]{64 * 1024L, 256 * 1024L, 1024 * 1024L}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(oomSql, context).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            TestUtils.assertEquals("limit=" + limit, expectedOom, sink.toString());
                        } catch (CairoException e) {
                            Assert.assertTrue("expected OOM error at limit=" + limit + ", got: " + e.getFlyweightMessage(),
                                    e.isOutOfMemory());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            // Verify clean subsequent execution after OOM breaches!
            TestUtils.assertEquals(expectedOom, assertFusedParity(compiler, context, oomSql, "direct-offset"));

            // 3. Cooperative Yield + CircuitBreaker cancellation during large K=1000 expansion!
            final AtomicInteger checks = new AtomicInteger();
            final AtomicBooleanCircuitBreaker cancellingBreaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    if (checks.incrementAndGet() > 3) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }

                @Override
                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                    if (checks.incrementAndGet() > 3) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            };
            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1);
            cancelCtx.with(context.getSecurityContext(), null, null, -1, cancellingBreaker);
            cancelCtx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("""
                    SELECT /*+ parallel(1) */ h.offset, count() c, sum(q.bid) s
                    FROM t
                    HORIZON JOIN q ON (sym) RANGE FROM 0s TO 999s STEP 1s AS h
                    GROUP BY h.offset""", cancelCtx).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected cancellation exception");
                } catch (CairoException e) {
                    Assert.assertTrue("expected query cancelled, got: " + e.getFlyweightMessage(), e.isInterruption());
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testDefaultPageFrameLongMasterBatchesDirectMergeChunksMultiChunkAndZeroAggregates() throws Exception {
        // Use server default CAIRO_SQL_PAGE_FRAME_MAX_ROWS (1_000_000) so a single master frame has
        // > 4,096 rows (> 2,048 BATCH_ROWS), verifying SlicedInput slicing into BatchFusedHorizonAggregate!
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t_long AS (
                        SELECT ('s' || (x % 6))::SYMBOL sym,
                               (x % 100)::DOUBLE px,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY MONTH""", context);
            engine.execute("""
                    CREATE TABLE q_long AS (
                        SELECT ('s' || (x % 6))::SYMBOL sym,
                               (100.0 + (x % 50))::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(5_500)
                    ) TIMESTAMP(ts) PARTITION BY MONTH""", context);

            // 1. Default page frame (> 4,096 rows/frame) across Modes A0, A1, and hash-keyed fallback on 1T and 4T!
            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                assertFusedParity(compiler, context, """
                        SELECT %scount() c, sum(q.bid) s, first(q.bid) f, last(q.bid) l
                        FROM t_long t
                        HORIZON JOIN q_long q ON (sym) LIST (0s, 2s) AS h""".formatted(hint), "direct-single");
                assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, sum(q.bid) s, first(q.bid) f, last(q.bid) l
                        FROM t_long t
                        HORIZON JOIN q_long q ON (sym) LIST (-2s, 0s, 2s) AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""".formatted(hint), "direct-offset");
                assertFallbackParity(compiler, context, """
                        SELECT %st.sym, h.offset, count() c, sum(q.bid) s
                        FROM t_long t
                        HORIZON JOIN q_long q ON (sym) LIST (0s, 2s) AS h
                        GROUP BY t.sym, h.offset
                        ORDER BY t.sym, h.offset""".formatted(hint));
            }

            // 2. Parallel DirectOffset MergeChunks path (K = 300 >= DIRECT_MERGE_CHUNK = 256 on parallel(4))
            engine.execute("""
                    CREATE TABLE t_mc AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(600)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            assertFusedParity(compiler, context, """
                    SELECT /*+ parallel(4) */ h.offset, count() c, sum(q.bid) s, round(avg(q.bid), 6) a
                    FROM t_mc t
                    HORIZON JOIN q_long q ON (sym) RANGE FROM 0s TO 299s STEP 1s AS h
                    GROUP BY h.offset
                    ORDER BY h.offset""", "direct-offset");

            // 3. Multi-chunk DirectOffset (K = 2,100 > 2,048 BATCH_ROWS -> grid.offset > 0), unfiltered and with post-horizon WHERE
            engine.execute("""
                    CREATE TABLE t_small AS (
                        SELECT ('s' || (x % 3))::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                assertFusedParity(compiler, context, """
                        SELECT %sh.offset, count() c, sum(q.bid) s
                        FROM t_small t
                        HORIZON JOIN q_long q ON (sym) RANGE FROM 0s TO 2099s STEP 1s AS h
                        GROUP BY h.offset
                        ORDER BY h.offset
                        LIMIT 20""".formatted(hint), "direct-offset");
                assertFusedParity(compiler, context, """
                        SELECT %soff, count() c, sum(bid) s
                        FROM (
                            SELECT h.offset off, q.bid bid
                            FROM t_small t
                            HORIZON JOIN q_long q ON (sym) RANGE FROM 0s TO 2099s STEP 1s AS h
                        )
                        WHERE bid > 120.0
                        GROUP BY off
                        ORDER BY off
                        LIMIT 20""".formatted(hint), "direct-offset");
            }

            // 4. Zero-aggregate GROUP BY (state_size == 0) across DirectOffset, hash-keyed fallback, and DirectSingle (pruned aggregate)
            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                TestUtils.assertEquals("offset\n-2000000\n0\n3000000\n", assertFusedParity(compiler, context, """
                        SELECT %sh.offset
                        FROM t_small t
                        HORIZON JOIN q_long q ON (sym) LIST (-2s, 0s, 3s) AS h
                        GROUP BY h.offset
                        ORDER BY h.offset""".formatted(hint), "direct-offset"));
                TestUtils.assertEquals("""
                        sym\toffset
                        s0\t-2000000
                        s0\t0
                        s0\t3000000
                        s1\t-2000000
                        s1\t0
                        s1\t3000000
                        s2\t-2000000
                        s2\t0
                        s2\t3000000
                        """, assertFallbackParity(compiler, context, """
                        SELECT %st.sym, h.offset
                        FROM t_small t
                        HORIZON JOIN q_long q ON (sym) LIST (-2s, 0s, 3s) AS h
                        GROUP BY t.sym, h.offset
                        ORDER BY t.sym, h.offset""".formatted(hint)));
                TestUtils.assertEquals("c\n1\n", assertFusedParity(compiler, context, """
                        SELECT %s1 AS c
                        FROM (
                            SELECT count() cnt
                            FROM t_small t
                            HORIZON JOIN q_long q ON (sym) LIST (0s, 1s) AS h
                        )""".formatted(hint), "direct-single"));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testComputedSymbolsUnopenedSlaveSymbolsPendingResumeAndParallelErrors() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE q AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               (CASE WHEN x % 3 = 0 THEN 'v0' ELSE ('v' || (x % 4)) END)::SYMBOL venue,
                               (CASE WHEN x % 3 = 0 THEN 'tag_0' ELSE ('tag_' || (x % 5)) END)::VARCHAR vtxt,
                               (CASE WHEN x % 3 = 0 THEN 'tag_0' ELSE ('tag_' || (x % 5)) END)::STRING stxt,
                               (100.0 + (x % 30))::DOUBLE bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(450)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE empty_q (sym SYMBOL, venue SYMBOL, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    CREATE TABLE early_t AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               ('2023-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // 1. Computed SYMBOL (CAST(q.vtxt AS SYMBOL)) on parallel(4) in ProjectPlan & AggregatePlan
            assertFallbackParity(compiler, context, """
                    SELECT /*+ parallel(4) */ sym_c, off, count() c, sum(bid) s
                    FROM (
                        SELECT q.vtxt::SYMBOL sym_c, h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 2s) AS h
                    )
                    GROUP BY sym_c, off
                    ORDER BY sym_c, off""");
            assertFusedParity(compiler, context, """
                    SELECT /*+ parallel(4) */ off,
                           first(sym_c) f_s,
                           last(sym_c) l_s,
                           mode(sym_c) m_s,
                           count(DISTINCT sym_c) cd_s
                    FROM (
                        SELECT h.offset off, q.vtxt::SYMBOL sym_c
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 2s) AS h
                    )
                    GROUP BY off
                    ORDER BY off""", "direct-offset");

            // 2. Unopened-frame / all-NULL slave SYMBOL column (empty slave & early master preceding first slave row)
            for (String hint : new String[]{"/*+ parallel(1) */ ", "/*+ parallel(4) */ "}) {
                for (String[] pair : new String[][]{{"t", "empty_q", "800"}, {"early_t", "q", "200"}}) {
                    final String m = pair[0];
                    final String r = pair[1];
                    final String expectedTotal = pair[2];
                    TestUtils.assertEquals("off\tc\n", assertFusedParity(compiler, context, """
                            SELECT %soff, count() c
                            FROM (
                                SELECT h.offset off, r.venue venue
                                FROM %s m
                                HORIZON JOIN %s r ON (sym) LIST (0s, 1s) AS h
                            )
                            WHERE venue = 'v0'
                            GROUP BY off
                            ORDER BY off""".formatted(hint, m, r), "direct-offset"));
                    TestUtils.assertEquals("venue\tc\n\t" + expectedTotal + "\n", assertFallbackParity(compiler, context, """
                            SELECT %sr.venue, count() c
                            FROM %s m
                            HORIZON JOIN %s r ON (sym) LIST (0s, 1s) AS h
                            GROUP BY r.venue
                            ORDER BY r.venue""".formatted(hint, m, r)));
                    TestUtils.assertEquals("offset\tcd_v\tsa_v\tm_v\n0\t0\t\t\n1000000\t0\t\t\n", assertFusedParity(compiler, context, """
                            SELECT %sh.offset,
                                   count(DISTINCT r.venue) cd_v,
                                   string_agg(r.venue, ',') sa_v,
                                   mode(r.venue) m_v
                            FROM %s m
                            HORIZON JOIN %s r ON (sym) LIST (0s, 1s) AS h
                            GROUP BY h.offset
                            ORDER BY h.offset""".formatted(hint, m, r), "direct-offset"));
                }
            }

            // 3. QueryPendingException suspend & resume inside BatchFusedHorizonAggregate.execute() -> exact rows & exact expandedRows!
            final String pendingSql = """
                    SELECT /*+ parallel(4) */ off, count() c, sum(bid) s
                    FROM (
                        SELECT h.offset off, q.bid bid
                        FROM t
                        HORIZON JOIN q ON (sym) LIST (0s, 1s, 2s) AS h
                    )
                    WHERE bid > 105.0
                    GROUP BY off
                    ORDER BY off""";
            final String expectedPending = "off\tc\ts\n0\t317\t37200.0\n1000000\t317\t37200.0\n2000000\t317\t37200.0\n";
            for (String sqlVariant : new String[]{pendingSql, pendingSql.replace("parallel(4)", "parallel(1)")}) {
                final AtomicInteger fired = new AtomicInteger();
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (stage != BatchTestHooks.OPEN_STEP && fired.incrementAndGet() <= 3) {
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                        throw QueryPendingException.INSTANCE;
                    }
                });
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = batchRows(compiler, context, sqlVariant);
                    TestUtils.assertEquals("pending resume rows: " + sqlVariant, expectedPending, actual);
                    Assert.assertTrue("expected pending injection to fire on " + sqlVariant, fired.get() > 0);
                    fired.set(0);
                    final String analyzeOut = batchRows(compiler, context, "EXPLAIN ANALYZE " + sqlVariant);
                    TestUtils.assertContains(analyzeOut, "expanded rows: 1200");
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }
            }

            // 3b. Yielding QueryPendingException: single 128-row master batch x 1,101 offsets = 140,928 > 64 * 2,048,
            // firing stage == 0 on both initial entry and HAVE_MORE_OUTPUT re-entry while isBegun == true.
            engine.execute("""
                    CREATE TABLE t_yield AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(128)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String yieldPendingSql = """
                    SELECT /*+ parallel(4) */ h.offset, count() c, sum(q.bid) s
                    FROM t_yield t
                    HORIZON JOIN q ON (sym) RANGE FROM 0s TO 1100s STEP 1s AS h
                    GROUP BY h.offset
                    ORDER BY h.offset
                    LIMIT 25""";
            final String expectedYieldPending = expectedYieldPendingRows();
            for (String sqlVariant : new String[]{yieldPendingSql, yieldPendingSql.replace("parallel(4)", "parallel(1)")}) {
                final AtomicInteger fired = new AtomicInteger();
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (stage == 0 && fired.incrementAndGet() <= 4) {
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                        throw QueryPendingException.INSTANCE;
                    }
                });
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = batchRows(compiler, context, sqlVariant);
                    TestUtils.assertEquals("yielding pending resume rows: " + sqlVariant, expectedYieldPending, actual);
                    Assert.assertTrue("expected stage 0 pending on initial + HAVE_MORE_OUTPUT re-entry for " + sqlVariant + ", fired=" + fired.get(), fired.get() >= 2);
                    fired.set(0);
                    final String analyzeOut = batchRows(compiler, context, "EXPLAIN ANALYZE " + sqlVariant);
                    TestUtils.assertContains(analyzeOut, "expanded rows: 140928");
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }
            }

            // 4. Parallel(4) non-batch-ending CellError (guarded vs unguarded CHAR->INT cast), string_agg limit, array_agg limit, and timestamp overflow
            engine.execute("""
                    CREATE TABLE q_err AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym,
                               (CASE WHEN x = 200 THEN 'x'::CHAR ELSE '7'::CHAR END) tag,
                               (CASE WHEN x = 200 THEN 0 ELSE 1 END)::INT ok,
                               (x::DOUBLE) bid,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            // Guarded by post-horizon WHERE ok = 1 on parallel(4) -> succeeds!
            TestUtils.assertEquals(
                    "off\ts\tc\n0\t2793\t399\n1000000\t2793\t399\n",
                    assertFusedParity(compiler, context, """
                            SELECT /*+ parallel(4) */ off, sum(tag::INT) s, count() c
                            FROM (
                                SELECT h.offset off, q.tag tag, q.ok ok
                                FROM t
                                HORIZON JOIN q_err q ON (sym) LIST (0s, 1s) AS h
                            )
                            WHERE ok = 1
                            GROUP BY off
                            ORDER BY off""", "direct-offset")
            );
            // Unguarded CHAR->INT cast on parallel(4) (DirectOffset & fallback HashGroupBy) -> throws ImplicitCastException cleanly, 0 leaks!
            context.setQueryEngine(QueryEngine.BATCH);
            for (String errSql : new String[]{
                    """
                    SELECT /*+ parallel(4) */ h.offset, sum(q.tag::INT) s
                    FROM t
                    HORIZON JOIN q_err q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY h.offset""",
                    """
                    SELECT /*+ parallel(4) */ t.sym, h.offset, sum(q.tag::INT) s
                    FROM t
                    HORIZON JOIN q_err q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY t.sym, h.offset"""
            }) {
                try (RecordCursorFactory factory = compiler.compile(errSql, context).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                        Assert.fail("expected parallel(4) cast failure on 'x'::INT for:\n" + errSql);
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible");
                    }
                }
            }
            // Parallel(4) string_agg(STRING) max buffer limit (DirectGrouped::check_texts)
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 32);
            try (RecordCursorFactory factory = compiler.compile("""
                    SELECT /*+ parallel(4) */ h.offset, string_agg(q.stxt, ',') sa
                    FROM t
                    HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY h.offset""", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected parallel(4) string_agg max size error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "exceeds max size");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 1_048_576);
            }
            // Parallel(4) array_agg max element count limit
            setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 16);
            try (RecordCursorFactory factory = compiler.compile("""
                    SELECT /*+ parallel(4) */ h.offset, array_agg(q.bid) arr
                    FROM t
                    HORIZON JOIN q ON (sym) LIST (0s, 1s) AS h
                    GROUP BY h.offset""", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected parallel(4) array_agg element count limit error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "maxArrayElementCount");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 10_000_000);
            }
            // Parallel(4) horizon timestamp overflow -> clean CairoException, 0 leaks!
            engine.execute("CREATE TABLE t_ovf (sym SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t_ovf VALUES ('s0', '2261-12-31T00:00:00.000000000Z')", context);
            try (RecordCursorFactory factory = compiler.compile("""
                    SELECT /*+ parallel(4) */ h.offset, count() c
                    FROM t_ovf t
                    HORIZON JOIN q ON (sym) LIST (0s, 200d) AS h
                    GROUP BY h.offset""", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), new StringSink());
                    Assert.fail("expected horizon timestamp overflow error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "horizon timestamp overflow");
                }
            }
        });
    }

    private static String assertFallbackParity(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String plan = explainBatch(compiler, context, sql);
        Assert.assertFalse("expected fallback to unfused for:\n" + sql + "\nplan:\n" + plan, plan.contains("FusedHorizonAggregate"));
        final String batchOut;
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            batchOut = rows(factory, context);
            TestUtils.assertEquals("fallback second pass: " + sql, batchOut, rows(factory, context));
        }
        if (sql.contains("/*+ parallel(4) */")) {
            final String serialOut = batchRows(compiler, context, sql.replace("/*+ parallel(4) */", "/*+ parallel(1) */"));
            TestUtils.assertEquals("fallback parallel(4) vs parallel(1): " + sql, serialOut, batchOut);
        }
        return batchOut;
    }

    private static String assertFusedParity(SqlCompiler compiler, SqlExecutionContext context, String sql, String expectedMode) throws SqlException {
        BatchPlannerTestHooks.setHorizonAggFusionDisabled(false);
        final String fusedPlan = explainBatch(compiler, context, sql);
        TestUtils.assertContains("expected FusedHorizonAggregate in EXPLAIN for:\n" + sql + "\nplan:\n" + fusedPlan,
                fusedPlan, "FusedHorizonAggregate");
        TestUtils.assertContains("expected mode=" + expectedMode + " in EXPLAIN for:\n" + sql + "\nplan:\n" + fusedPlan,
                fusedPlan, "mode=" + expectedMode);

        final String fusedOut;
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            fusedOut = rows(factory, context);
            // Second pass via toTop() confirms deterministic re-read & renew lifecycle.
            final String fusedReRead = rows(factory, context);
            TestUtils.assertEquals("fused second pass: " + sql, fusedOut, fusedReRead);
        }

        final String unfusedOut;
        BatchPlannerTestHooks.setHorizonAggFusionDisabled(true);
        try {
            final String unfusedPlan = explainBatch(compiler, context, sql);
            Assert.assertFalse("fusion toggle failed to disable fusion:\n" + unfusedPlan, unfusedPlan.contains("FusedHorizonAggregate"));
            unfusedOut = batchRows(compiler, context, sql);
        } finally {
            BatchPlannerTestHooks.setHorizonAggFusionDisabled(false);
        }
        TestUtils.assertEquals("fused vs unfused batch: " + sql, unfusedOut, fusedOut);
        return fusedOut;
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("fused-horizon-agg", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, pool.getFiberRuntime()), configuration, LOG);
        });
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static String expectedYieldPendingRows() {
        final StringSink sink = new StringSink();
        sink.put("offset\tc\ts\n");
        for (int offSec = 0; offSec < 25; offSec++) {
            double sum = 0.0;
            for (int tx = 1; tx <= 128; tx++) {
                final int hi = Math.min(450, tx + offSec);
                final int qx = hi - Math.floorMod(hi - tx, 4);
                sum += 100.0 + (qx % 30);
            }
            sink.put((long) offSec * 1_000_000L).put("\t128\t").put(sum).put('\n');
        }
        return sink.toString();
    }

    private static String expectedZeroFiberBySym() {
        final StringSink sink = new StringSink();
        sink.put("sym\toffset\tc\ts\n");
        final int[] offsets = {0, 2};
        for (int sym = 0; sym < 5; sym++) {
            for (int offSec : offsets) {
                int cnt = 0;
                double sum = 0.0;
                for (int tx = 1; tx <= 1_500; tx++) {
                    if (tx % 5 != sym) {
                        continue;
                    }
                    cnt++;
                    final int qx = zeroFiberMatchedQuote(tx, offSec);
                    if (qx >= 1) {
                        sum += 100.0 + qx;
                    }
                }
                sink.put('s').put(sym).put('\t').put((long) offSec * 1_000_000L).put('\t').put(cnt).put('\t').put(sum).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedZeroFiberRangeAvg(int fromSec, int toSec) {
        final StringSink sink = new StringSink();
        sink.put("offset\tc\ta\n");
        for (int offSec = fromSec; offSec <= toSec; offSec++) {
            int matched = 0;
            double sum = 0.0;
            for (int tx = 1; tx <= 1_500; tx++) {
                final int qx = zeroFiberMatchedQuote(tx, offSec);
                if (qx >= 1) {
                    matched++;
                    sum += 100.0 + qx;
                }
            }
            sink.put((long) offSec * 1_000_000L).put("\t1500\t").put(sum / matched).put('\n');
        }
        return sink.toString();
    }

    private static String expectedZeroFiberRangeSum(int fromSec, int toSec) {
        final StringSink sink = new StringSink();
        sink.put("offset\tc\ts\n");
        for (int offSec = fromSec; offSec <= toSec; offSec++) {
            double sum = 0.0;
            for (int tx = 1; tx <= 1_500; tx++) {
                final int qx = zeroFiberMatchedQuote(tx, offSec);
                if (qx >= 1) {
                    sum += 100.0 + qx;
                }
            }
            sink.put((long) offSec * 1_000_000L).put("\t1500\t").put(sum).put('\n');
        }
        return sink.toString();
    }

    private static String expectedZeroFiberSingle() {
        double sum = 0.0;
        for (int offSec : new int[]{0, 1, 5}) {
            for (int tx = 1; tx <= 1_500; tx++) {
                final int qx = zeroFiberMatchedQuote(tx, offSec);
                if (qx >= 1) {
                    sum += 100.0 + qx;
                }
            }
        }
        final StringSink sink = new StringSink();
        sink.put("c\ts\n4500\t").put(sum).put('\n');
        return sink.toString();
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return batchRows(compiler, context, "EXPLAIN " + sql);
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static int zeroFiberMatchedQuote(int tx, int offSec) {
        final int target = 2 * tx + 2 * offSec;
        if (target < 1) {
            return -1;
        }
        final int hi = Math.min(3_000, target);
        final int qx = hi - Math.floorMod(hi - tx, 5);
        return qx >= 1 ? qx : -1;
    }

    /**
     * Keeps the first row of each driver until two drivers have one, so that several drivers find groups.
     */
    private static final class DriverMeeting implements TestLatchedCounterFunctionFactory.Callback {
        private final Set<Thread> drivers = ConcurrentHashMap.newKeySet();
        private volatile CountDownLatch arrivals;

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public boolean onGet(Record rec, int count) {
            if (drivers.add(Thread.currentThread())) {
                arrivals.countDown();
                try {
                    Assert.assertTrue("one driver took all rows", arrivals.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
            return true;
        }

        private void begin() {
            drivers.clear();
            arrivals = new CountDownLatch(2);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
