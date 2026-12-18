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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ParallelGroupBySubqueryTest extends AbstractCairoTest {

    @Test
    public void testAdaptiveSymbolPatternPreservesIndexOnBitmapAndPeelsCoveringPosting() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE sym_t (" +
                            "ts TIMESTAMP, " +
                            "sym SYMBOL CAPACITY 256 CACHE INDEX CAPACITY 64, " +
                            "cov_sym SYMBOL CAPACITY 256 CACHE INDEX TYPE POSTING INCLUDE (acct, qty), " +
                            "acct SYMBOL CAPACITY 32 CACHE, " +
                            "qty LONG" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "INSERT INTO sym_t " +
                            "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 60_000_000L), " +
                            "('S_' || (x % 100))::SYMBOL, " +
                            "('S_' || (x % 100))::SYMBOL, " +
                            "('A_' || (x % 4))::SYMBOL, " +
                            "x " +
                            "FROM long_sequence(2_000)"
            );
            execute("CREATE VIEW v_bmp AS (SELECT ts, acct, qty FROM sym_t WHERE sym LIKE 'S_42')");
            execute("CREATE VIEW v_cov AS (SELECT ts, acct, qty FROM sym_t WHERE cov_sym LIKE 'S_42' AND qty > 100)");

            // Bitmap-indexed AdaptiveSymbolPattern stays unpeeled to keep O(matched rows) index lookup.
            assertQuery("SELECT acct, sum(qty) s, count() c FROM v_bmp GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord", "AdaptiveSymbolPattern")
                    .returns(
                            "acct\ts\tc\n" +
                                    "A_2\t19840\t20\n"
                    );

            // Covering POSTING INCLUDE wraps AdaptiveSymbolPattern under AsyncFilter and peels cleanly.
            assertQuery("SELECT acct, sum(qty) s, count() c FROM v_cov GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By", "AdaptiveSymbolPattern")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "acct\ts\tc\n" +
                                    "A_2\t19798\t19\n"
                    );
        });
    }

    @Test
    public void testBackwardScanSubqueryStaysUnpeeledForOrderDependentAggregates() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v_orders_desc AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON' ORDER BY ts DESC)");

            assertQuery("SELECT acct, first(qty) f, last(qty) l, sum(qty) s FROM v_orders_desc GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord")
                    .returns(
                            "acct\tf\tl\ts\n" +
                                    "A0\t68\t4\t492\n" +
                                    "A1\t69\t1\t490\n" +
                                    "A2\t66\t2\t488\n" +
                                    "A3\t71\t3\t561\n"
                    );
        });
    }

    @Test
    public void testColumnRenamesSwapsAliasesAndHiddenFilterColumn() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v_renamed AS (SELECT qty AS volume, acct AS account_id, ts AS event_ts FROM orders WHERE ex != 'XLON')");

            assertQuery("SELECT account_id, sum(volume) s, count() c FROM v_renamed GROUP BY account_id ORDER BY account_id")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "account_id\ts\tc\n" +
                                    "A0\t492\t14\n" +
                                    "A1\t490\t14\n" +
                                    "A2\t488\t14\n" +
                                    "A3\t561\t15\n"
                    );

            // Unkeyed GROUP BY with non-thread-safe aggregates over renamed view
            // (verifies per-worker compilation uses ProjectedBaseMetadata, not filterMetadata).
            assertQuery("SELECT count_distinct(account_id) d, sum(CASE WHEN cast(volume AS varchar) ~ '^[12]' THEN volume ELSE 0 END) s, count() c FROM v_renamed")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "d\ts\tc\n" +
                                    "4\t323\t57\n"
                    );

            // Hidden filter column must remain invisible.
            assertExceptionNoLeakCheck(
                    "SELECT ex, sum(volume) FROM v_renamed GROUP BY ex",
                    47,
                    "Invalid column: ex"
            );

            // Disabling parallel GROUP BY preserves the original SelectedRecord plan.
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertQuery("SELECT account_id, sum(volume) s FROM v_renamed GROUP BY account_id ORDER BY account_id")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("GroupBy vectorized: false", "SelectedRecord")
                        .withPlanNotContaining("Async JIT Group By", "Async Group By")
                        .returns(
                                "account_id\ts\n" +
                                        "A0\t492\n" +
                                        "A1\t490\n" +
                                        "A2\t488\n" +
                                        "A3\t561\n"
                        );
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(true);
            }
        });
    }

    @Test
    public void testFilteredViewsSubqueriesCtesStackedViewsAndParameterizedViews() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v1 AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON')");
            execute("CREATE VIEW v2 AS (SELECT qty AS q, acct AS a FROM v1)");
            execute("CREATE VIEW v3 AS (SELECT a AS account, q AS total_q FROM v2)");
            execute("CREATE VIEW v_param AS (DECLARE @skip := 'XLON' SELECT ts, acct, qty FROM orders WHERE ex != @skip)");

            String expected = "acct\ts\tc\n" +
                    "A0\t492\t14\n" +
                    "A1\t490\t14\n" +
                    "A2\t488\t14\n" +
                    "A3\t561\t15\n";

            // Single-layer view
            assertQuery("SELECT acct, sum(qty) s, count() c FROM v1 GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expected);

            // Inline filtered subquery
            assertQuery("SELECT acct, sum(qty) s, count() c FROM (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON') GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expected);

            // CTE
            assertQuery("WITH filtered AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON') SELECT acct, sum(qty) s, count() c FROM filtered GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expected);

            // 3-layer stacked renamed views (composes multiple SelectedRecord cross-indexes)
            assertQuery("SELECT account, sum(total_q) s, count() c FROM v3 GROUP BY account ORDER BY account")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "account\ts\tc\n" +
                                    "A0\t492\t14\n" +
                                    "A1\t490\t14\n" +
                                    "A2\t488\t14\n" +
                                    "A3\t561\t15\n"
                    );

            // Parameterized view
            assertQuery("SELECT acct, sum(qty) s, count() c FROM v_param GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expected);

            // Nested GROUP BY scalar subqueries deeper than MAX_RETAINED_PROJECTED_BASE_METADATA (8)
            // exercise pooled metadata growth and clear() trim.
            String deepNested = "SELECT first(acct) a FROM v1";
            for (int i = 0; i < 9; i++) {
                deepNested = "SELECT first(CASE WHEN acct IN (" + deepNested + ") THEN acct ELSE NULL END) a FROM v1";
            }
            assertQuery(deepNested)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns("a\nA1\n");

            // Non-stealable / non-page-frame inner shapes (Filter over LIMIT, LIMIT, VirtualRecord)
            // stay unpeeled cleanly.
            assertQuery("SELECT acct, sum(qty) s FROM (SELECT acct, qty FROM (SELECT ts, acct, qty, ex FROM orders LIMIT 10) WHERE ex != 'XLON') GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord", "Filter", "Limit")
                    .returns(
                            "acct\ts\n" +
                                    "A0\t12\n" +
                                    "A1\t10\n" +
                                    "A2\t8\n" +
                                    "A3\t10\n"
                    );
            assertQuery("SELECT acct, sum(qty) s FROM (SELECT acct, qty FROM orders WHERE ex != 'XLON' LIMIT 10) GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord", "Filter")
                    .returns(
                            "acct\ts\n" +
                                    "A0\t24\n" +
                                    "A1\t10\n" +
                                    "A2\t8\n" +
                                    "A3\t21\n"
                    );
            assertQuery("SELECT acct, sum(qty) s FROM (SELECT acct, qty + 1 AS qty FROM orders) GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("VirtualRecord")
                    .returns(
                            "acct\ts\n" +
                                    "A0\t629\n" +
                                    "A1\t648\n" +
                                    "A2\t666\n" +
                                    "A3\t684\n"
                    );

            // Non-parallelizable aggregate falls back cleanly to serial GroupBy
            assertQuery("SELECT acct, string_agg(cast(qty as string), ',') s FROM v1 WHERE qty <= 8 GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: false")
                    .withPlanNotContaining("Async JIT Group By")
                    .returns(
                            "acct\ts\n" +
                                    "A0\t4,8\n" +
                                    "A1\t1\n" +
                                    "A2\t2,6\n" +
                                    "A3\t3,7\n"
                    );
        });
    }

    @Test
    public void testGroupingSetsRollupAndDuplicateAliasProtection() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v_gs AS (SELECT ts, acct, side, qty FROM orders WHERE ex != 'XLON')");
            execute("CREATE VIEW v_dup AS (SELECT acct AS a1, acct AS a2, qty FROM orders WHERE ex != 'XLON')");

            assertQuery("SELECT acct, side, sum(qty) s FROM v_gs GROUP BY ROLLUP(acct, side) ORDER BY acct, side")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "groupingSets: true")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "acct\tside\ts\n" +
                                    "\t\t2031\n" +
                                    "A0\t\t492\n" +
                                    "A0\tBUY\t492\n" +
                                    "A1\t\t490\n" +
                                    "A1\tSELL\t490\n" +
                                    "A2\t\t488\n" +
                                    "A2\tBUY\t488\n" +
                                    "A3\t\t561\n" +
                                    "A3\tSELL\t561\n"
                    );

            // Duplicate physical column aliases under GROUPING SETS must NOT peel SelectedRecord.
            assertQuery("SELECT a1, a2, sum(qty) s FROM v_dup GROUP BY ROLLUP(a1, a2) ORDER BY a1, a2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord")
                    .returns(
                            "a1\ta2\ts\n" +
                                    "\t\t2031\n" +
                                    "A0\t\t492\n" +
                                    "A0\tA0\t492\n" +
                                    "A1\t\t490\n" +
                                    "A1\tA1\t490\n" +
                                    "A2\t\t488\n" +
                                    "A2\tA2\t488\n" +
                                    "A3\t\t561\n" +
                                    "A3\tA3\t561\n"
                    );
        });
    }

    @Test
    public void testMultiWorkerExecutionParquetJitAndOomCleanup() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE p_orders (ts TIMESTAMP, ex SYMBOL, acct SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        "INSERT INTO p_orders " +
                                "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 10 * 60_000_000L), " +
                                "CASE WHEN x % 5 = 0 THEN 'XLON' ELSE 'XNAS' END::SYMBOL, " +
                                "('A' || (x % 4))::SYMBOL, x " +
                                "FROM long_sequence(576)",
                        ctx
                );
                execute(compiler, "ALTER TABLE p_orders CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00Z'", ctx);
                execute(compiler, "CREATE VIEW v_p AS (SELECT ts, acct, qty FROM p_orders WHERE ex != 'XLON')", ctx);

                String query = "SELECT acct, sum(qty) s, count() c FROM v_p GROUP BY acct ORDER BY acct";
                String expected = "acct\ts\tc\n" +
                        "A0\t33640\t116\n" +
                        "A1\t33063\t115\n" +
                        "A2\t33062\t115\n" +
                        "A3\t33061\t115\n";

                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    ctx.setJitMode(jitMode);
                    assertQuery(query)
                            .noLeakCheck()
                            .expectSize()
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining("Async", "Group By")
                            .withPlanNotContaining("SelectedRecord")
                            .returns(expected);
                }
                ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

                // Multi-worker unkeyed non-thread-safe aggregate over swapped-column filtered view
                // verifies worker clones read projected qty1 (physical qty2), not physical qty1.
                execute(compiler, "CREATE TABLE t_swap (ts TIMESTAMP, ex SYMBOL, qty1 LONG, qty2 LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(
                        compiler,
                        "INSERT INTO t_swap " +
                                "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 6 * 3600_000_000L), " +
                                "CASE WHEN x % 5 = 0 THEN 'XLON' ELSE 'XNAS' END::SYMBOL, " +
                                "10L, 2000L " +
                                "FROM long_sequence(400)",
                        ctx
                );
                execute(compiler, "CREATE VIEW v_swap AS (SELECT ts, qty2 AS qty1, qty1 AS qty2 FROM t_swap WHERE ex != 'XLON')", ctx);
                for (int i = 0; i < 5; i++) {
                    assertQuery("SELECT sum(CASE WHEN cast(qty1 AS varchar) ~ '^[12]' THEN qty1 ELSE 0 END) s1, sum(qty2) s2, count() c FROM v_swap")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining("Async", "Group By")
                            .withPlanNotContaining("SelectedRecord")
                            .returns(
                                    "s1\ts2\tc\n" +
                                            "640000\t3200\t320\n"
                            );
                }

                // Verify zero native memory leak when per-worker compilation throws OOM before halfClose()
                // (qty IN (1, 2, 3) allocates DirectLongHashSet during FunctionParser compilation) as well
                // as when AsyncGroupByRecordCursorFactory allocates after halfClose().
                String nonThreadSafeQuery = "SELECT acct, sum(case when cast(qty as varchar) ~ '^[12]' and qty IN (1, 2, 3) then qty else 0 end) s FROM v_p GROUP BY acct";
                long baseRss = Unsafe.getRssMemUsed();
                int preHalfCloseOoms = 0;
                int postHalfCloseOoms = 0;
                boolean compiled = false;
                for (long slack = 0; slack <= 512 * 1024; slack += slack < 4096 ? 64 : 4096) {
                    Unsafe.setRssMemLimit(baseRss + slack);
                    try (RecordCursorFactory f = compiler.compile(nonThreadSafeQuery, ctx).getRecordCursorFactory()) {
                        Assert.assertNotNull(f);
                        compiled = true;
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        postHalfCloseOoms++;
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "RSS memory limit exceeded");
                        preHalfCloseOoms++;
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                }
                Assert.assertTrue("expected pre-halfClose OOM during worker compilation", preHalfCloseOoms > 0);
                Assert.assertTrue("expected post-halfClose OOM during factory construction", postHalfCloseOoms > 0);
                Assert.assertTrue("expected compilation to succeed once slack is sufficient", compiled);
            });
        });
    }

    @Test
    public void testMultiWorkerInnerSubqueryPredicatesPreservedAndRlsHolds() throws Exception {
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> {
                final WorkerPool pool = new TestWorkerPool(4, mode);
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try {
                    final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
                    ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                    try {
                        execute(
                                "CREATE TABLE fx_trades (" +
                                        "timestamp TIMESTAMP, ecn SYMBOL, symbol SYMBOL, side SYMBOL, " +
                                        "price DOUBLE, quantity DOUBLE, counterparty SYMBOL" +
                                        ") TIMESTAMP(timestamp) PARTITION BY DAY"
                        );
                        // 40 rows across 4 daily partitions (4 page frames even at default 1_000_000 max rows):
                        // ecn = 'LMAX' never has counterparty = 'CITADEL' or price > 100.0;
                        // ecn = 'EBS' has counterparty = 'CITADEL' and price = 250.0.
                        execute(
                                "INSERT INTO fx_trades " +
                                        "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 6 * 3600_000_000L), " +
                                        "CASE WHEN x % 2 = 0 THEN 'LMAX' ELSE 'EBS' END::SYMBOL, " +
                                        "('S' || (x % 3))::SYMBOL, " +
                                        "CASE WHEN x % 4 = 0 THEN 'BUY' ELSE 'SELL' END::SYMBOL, " +
                                        "CASE WHEN x % 2 = 0 THEN 50.0 ELSE 250.0 END, " +
                                        "10.0, " +
                                        "CASE WHEN x % 2 = 0 THEN 'JPM' ELSE 'CITADEL' END::SYMBOL " +
                                        "FROM long_sequence(40)"
                        );
                        execute(
                                "CREATE VIEW lmax_trades AS (" +
                                        "SELECT timestamp, symbol, side, price, quantity, counterparty " +
                                        "FROM fx_trades WHERE ecn = 'LMAX'" +
                                        ")"
                        );

                        // Restricted security context: allows SELECT on lmax_trades only, denies fx_trades.
                        final SqlExecutionContextImpl rlsCtx = new SqlExecutionContextImpl(engine, 4);
                        rlsCtx.with(new ViewOnlySecurityContext("lmax_trades"), null, null);
                        try {
                            assertQuery("SELECT count() FROM fx_trades")
                                    .noLeakCheck()
                                    .withContext(rlsCtx)
                                    .failsWith("Access denied to table fx_trades");

                            String rlsQuery = "SELECT sum(json_extract(" +
                                    "CASE WHEN price >= 0.0 AND 'YES'::symbol IN (" +
                                    "SELECT CASE WHEN counterparty = 'CITADEL' AND price > 100.0 THEN 'YES' ELSE 'NO' END FROM lmax_trades" +
                                    ") THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long) AS leaked FROM lmax_trades";
                            for (int i = 0; i < 5; i++) {
                                assertQuery(rlsQuery)
                                        .noLeakCheck()
                                        .expectSize()
                                        .noRandomAccess()
                                        .withContext(rlsCtx)
                                        .withPlanContaining("Async", "Group By")
                                        .withPlanNotContaining("SelectedRecord")
                                        .returns("leaked\n0\n");
                            }
                        } finally {
                            rlsCtx.close();
                        }

                        // Verify keyed GROUP BY, geo_distance_meters, key expression, ROLLUP, and direct table.
                        String expectedKeyed = "symbol\ts\nS0\t3\nS1\t4\nS2\t3\n";
                        String keyedJson = "SELECT symbol, sum(json_extract(CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long) s FROM lmax_trades GROUP BY symbol ORDER BY symbol";
                        String directJson = "SELECT symbol, sum(json_extract(CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long) s FROM fx_trades WHERE ecn = 'LMAX' GROUP BY symbol ORDER BY symbol";
                        String keyedGeo = "SELECT symbol, round(sum(geo_distance_meters(0.0, 0.0, CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') THEN 1.0 ELSE 0.0 END, 0.0))) s FROM lmax_trades GROUP BY symbol ORDER BY symbol";
                        String keyExprJson = "SELECT json_extract(CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') THEN '{\"k\":\"B\"}' ELSE '{\"k\":\"S\"}' END, '$.k') k, count() c FROM lmax_trades GROUP BY k ORDER BY k";
                        String rollupJson = "SELECT symbol, sum(json_extract(CASE WHEN side IN (SELECT side FROM fx_trades WHERE side = 'BUY') THEN '{\"v\":1}' ELSE '{\"v\":0}' END, '$.v')::long) s FROM lmax_trades GROUP BY ROLLUP(symbol) ORDER BY symbol";

                        for (int i = 0; i < 5; i++) {
                            assertQuery(keyedJson)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "Group By")
                                    .withPlanNotContaining("SelectedRecord")
                                    .returns(expectedKeyed);

                            assertQuery(directJson)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "Group By")
                                    .returns(expectedKeyed);

                            assertQuery(keyExprJson)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "Group By")
                                    .withPlanNotContaining("SelectedRecord")
                                    .returns("k\tc\nB\t10\nS\t10\n");

                            assertQuery(rollupJson)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "groupingSets: true")
                                    .withPlanNotContaining("SelectedRecord")
                                    .returns("symbol\ts\n\t10\nS0\t3\nS1\t4\nS2\t3\n");
                        }

                        String expectedGeo = "symbol\ts\n" +
                                "S0\t333960.0\n" +
                                "S1\t445280.0\n" +
                                "S2\t333960.0\n";
                        ctx.setParallelGroupByEnabled(false);
                        try {
                            assertQuery(keyedGeo)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .returns(expectedGeo);
                        } finally {
                            ctx.setParallelGroupByEnabled(true);
                        }
                        for (int i = 0; i < 5; i++) {
                            assertQuery(keyedGeo)
                                    .noLeakCheck()
                                    .expectSize()
                                    .withContext(ctx)
                                    .withPlanContaining("Async", "Group By")
                                    .withPlanNotContaining("SelectedRecord")
                                    .returns(expectedGeo);
                        }
                    } finally {
                        ctx.close();
                    }
                } finally {
                    pool.halt();
                    execute("DROP VIEW IF EXISTS lmax_trades");
                    execute("DROP TABLE IF EXISTS fx_trades");
                }
            });
        }
    }

    @Test
    public void testPeeledTimestampMappingForTwapSparklineAndOuterTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, ts2 TIMESTAMP, ex SYMBOL, acct SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO trades VALUES " +
                            "('2024-01-01T00:00:00Z', '2024-01-01T00:00:30Z', 'XNAS', 'A0', 10.0), " +
                            "('2024-01-01T00:00:10Z', '2024-01-01T00:00:10Z', 'XNAS', 'A0', 20.0), " +
                            "('2024-01-01T00:00:20Z', '2024-01-01T00:00:20Z', 'XLON', 'A0', 999.0), " +
                            "('2024-01-01T00:00:30Z', '2024-01-01T00:00:00Z', 'XNAS', 'A0', 30.0), " +
                            "('2024-01-01T00:01:00Z', '2024-01-01T00:01:30Z', 'XNAS', 'A1', 100.0), " +
                            "('2024-01-01T00:01:10Z', '2024-01-01T00:01:20Z', 'XLON', 'A1', 999.0), " +
                            "('2024-01-01T00:01:20Z', '2024-01-01T00:01:10Z', 'XNAS', 'A1', 40.0), " +
                            "('2024-01-01T00:01:30Z', '2024-01-01T00:01:00Z', 'XNAS', 'A1', 10.0)"
            );
            execute("CREATE VIEW v_reord AS (SELECT price, acct, ts AS event_ts FROM trades WHERE ex != 'XLON')");
            execute("CREATE VIEW v_dup_sec AS (SELECT acct, price AS p1, price AS p2, ts AS event_ts, ts2 FROM trades WHERE ex != 'XLON')");
            execute("CREATE VIEW v_ts_filter_only AS (SELECT acct, price FROM trades WHERE (ts::long % 100_000_000) != 20_000_000 AND ex != 'XLON')");

            String expectedTwap = "acct\tt\n" +
                    "A0\t16.666666666666668\n" +
                    "A1\t80.0\n";
            String expectedSpark = "acct\ts\n" +
                    "A0\t▁▄█\n" +
                    "A1\t█▃▁\n";

            // Reordered/renamed designated timestamp: twap() and outer TIMESTAMP(event_ts) resolve mapped physical ts.
            assertQuery("SELECT acct, twap(price, event_ts) t FROM v_reord GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expectedTwap);
            assertQuery("SELECT acct, twap(price, event_ts) t FROM v_reord TIMESTAMP(event_ts) GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expectedTwap);

            // Non-identity crossIndex (duplicate column projection) with unsorted secondary ts2:
            // event_ts maps to physical ts (accepted), while ts2 is rejected for both twap() and TIMESTAMP(ts2).
            assertQuery("SELECT acct, sum(p1) s1, sum(p2) s2, twap(p1, event_ts) t FROM v_dup_sec GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(
                            "acct\ts1\ts2\tt\n" +
                                    "A0\t60.0\t60.0\t16.666666666666668\n" +
                                    "A1\t150.0\t150.0\t80.0\n"
                    );
            assertQuery("SELECT acct, sum(p1), sum(p2), max(event_ts), twap(p1, ts2) FROM v_dup_sec GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .failsWith("twap() requires the table's designated timestamp as the second argument");
            assertQuery("SELECT acct, sum(p1), sum(p2), sparkline(p1), max(event_ts) FROM v_dup_sec TIMESTAMP(ts2) GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .failsWith("sparkline() requires the base query to provide ascending designated timestamp order");

            // Filtered view omitting ts while filtering on hidden ts: sparkline() succeeds (isBaseTimestampAscending
            // checks ProjectedBaseMetadata.getTimestampIndex() == -1), while outer TIMESTAMP(ts) stays rejected.
            assertQuery("SELECT acct, sparkline(price) s FROM v_ts_filter_only GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async", "Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expectedSpark);
            assertQuery("SELECT acct, sparkline(price) FROM v_ts_filter_only TIMESTAMP(ts) GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .failsWith("Invalid column: ts");
        });
    }

    @Test
    public void testStreamingTimestampFloorOverFilteredViewParallelizes() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTable();
            execute("CREATE VIEW v_stream AS (SELECT ts, acct, qty FROM orders WHERE ex != 'XLON')");

            String sql = "SELECT timestamp_floor('1h', ts) bucket, sum(qty) s FROM v_stream GROUP BY bucket ORDER BY bucket";
            String expected = "bucket\ts\n" +
                    "2024-01-01T00:00:00.000000Z\t2031\n";

            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("bucket")
                    .withPlanContaining("Async JIT Stream Group By")
                    .withPlanNotContaining("SelectedRecord")
                    .returns(expected);

            sqlExecutionContext.setStreamGroupByEnabled(false);
            try {
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("bucket")
                        .withPlanContaining("Async JIT Group By")
                        .withPlanNotContaining("Stream Group By", "SelectedRecord")
                        .returns(expected);
            } finally {
                sqlExecutionContext.setStreamGroupByEnabled(true);
            }

            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("bucket")
                        .withPlanContaining("Stream Group By", "SelectedRecord")
                        .withPlanNotContaining("Async JIT Stream Group By", "Async Stream Group By")
                        .returns(expected);
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(true);
            }
        });
    }

    private static void createOrdersTable() throws Exception {
        execute("CREATE TABLE orders (ts TIMESTAMP, ex SYMBOL, acct SYMBOL, side SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute(
                "INSERT INTO orders " +
                        "SELECT timestamp_sequence('2024-01-01T00:00:00Z', 1_000_000L), " +
                        "CASE WHEN x % 5 = 0 THEN 'XLON' ELSE 'XNAS' END::SYMBOL, " +
                        "('A' || (x % 4))::SYMBOL, " +
                        "CASE WHEN x % 2 = 0 THEN 'BUY' ELSE 'SELL' END::SYMBOL, " +
                        "x " +
                        "FROM long_sequence(71)"
        );
    }

    private static final class ViewOnlySecurityContext extends ReadOnlySecurityContext {
        private final String allowedView;

        private ViewOnlySecurityContext(String allowedView) {
            this.allowedView = allowedView;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, ObjList<CharSequence> columnNames) {
            throw CairoException.authorization().put("Access denied to table ").put(tableToken.getTableName());
        }

        @Override
        public void authorizeSelect(ViewDefinition viewDefinition) {
            if (!allowedView.equalsIgnoreCase(viewDefinition.getViewToken().getTableName())) {
                throw CairoException.authorization().put("Access denied to view ").put(viewDefinition.getViewToken().getTableName());
            }
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            throw CairoException.authorization().put("Access denied to table ").put(tableToken.getTableName());
        }
    }
}
