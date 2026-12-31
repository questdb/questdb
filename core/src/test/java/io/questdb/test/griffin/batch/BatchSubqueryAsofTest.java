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
import io.questdb.cairo.sql.BindVariableService;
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
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive tests for parallel subquery / non-table-scan ASOF and LT JOINs,
 * computed-projection FRAME_LOOKUP unlock, brief-LIMIT early-stop sweep guard,
 * UNION ALL upper-time cutoff, and 1-thread zero-tax fast paths.
 */
public class BatchSubqueryAsofTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testComputedProjectionRightFrameLookup() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 512);
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE trades AS (
                        SELECT
                            x id,
                            ('s' || (x % 6))::SYMBOL sym,
                            ('v' || (x % 6))::VARCHAR vk,
                            (x % 5)::INT k,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) ts
                        FROM long_sequence(4_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            // Quotes start 500s after trades (all-unmatched prefix), have gaps (mixed batches), and end with matched tail.
            // Also include NULL price/x values and an exact DECIMAL(4,2) column.
            engine.execute("""
                    CREATE TABLE quotes AS (
                        SELECT
                            x id,
                            ('s' || (x % 5))::SYMBOL sym,
                            ('v' || (x % 5))::VARCHAR vk,
                            (x % 5)::INT k,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 1.5)::DOUBLE END price,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 1.5 + 0.25)::DOUBLE END ask,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE (x % 100)::INT END qty,
                            ((x % 50) / 100.0)::DECIMAL(4, 2) dec,
                            timestamp_sequence('2024-01-01T00:08:20.000000Z', 1_200_000) ts
                        FROM long_sequence(3_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String[] queries = {
                    // Keyed ASOF with computed numeric expressions + NULL-handling coalesce/boolean/constant on unmatched rows
                    """
                    SELECT t.id, q.sym, q.p2, q.spread, q.coal, q.is_null, q.const42, q.null_col
                    FROM trades t
                    ASOF JOIN (
                        SELECT ts, sym, price * 2 AS p2, ask - price AS spread,
                               coalesce(qty, 99) AS coal, qty IS NULL AS is_null,
                               42 AS const42, NULL AS null_col
                        FROM quotes
                    ) q ON (sym)""",
                    // Keyed LT with TOLERANCE and scan residual filter
                    """
                    SELECT t.id, q.p2, q.d_cast, q.dec_sum
                    FROM trades t
                    LT JOIN (
                        SELECT ts, sym, price * 2 + 1 AS p2, qty::DOUBLE AS d_cast, dec + 1.00m AS dec_sum
                        FROM quotes
                        WHERE id % 3 <> 0
                    ) q ON (sym) TOLERANCE 5s""",
                    // Unkeyed ASOF reading SYMBOL column inside computed CASE expression
                    """
                    SELECT t.id, q.weighted, q.sym, q.sym2
                    FROM trades t
                    ASOF JOIN (
                        SELECT ts, sym, sym AS sym2,
                               CASE WHEN sym = 's1' AND qty > 0 THEN price * 10.0 ELSE price + 1.0 END AS weighted
                        FROM quotes
                    ) q""",
                    // Composite keys + VARCHAR key + column aliases + post-join filter on computed column
                    """
                    SELECT t.id, q.renamed_vk, q.p2
                    FROM trades t
                    ASOF JOIN (
                        SELECT ts AS t_ts, vk AS renamed_vk, k AS rk, price * 2 AS p2
                        FROM quotes
                    ) q ON t.vk = q.renamed_vk AND t.k = q.rk
                    WHERE q.p2 IS NULL OR q.p2 > 500.0""",
                    // Outer query only selects pass-through columns (computed column pruned from join output)
                    """
                    SELECT t.id, q.sym
                    FROM trades t
                    ASOF JOIN (
                        SELECT ts, sym, price * 2 AS p2
                        FROM quotes
                    ) q ON (sym)""",
                    // Filtered right scan where dictionary filter applies on Parquet partition
                    """
                    SELECT t.id, q.p2
                    FROM trades t
                    ASOF JOIN (
                        SELECT ts, sym, price * 3 AS p2
                        FROM quotes
                        WHERE sym = 's2'
                    ) q ON (sym)"""
            };

            final int nTrades = 4_500;
            final long[] tTs = new long[nTrades];
            final String[] tSym = new String[nTrades];
            final String[] tCompKey = new String[nTrades];
            for (int i = 0; i < nTrades; i++) {
                final int x = i + 1;
                tTs[i] = i * 1_000_000L;
                tSym[i] = "s" + (x % 6);
                tCompKey[i] = "v" + (x % 6) + "|" + (x % 5);
            }
            final int nQuotes = 3_500;
            final long[] qTs = new long[nQuotes];
            final String[] qSym = new String[nQuotes];
            final String[] qVk = new String[nQuotes];
            final String[] qCompKey = new String[nQuotes];
            final double[] qPrice = new double[nQuotes];
            final double[] qAsk = new double[nQuotes];
            final int[] qQty = new int[nQuotes];
            final int[] qDecCents = new int[nQuotes];
            for (int i = 0; i < nQuotes; i++) {
                final int x = i + 1;
                qTs[i] = 500_000_000L + i * 1_200_000L;
                qSym[i] = "s" + (x % 5);
                qVk[i] = "v" + (x % 5);
                qCompKey[i] = qVk[i] + "|" + (x % 5);
                qPrice[i] = x % 7 == 0 ? Double.NaN : x * 1.5;
                qAsk[i] = x % 11 == 0 ? Double.NaN : x * 1.5 + 0.25;
                qQty[i] = x % 9 == 0 ? Numbers.INT_NULL : x % 100;
                qDecCents[i] = x % 50;
            }

            final String[] expected = new String[queries.length];
            // Query 0: keyed ASOF ON (sym)
            {
                final int[] m = matchAsofOrLt(tTs, tSym, qTs, qSym, false, -1);
                final StringSink s = new StringSink();
                s.put("id\tsym\tp2\tspread\tcoal\tis_null\tconst42\tnull_col\n");
                for (int i = 0; i < nTrades; i++) {
                    final int id = i + 1;
                    final int r = m[i];
                    s.put(id).put('\t');
                    if (r < 0) {
                        s.put("\tnull\tnull\tnull\tfalse\tnull\tnull\n");
                    } else {
                        s.put(qSym[r]).put('\t');
                        putDoubleOrNull(s, qPrice[r] * 2.0);
                        s.put('\t');
                        putDoubleOrNull(s, qAsk[r] - qPrice[r]);
                        s.put('\t').put(qQty[r] == Numbers.INT_NULL ? 99 : qQty[r])
                                .put('\t').put(qQty[r] == Numbers.INT_NULL)
                                .put("\t42\tnull\n");
                    }
                }
                expected[0] = s.toString();
            }
            // Query 1: keyed LT ON (sym) TOLERANCE 5s over quotes WHERE id % 3 <> 0
            {
                int filteredCount = 0;
                for (int i = 0; i < nQuotes; i++) {
                    if ((i + 1) % 3 != 0) {
                        filteredCount++;
                    }
                }
                final long[] fTs = new long[filteredCount];
                final String[] fSym = new String[filteredCount];
                final int[] fOrig = new int[filteredCount];
                int p = 0;
                for (int i = 0; i < nQuotes; i++) {
                    if ((i + 1) % 3 != 0) {
                        fTs[p] = qTs[i];
                        fSym[p] = qSym[i];
                        fOrig[p] = i;
                        p++;
                    }
                }
                final int[] m = matchAsofOrLt(tTs, tSym, fTs, fSym, true, 5_000_000L);
                final StringSink s = new StringSink();
                s.put("id\tp2\td_cast\tdec_sum\n");
                for (int i = 0; i < nTrades; i++) {
                    s.put(i + 1).put('\t');
                    if (m[i] < 0) {
                        s.put("null\tnull\t\n");
                    } else {
                        final int r = fOrig[m[i]];
                        putDoubleOrNull(s, qPrice[r] * 2.0 + 1.0);
                        s.put('\t');
                        putDoubleOrNull(s, qQty[r] == Numbers.INT_NULL ? Double.NaN : (double) qQty[r]);
                        s.put("\t1.");
                        if (qDecCents[r] < 10) {
                            s.put('0');
                        }
                        s.put(qDecCents[r]).put('\n');
                    }
                }
                expected[1] = s.toString();
            }
            // Query 2: unkeyed ASOF with CASE on sym
            {
                final int[] m = matchAsofOrLt(tTs, null, qTs, null, false, -1);
                final StringSink s = new StringSink();
                s.put("id\tweighted\tsym\tsym2\n");
                for (int i = 0; i < nTrades; i++) {
                    s.put(i + 1).put('\t');
                    final int r = m[i];
                    if (r < 0) {
                        s.put("null\t\t\n");
                    } else {
                        final double weighted = ("s1".equals(qSym[r]) && qQty[r] != Numbers.INT_NULL && qQty[r] > 0)
                                ? qPrice[r] * 10.0
                                : qPrice[r] + 1.0;
                        putDoubleOrNull(s, weighted);
                        s.put('\t').put(qSym[r]).put('\t').put(qSym[r]).put('\n');
                    }
                }
                expected[2] = s.toString();
            }
            // Query 3: composite key (vk, k) + post-join WHERE q.p2 IS NULL OR q.p2 > 500.0
            {
                final int[] m = matchAsofOrLt(tTs, tCompKey, qTs, qCompKey, false, -1);
                final StringSink s = new StringSink();
                s.put("id\trenamed_vk\tp2\n");
                for (int i = 0; i < nTrades; i++) {
                    final int r = m[i];
                    if (r < 0) {
                        s.put(i + 1).put("\t\tnull\n");
                    } else {
                        final double p2 = qPrice[r] * 2.0;
                        if (Numbers.isNull(p2)) {
                            s.put(i + 1).put('\t').put(qVk[r]).put("\tnull\n");
                        } else if (p2 > 500.0) {
                            s.put(i + 1).put('\t').put(qVk[r]).put('\t');
                            putDoubleOrNull(s, p2);
                            s.put('\n');
                        }
                    }
                }
                expected[3] = s.toString();
            }
            // Query 4: pruned computed column
            {
                final int[] m = matchAsofOrLt(tTs, tSym, qTs, qSym, false, -1);
                final StringSink s = new StringSink();
                s.put("id\tsym\n");
                for (int i = 0; i < nTrades; i++) {
                    s.put(i + 1).put('\t');
                    if (m[i] >= 0) {
                        s.put(qSym[m[i]]);
                    }
                    s.put('\n');
                }
                expected[4] = s.toString();
            }
            // Query 5: filtered right scan WHERE sym = 's2'
            {
                int s2Count = 0;
                for (int i = 0; i < nQuotes; i++) {
                    if ("s2".equals(qSym[i])) {
                        s2Count++;
                    }
                }
                final long[] fTs = new long[s2Count];
                final String[] fSym = new String[s2Count];
                final int[] fOrig = new int[s2Count];
                int p = 0;
                for (int i = 0; i < nQuotes; i++) {
                    if ("s2".equals(qSym[i])) {
                        fTs[p] = qTs[i];
                        fSym[p] = qSym[i];
                        fOrig[p] = i;
                        p++;
                    }
                }
                final int[] m = matchAsofOrLt(tTs, tSym, fTs, fSym, false, -1);
                final StringSink s = new StringSink();
                s.put("id\tp2\n");
                for (int i = 0; i < nTrades; i++) {
                    s.put(i + 1).put('\t');
                    if (m[i] < 0) {
                        s.put("null\n");
                    } else {
                        putDoubleOrNull(s, qPrice[fOrig[m[i]]] * 3.0);
                        s.put('\n');
                    }
                }
                expected[5] = s.toString();
            }

            for (int pass = 0; pass < 2; pass++) {
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    final String plan = explainBatch(compiler, context, sql);
                    final String expectedOp = sql.contains("LT JOIN") ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup";
                    assertPlanContainsLine(plan, expectedOp, 4);
                    TestUtils.assertNotContains(sql + "\n" + plan, plan, "Ordered Build");
                    TestUtils.assertNotContains(sql + "\n" + plan, plan, "Join Sweep");
                    assertBatch(compiler, context, sql, expected[qi]);
                }
                if (pass == 0) {
                    engine.execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
            }

            // All-unmatched batch fast path: empty right table with computed constant / coalesce / boolean
            engine.execute("CREATE TABLE empty_q (ts TIMESTAMP, sym SYMBOL, price DOUBLE, qty INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String emptyRightSql = """
                    SELECT t.id, q.c, q.coal, q.is_null
                    FROM (SELECT * FROM trades LIMIT 3_000) t
                    ASOF JOIN (
                        SELECT ts, sym, 42 AS c, coalesce(qty, 99) AS coal, qty IS NULL AS is_null
                        FROM empty_q
                    ) q ON (sym)""";
            final StringBuilder expectedEmptyRight = new StringBuilder("id\tc\tcoal\tis_null\n");
            for (int id = 1; id <= 3_000; id++) {
                expectedEmptyRight.append(id).append("\tnull\tnull\tfalse\n");
            }
            final String emptyPlan = explainBatch(compiler, context, emptyRightSql);
            assertPlanContainsLine(emptyPlan, "Asof Join Frame Lookup", 4);
            assertBatch(compiler, context, emptyRightSql, expectedEmptyRight);
        });
    }

    @Test(timeout = 120_000)
    public void testFallibleAndIneligibleRightProjectionPreservesErrors() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Left queries up to ts = 10s with sym = 'a'. Right has:
            // - row 1 ('a', d = 2.00m, ts = 1s): matched by l.id 1..4
            // - row 2 ('unmatched', d = 0.00m, v = 999_999, ts = 3s): NEVER matched (must NOT throw!)
            // - row 3 ('a', d = 4.00m, v = 20, ts = 5s): matched by l.id 5..10
            engine.execute("""
                    CREATE TABLE l AS (
                        SELECT x id, 'a'::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE r (id INT, sym SYMBOL, d DECIMAL(8, 2), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO r VALUES
                        (1, 'a', 2.00m, 10, 1_000_000),
                        (2, 'unmatched', 0.00m, 999_999, 3_000_000),
                        (3, 'a', 4.00m, 20, 5_000_000)""", context);

            // 1) Fallible decimal division and decimal cast overflow must NOT use Frame Lookup;
            //    when bad row is unmatched, BATCH returns matched rows without spurious error.
            final String divZeroSql = "SELECT l.id, q.ratio FROM l ASOF JOIN (SELECT ts, sym, 1.00m / d AS ratio FROM r) q ON (sym)";
            TestUtils.assertNotContains(explainBatch(compiler, context, divZeroSql), "Frame Lookup");
            assertBatch(compiler, context, divZeroSql, """
                    id\tratio
                    1\t0.5000
                    2\t0.5000
                    3\t0.5000
                    4\t0.5000
                    5\t0.2500
                    6\t0.2500
                    7\t0.2500
                    8\t0.2500
                    9\t0.2500
                    10\t0.2500
                    """);

            final String overflowSql = "SELECT l.id, q.small_dec FROM l ASOF JOIN (SELECT ts, sym, (v * 100)::DECIMAL(4, 0) AS small_dec FROM r) q ON (sym)";
            TestUtils.assertNotContains(explainBatch(compiler, context, overflowSql), "Frame Lookup");
            assertBatch(compiler, context, overflowSql, """
                    id\tsmall_dec
                    1\t1000
                    2\t1000
                    3\t1000
                    4\t1000
                    5\t2000
                    6\t2000
                    7\t2000
                    8\t2000
                    9\t2000
                    10\t2000
                    """);

            // When a failing right row IS matched (ts = 7s, sym = 'a'), BOTH LEGACY and BATCH throw the exact error,
            // while LIMIT 1 and WHERE l.id < 7 stopping before ts = 7s succeed without throwing.
            engine.execute("INSERT INTO r VALUES (4, 'a', 0.00m, 999_999, 7_000_000)", context);
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, divZeroSql, "Division by zero");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, divZeroSql, "Division by zero");
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, overflowSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, overflowSql, "inconvertible");
            assertBatch(compiler, context, divZeroSql + " LIMIT 1", "id\tratio\n1\t0.5000\n");
            assertBatch(compiler, context, overflowSql + " LIMIT 1", "id\tsmall_dec\n1\t1000\n");
            assertBatch(compiler, context,
                    "SELECT l.id, q.ratio FROM l ASOF JOIN (SELECT ts, sym, 1.00m / d AS ratio FROM r) q ON (sym) WHERE l.id < 7",
                    """
                            id\tratio
                            1\t0.5000
                            2\t0.5000
                            3\t0.5000
                            4\t0.5000
                            5\t0.2500
                            6\t0.2500
                            """);
            assertBatch(compiler, context,
                    "SELECT l.id, q.small_dec FROM l ASOF JOIN (SELECT ts, sym, (v * 100)::DECIMAL(4, 0) AS small_dec FROM r) q ON (sym) WHERE l.id < 7",
                    """
                            id\tsmall_dec
                            1\t1000
                            2\t1000
                            3\t1000
                            4\t1000
                            5\t2000
                            6\t2000
                            """);

            // 3) Ineligible projections (computed key, computed timestamp, non-deterministic rnd_int, shared CTE)
            // must NOT use Frame Lookup and must return exact expected rows
            engine.execute("CREATE TABLE r_ok AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, (x % 4)::INT k, x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE l_ok AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, (x % 4)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final StringBuilder expectedComputedKey = new StringBuilder("id\tv\n");
            final StringBuilder expectedComputedTs = new StringBuilder("id\tv\n");
            final StringBuilder expectedInlinedCte = new StringBuilder("id\ta\tb\n");
            final StringBuilder expectedSharedCte = new StringBuilder("id\ta\tb\n");
            for (int x = 1; x <= 20; x++) {
                expectedComputedKey.append(x).append('\t').append(x % 4 == 0 || x == 1 ? "null" : (x - 1)).append('\n');
                expectedComputedTs.append(x).append('\t').append(x <= 4 ? "null" : (x - 4)).append('\n');
                expectedInlinedCte.append(x).append('\t').append(2 * x).append('\t').append(x <= 4 ? "null" : 2 * (x - 4)).append('\n');
                expectedSharedCte.append(x).append('\t').append(x).append('\t')
                        .append((x & 1) == 1 ? x : (x <= 4 ? "null" : (x - 4))).append('\n');
            }

            final String computedKeySql = "SELECT l_ok.id, q.v FROM l_ok ASOF JOIN (SELECT ts, k + 1 AS k, v FROM r_ok) q ON (k)";
            TestUtils.assertNotContains(explainBatch(compiler, context, computedKeySql), "Frame Lookup");
            assertBatch(compiler, context, computedKeySql, expectedComputedKey);

            final String computedTsSql = "SELECT l_ok.id, q.v FROM l_ok ASOF JOIN ((SELECT (ts + 1_000)::TIMESTAMP ts, sym, v FROM r_ok) TIMESTAMP(ts)) q ON (sym)";
            TestUtils.assertNotContains(explainBatch(compiler, context, computedTsSql), "Frame Lookup");
            assertBatch(compiler, context, computedTsSql, expectedComputedTs);

            final String nonDetSql = "SELECT l_ok.id, q.rv FROM l_ok ASOF JOIN (SELECT ts, sym, rnd_int(1, 10, 0) AS rv FROM r_ok) q ON (sym)";
            TestUtils.assertNotContains(explainBatch(compiler, context, nonDetSql), "Frame Lookup");

            // Non-materialized CTE over computed table scan is inlined -> both steps get Frame Lookup
            final String inlinedCteSql = """
                    WITH q AS (SELECT ts, sym, v * 2 AS v2 FROM r_ok)
                    SELECT l_ok.id, q1.v2 a, q2.v2 b
                    FROM l_ok
                    ASOF JOIN q q1 ON (sym)
                    LT JOIN q q2 ON (sym)""";
            final String inlinedCtePlan = explainBatch(compiler, context, inlinedCteSql);
            assertPlanContainsLine(inlinedCtePlan, "Asof Join Frame Lookup", 4);
            assertPlanContainsLine(inlinedCtePlan, "Lt Join Frame Lookup", 4);
            assertBatch(compiler, context, inlinedCteSql, expectedInlinedCte);

            // Shared non-trivial CTE referenced twice shares its result instead of Frame Lookup
            final String sharedCteSql = """
                    WITH q AS (SELECT ts, sym, max(v) AS v2 FROM r_ok SAMPLE BY 2s)
                    SELECT l_ok.id, q1.v2 a, q2.v2 b
                    FROM l_ok
                    ASOF JOIN q q1 ON (sym)
                    LT JOIN q q2 ON (sym)""";
            TestUtils.assertNotContains(explainBatch(compiler, context, sharedCteSql), "Frame Lookup");
            assertBatch(compiler, context, sharedCteSql, expectedSharedCte);
        });
    }

    @Test(timeout = 120_000)
    public void testLimitEarlyStopGuardAndNegativeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_024);
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE big_l AS (
                        SELECT x id, (x % 8)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE big_r AS (
                        SELECT x id, (x % 8)::INT k, x * 2 v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Brief outer LIMIT 10 over non-table subquery right -> streaming Sweep (Workers = 1, zero full materialization!)
            for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                final boolean isLt = joinKind.equals("LT JOIN");
                final String expectedSweep = isLt ? "Lt Join Sweep" : "Asof Join Sweep";
                final StringBuilder expectedLim10 = new StringBuilder("id\tv\n");
                for (long x = 1; x <= 10; x++) {
                    expectedLim10.append(x).append('\t').append(isLt ? (x <= 8 ? "null" : 2 * (x - 8)) : 2 * x).append('\n');
                }
                for (String rightSubquery : new String[]{
                        "(SELECT ts, k, max(v) v FROM big_r SAMPLE BY 1s)",
                        "(SELECT * FROM big_r LIMIT 100_000)"
                }) {
                    final String limitSql = "SELECT l.id, r.v FROM big_l l " + joinKind + " " + rightSubquery + " r ON (k) LIMIT 10";
                    final String plan = explainBatch(compiler, context, limitSql);
                    assertPlanContainsLine(plan, expectedSweep, 1);
                    TestUtils.assertContains(plan, "streams rows for a small LIMIT");
                    TestUtils.assertNotContains(plan, "Ordered Build");
                    assertBatch(compiler, context, limitSql, expectedLim10);

                    // Verify EXPLAIN ANALYZE stops early and does not scan all 120,000 rows of big_r
                    final String analyze = explainAnalyzeBatch(compiler, context, limitSql);
                    final long rightScanRows = extractTableScanRows(analyze, "big_r");
                    Assert.assertTrue("expected early stop on big_r (<< 120_000 rows), got " + rightScanRows + "\n" + analyze,
                            rightScanRows > 0 && rightScanRows < 60_000);
                }

                // Negative LIMIT (-10) reads the tail -> MUST NOT be treated as brief -> parallel Ordered Build (Workers = 4)
                final StringBuilder expectedNeg10 = new StringBuilder("id\tv\n");
                for (long x = 119_991; x <= 120_000; x++) {
                    expectedNeg10.append(x).append('\t').append(isLt ? 2 * (x - 8) : 2 * x).append('\n');
                }
                final String negLimitSql = "SELECT l.id, r.v FROM big_l l " + joinKind
                        + " (SELECT ts, k, max(v) v FROM big_r SAMPLE BY 1s) r ON (k) LIMIT -10";
                final String negPlan = explainBatch(compiler, context, negLimitSql);
                assertPlanContainsLine(negPlan, isLt ? "Lt Join" : "Asof Join", 4);
                assertPlanContainsLine(negPlan, "Ordered Build", 4);
                TestUtils.assertNotContains(negPlan, "Join Sweep");
                assertBatch(compiler, context, negLimitSql, expectedNeg10);

                // Large LIMIT (5_000 > 2048) -> NOT brief -> parallel Ordered Build (Workers = 4)
                final StringBuilder expectedLim5k = new StringBuilder("id\tv\n");
                for (long x = 1; x <= 5_000; x++) {
                    expectedLim5k.append(x).append('\t').append(isLt ? (x <= 8 ? "null" : 2 * (x - 8)) : 2 * x).append('\n');
                }
                final String bigLimitSql = "SELECT l.id, r.v FROM big_l l " + joinKind
                        + " (SELECT ts, k, max(v) v FROM big_r SAMPLE BY 1s) r ON (k) LIMIT 5_000";
                final String bigLimitPlan = explainBatch(compiler, context, bigLimitSql);
                assertPlanContainsLine(bigLimitPlan, isLt ? "Lt Join" : "Asof Join", 4);
                assertPlanContainsLine(bigLimitPlan, "Ordered Build", 4);
                TestUtils.assertNotContains(bigLimitPlan, "Join Sweep");
                assertBatch(compiler, context, bigLimitSql, expectedLim5k);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testParallelSubqueryLeftAndRightAndSqlContexts() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT x id, (x % 7)::INT k, ('s' || (x % 5))::SYMBOL sym, ('v' || (x % 5))::VARCHAR vk,
                               (x * 3_000_000)::TIMESTAMP ts
                        FROM long_sequence(3_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE b AS (
                        SELECT x id, (x % 7)::INT k, ('s' || (x % 5))::SYMBOL sym, ('v' || (x % 5))::VARCHAR vk,
                               (x * 2_000_000 + 500_000)::TIMESTAMP ts
                        FROM long_sequence(4_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE dim AS (SELECT x::INT k, (x * 10)::LONG w FROM long_sequence(7))", context);

            // Build independent plain-Java datasets for tables a (3_500 rows) and b (4_500 rows)
            final int nA = 3_500;
            final long[] aTs = new long[nA];
            final long[] aId = new long[nA];
            final Integer[] aK = new Integer[nA];
            final String[] aSym = new String[nA];
            for (int i = 0; i < nA; i++) {
                final int x = i + 1;
                aTs[i] = x * 3_000_000L;
                aId[i] = x;
                aK[i] = x % 7;
                aSym[i] = "s" + (x % 5);
            }
            final int nB = 4_500;
            final long[] bTs = new long[nB];
            final long[] bId = new long[nB];
            final Integer[] bK = new Integer[nB];
            final String[] bSym = new String[nB];
            final long[] bSample4Ts = new long[nB];
            for (int i = 0; i < nB; i++) {
                final int x = i + 1;
                bTs[i] = x * 2_000_000L + 500_000L;
                bId[i] = x;
                bK[i] = x % 7;
                bSym[i] = "s" + (x % 5);
                bSample4Ts[i] = (bTs[i] / 4_000_000L) * 4_000_000L;
            }
            // Left 1: a SAMPLE BY 6s FILL(PREV)
            final int nBuckets6 = 10_500 / 6 + 1;
            final long[] fillTs = new long[nBuckets6 * 7];
            final long[] fillId = new long[nBuckets6 * 7];
            final Integer[] fillK = new Integer[nBuckets6 * 7];
            final long[] prevId = new long[7];
            Arrays.fill(prevId, Numbers.LONG_NULL);
            int aPtr = 0;
            int fp = 0;
            for (int b = 0; b < nBuckets6; b++) {
                final long bStart = b * 6_000_000L;
                final long bEnd = bStart + 6_000_000L;
                while (aPtr < nA && aTs[aPtr] < bEnd) {
                    prevId[aK[aPtr]] = aId[aPtr];
                    aPtr++;
                }
                for (int k = 0; k < 7; k++) {
                    fillTs[fp] = bStart;
                    fillId[fp] = prevId[k];
                    fillK[fp] = k;
                    fp++;
                }
            }
            // Right 2: b GROUP BY k, sym -> max(id), max(ts) sorted by max(ts)
            final long[] grpMaxId = new long[35];
            final long[] grpMaxTs = new long[35];
            for (int i = 0; i < nB; i++) {
                final int idx = bK[i] * 5 + (int) (bId[i] % 5);
                grpMaxId[idx] = bId[i];
                grpMaxTs[idx] = bTs[i];
            }
            final Integer[] grpOrder = new Integer[35];
            for (int i = 0; i < 35; i++) {
                grpOrder[i] = i;
            }
            Arrays.sort(grpOrder, Comparator.comparingLong(idx -> grpMaxTs[idx]));
            final long[] rGrpTs = new long[35];
            final long[] rGrpId = new long[35];
            final Integer[] rGrpK = new Integer[35];
            for (int i = 0; i < 35; i++) {
                final int idx = grpOrder[i];
                rGrpTs[i] = grpMaxTs[idx];
                rGrpId[i] = grpMaxId[idx];
                rGrpK[i] = idx / 5;
            }

            final long[][] leftTsSets = {aTs, fillTs, Arrays.copyOf(aTs, 3_000), Arrays.copyOf(aTs, 3_000)};
            final long[][] leftIdSets = {aId, fillId, Arrays.copyOf(aId, 3_000), Arrays.copyOf(aId, 3_000)};
            final Integer[][] leftKSets = {aK, fillK, Arrays.copyOf(aK, 3_000), Arrays.copyOf(aK, 3_000)};
            final long[][] rightTsSets = {bSample4Ts, bTs, rGrpTs};
            final long[][] rightIdSets = {bId, bId, rGrpId};
            final Integer[][] rightKSets = {bK, bK, rGrpK};

            // 1) Serial / fanned-out left inputs + non-table right inputs MUST run in parallel (Workers = 4, NO Join Sweep!)
            final String[] parallelLefts = {
                    // Ordered UNION ALL (BatchMerge -> FanOutInput)
                    "((SELECT * FROM a WHERE id % 2 = 0 UNION ALL SELECT * FROM a WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts))",
                    // SAMPLE BY FILL(PREV) (serial fill -> FanOutInput)
                    "(SELECT ts, k, first(sym) sym, max(id) id FROM a SAMPLE BY 6s FILL(PREV))",
                    // FunctionSource long_sequence (> 2048 rows -> FanOutInput)
                    "((SELECT x id, (x % 7)::INT k, ('s' || (x % 5))::SYMBOL sym, (x * 3_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts))",
                    // Non-brief LIMIT left (> 2048 rows -> FanOutInput)
                    "(SELECT * FROM a LIMIT 3_000)"
            };
            final String[] nonTableRights = {
                    "(SELECT ts, k, sym, max(id) rid FROM b SAMPLE BY 4s)",
                    "((SELECT ts, k, sym, id rid FROM b WHERE id % 2 = 0 UNION ALL SELECT ts, k, sym, id rid FROM b WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts))",
                    "((SELECT k, sym, max(id) rid, max(ts) ts FROM b GROUP BY k, sym) TIMESTAMP(ts))"
            };
            for (int li = 0; li < parallelLefts.length; li++) {
                final String left = parallelLefts[li];
                for (int ri = 0; ri < nonTableRights.length; ri++) {
                    final String right = nonTableRights[ri];
                    for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                        final boolean isLt = joinKind.equals("LT JOIN");
                        final String sql = "SELECT l.id, l.k, r.rid FROM " + left + " l " + joinKind + " " + right + " r ON (k) TOLERANCE 20s";
                        final String plan = explainBatch(compiler, context, sql);
                        final String opName = isLt ? "Lt Join" : "Asof Join";
                        assertPlanContainsLine(plan, opName, 4);
                        TestUtils.assertNotContains(sql + "\n" + plan, plan, "Join Sweep");
                        final int[] matched = matchAsofOrLt(leftTsSets[li], leftKSets[li], rightTsSets[ri], rightKSets[ri], isLt, 20_000_000L);
                        final long[][] tuples = new long[matched.length][3];
                        for (int i = 0; i < matched.length; i++) {
                            tuples[i][0] = leftIdSets[li][i];
                            tuples[i][1] = leftKSets[li][i];
                            tuples[i][2] = matched[i] < 0 ? Numbers.LONG_NULL : rightIdSets[ri][matched[i]];
                        }
                        Arrays.sort(tuples, (u, v) -> {
                            int c = Long.compare(u[0], v[0]);
                            if (c != 0) {
                                return c;
                            }
                            c = Long.compare(u[1], v[1]);
                            return c != 0 ? c : Long.compare(u[2], v[2]);
                        });
                        final StringSink expected = new StringSink();
                        expected.put("id\tk\trid\n");
                        for (long[] t : tuples) {
                            expected.put(t[0]).put('\t').put(t[1]).put('\t').put(t[2]).put('\n');
                        }
                        final String cmpSql = "SELECT * FROM (" + sql + ") ORDER BY id, k, rid";
                        assertBatch(compiler, context, cmpSql, expected);
                    }
                }
            }

            // 2) CTEs (unshared and shared referenced twice), UNION ALL right, chained joins, SQL contexts
            final long[] aSample6Ts = new long[nA];
            for (int i = 0; i < nA; i++) {
                aSample6Ts[i] = (aTs[i] / 6_000_000L) * 6_000_000L;
            }
            // Context query 0: Unshared CTEs on both sides (intra-bucket SAMPLE BY order is unspecified -> compare sorted rows)
            {
                final String sql = """
                        WITH l AS (SELECT ts, k, sym, max(id) id FROM a SAMPLE BY 6s),
                             r AS (SELECT ts, k, sym, max(id) rid FROM b SAMPLE BY 4s)
                        SELECT l.id, r.rid FROM l ASOF JOIN r ON (sym)""";
                final int[] m = matchAsofOrLt(aSample6Ts, aSym, bSample4Ts, bSym, false, -1);
                final StringSink exp = new StringSink();
                exp.put("id\trid\n");
                for (int i = 0; i < nA; i++) {
                    exp.put(aId[i]).put('\t').put(m[i] < 0 ? Numbers.LONG_NULL : bId[m[i]]).put('\n');
                }
                TestUtils.assertEquals(sql, sortLinesWithHeader(exp.toString()), sortLinesWithHeader(rows(compiler, context, QueryEngine.BATCH, sql)));
            }
            // Context query 1: Shared CTE referenced on both left and right
            {
                final String sql = """
                        WITH c AS (SELECT ts, k, sym, max(id) id FROM b SAMPLE BY 4s)
                        SELECT l.id, r.id rid FROM c l LT JOIN c r ON (k) TOLERANCE 15s""";
                final int[] m = matchAsofOrLt(bSample4Ts, bK, bSample4Ts, bK, true, 15_000_000L);
                final StringSink exp = new StringSink();
                exp.put("id\trid\n");
                for (int i = 0; i < nB; i++) {
                    exp.put(bId[i]).put('\t').put(m[i] < 0 ? Numbers.LONG_NULL : bId[m[i]]).put('\n');
                }
                TestUtils.assertEquals(sql, sortLinesWithHeader(exp.toString()), sortLinesWithHeader(rows(compiler, context, QueryEngine.BATCH, sql)));
            }
            // Context query 2: UNION ALL right (ordered merge)
            {
                final String sql = """
                        SELECT a.id, r.id rid
                        FROM a
                        ASOF JOIN ((SELECT * FROM b WHERE id % 2 = 0 UNION ALL SELECT * FROM b WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) r ON (k)""";
                final int[] m = matchAsofOrLt(aTs, aK, bTs, bK, false, -1);
                final StringSink exp = new StringSink();
                exp.put("id\trid\n");
                for (int i = 0; i < nA; i++) {
                    exp.put(aId[i]).put('\t').put(m[i] < 0 ? Numbers.LONG_NULL : bId[m[i]]).put('\n');
                }
                assertBatch(compiler, context, sql, exp);
            }
            // Context query 3: Multi-step chained: Hash Join -> ASOF subquery -> LT subquery
            {
                final String sql = """
                        SELECT a.id, dim.w, r1.rid r1id, r2.rid r2id
                        FROM a
                        JOIN dim ON a.k = dim.k
                        ASOF JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r1 ON (k)
                        LT JOIN (SELECT ts, sym, min(id) rid FROM b SAMPLE BY 4s) r2 ON (sym) TOLERANCE 30s""";
                final int[] m1 = matchAsofOrLt(aTs, aK, bSample4Ts, bK, false, -1);
                final int[] m2 = matchAsofOrLt(aTs, aSym, bSample4Ts, bSym, true, 30_000_000L);
                final StringSink exp = new StringSink();
                exp.put("id\tw\tr1id\tr2id\n");
                for (int i = 0; i < nA; i++) {
                    if (aK[i] != 0) {
                        exp.put(aId[i]).put('\t').put(aK[i] * 10L)
                                .put('\t').put(m1[i] < 0 ? Numbers.LONG_NULL : bId[m1[i]])
                                .put('\t').put(m2[i] < 0 ? Numbers.LONG_NULL : bId[m2[i]]).put('\n');
                    }
                }
                assertBatch(compiler, context, sql, exp);
            }
            // Context query 4: Outer GROUP BY over parallel subquery ASOF
            {
                final String sql = """
                        SELECT k, count() c, sum(rid) s
                        FROM (
                            SELECT l.k, r.rid
                            FROM (SELECT * FROM a LIMIT 3_000) l
                            ASOF JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r ON (k)
                        )
                        GROUP BY k
                        ORDER BY k""";
                final int[] m = matchAsofOrLt(Arrays.copyOf(aTs, 3_000), Arrays.copyOf(aK, 3_000), bSample4Ts, bK, false, -1);
                final long[] cnt = new long[7];
                final long[] sum = new long[7];
                final boolean[] hasVal = new boolean[7];
                for (int i = 0; i < 3_000; i++) {
                    final int k = aK[i];
                    cnt[k]++;
                    if (m[i] >= 0) {
                        sum[k] += bId[m[i]];
                        hasVal[k] = true;
                    }
                }
                final StringSink exp = new StringSink();
                exp.put("k\tc\ts\n");
                for (int k = 0; k < 7; k++) {
                    exp.put(k).put('\t').put(cnt[k]).put('\t').put(hasVal[k] ? sum[k] : Numbers.LONG_NULL).put('\n');
                }
                assertBatch(compiler, context, sql, exp);
            }
            // Context query 5: Outer SAMPLE BY over parallel subquery ASOF
            {
                final String sql = """
                        SELECT ts, count() c, sum(rid) s
                        FROM (
                            SELECT l.ts, r.rid
                            FROM a l
                            ASOF JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r ON (k)
                        )
                        SAMPLE BY 1m""";
                final int[] m = matchAsofOrLt(aTs, aK, bSample4Ts, bK, false, -1);
                final TreeMap<Long, long[]> buckets = new TreeMap<>();
                for (int i = 0; i < nA; i++) {
                    final long bTsKey = (aTs[i] / 60_000_000L) * 60_000_000L;
                    final long[] acc = buckets.computeIfAbsent(bTsKey, unused -> new long[3]);
                    acc[0]++;
                    if (m[i] >= 0) {
                        acc[1] += bId[m[i]];
                        acc[2] = 1;
                    }
                }
                final StringSink exp = new StringSink();
                exp.put("ts\tc\ts\n");
                for (Map.Entry<Long, long[]> e : buckets.entrySet()) {
                    MicrosFormatUtils.appendDateTimeUSec(exp, e.getKey());
                    final long[] acc = e.getValue();
                    exp.put('\t').put(acc[0]).put('\t').put(acc[2] != 0 ? acc[1] : Numbers.LONG_NULL).put('\n');
                }
                assertBatch(compiler, context, sql, exp);
            }
            // Context query 6: Window function over parallel subquery LT
            {
                final String sql = """
                        SELECT id, rid, sum(rid) OVER (PARTITION BY k ORDER BY ts) running
                        FROM (
                            SELECT l.id, l.k, l.ts, r.rid
                            FROM (SELECT * FROM a LIMIT 2_500) l
                            LT JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r ON (k)
                        )
                        ORDER BY id""";
                final int[] m = matchAsofOrLt(Arrays.copyOf(aTs, 2_500), Arrays.copyOf(aK, 2_500), bSample4Ts, bK, true, -1);
                final double[] running = new double[7];
                final boolean[] hasVal = new boolean[7];
                final StringSink exp = new StringSink();
                exp.put("id\trid\trunning\n");
                for (int i = 0; i < 2_500; i++) {
                    final int k = aK[i];
                    final long rid = m[i] < 0 ? Numbers.LONG_NULL : bId[m[i]];
                    if (rid != Numbers.LONG_NULL) {
                        running[k] += rid;
                        hasVal[k] = true;
                    }
                    exp.put(aId[i]).put('\t').put(rid).put('\t');
                    if (hasVal[k]) {
                        putDoubleOrNull(exp, running[k]);
                    } else {
                        exp.put("null");
                    }
                    exp.put('\n');
                }
                assertBatch(compiler, context, sql, exp);
            }
            // Context query 7: Subquery ASOF inside UNION ALL
            {
                final String sql = """
                        SELECT l.id, r.rid FROM (SELECT * FROM a LIMIT 2_500) l ASOF JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r ON (k)
                        UNION ALL
                        SELECT l.id, r.rid FROM (SELECT * FROM a LIMIT 2_500) l LT JOIN (SELECT ts, k, max(id) rid FROM b SAMPLE BY 4s) r ON (k)""";
                final long[] a2500Ts = Arrays.copyOf(aTs, 2_500);
                final Integer[] a2500K = Arrays.copyOf(aK, 2_500);
                final int[] mAsof = matchAsofOrLt(a2500Ts, a2500K, bSample4Ts, bK, false, -1);
                final int[] mLt = matchAsofOrLt(a2500Ts, a2500K, bSample4Ts, bK, true, -1);
                final StringSink exp = new StringSink();
                exp.put("id\trid\n");
                for (int i = 0; i < 2_500; i++) {
                    exp.put(aId[i]).put('\t').put(mAsof[i] < 0 ? Numbers.LONG_NULL : bId[mAsof[i]]).put('\n');
                }
                for (int i = 0; i < 2_500; i++) {
                    exp.put(aId[i]).put('\t').put(mLt[i] < 0 ? Numbers.LONG_NULL : bId[mLt[i]]).put('\n');
                }
                assertBatch(compiler, context, sql, exp);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testKeysToleranceTiesNullsMixedTimestampsAndEmptyEdges() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Multiple ties at identical timestamps, NULL keys, NULL left timestamp, all key types
            engine.execute("CREATE TABLE tl (id INT, sym SYMBOL, vk VARCHAR, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO tl VALUES
                        (1, 'a', 'va', 1, '2024-01-01T00:00:01.000000Z'),
                        (2, 'a', 'va', 1, '2024-01-01T00:00:05.000000Z'),
                        (3, NULL, NULL, NULL, '2024-01-01T00:00:05.000000Z'),
                        (4, 'b', 'vb', 2, '2024-01-01T00:00:10.000000Z'),
                        (5, 'a', 'va', 1, '2024-01-01T00:00:15.000000Z'),
                        (6, 'missing', 'vm', 99, '2024-01-01T00:00:20.000000Z')""", context);
            // Ties: three right rows at exact same timestamp 00:00:05 -> ASOF must pick LAST row (id=30) in serial order!
            engine.execute("CREATE TABLE tr (id INT, sym SYMBOL, vk VARCHAR, k INT, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO tr VALUES
                        (10, 'a', 'va', 1, 1.0, '2024-01-01T00:00:02.000000Z'),
                        (20, 'a', 'va', 1, 2.0, '2024-01-01T00:00:05.000000Z'),
                        (25, 'a', 'va', 1, 2.5, '2024-01-01T00:00:05.000000Z'),
                        (30, 'a', 'va', 1, 3.0, '2024-01-01T00:00:05.000000Z'),
                        (35, NULL, NULL, NULL, 3.5, '2024-01-01T00:00:04.000000Z'),
                        (40, NULL, NULL, NULL, 4.0, '2024-01-01T00:00:05.000000Z'),
                        (50, 'b', 'vb', 2, 5.0, '2024-01-01T00:00:09.999999Z'),
                        (60, 'b', 'vb', 2, 6.0, '2024-01-01T00:00:10.000000Z')""", context);

            // Micro and nano versions
            engine.execute("CREATE TABLE tl_ns AS (SELECT id, sym, vk, k, ts::TIMESTAMP_NS ts FROM tl) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE tr_ns AS (SELECT id, sym, vk, k, val, ts::TIMESTAMP_NS ts FROM tr) TIMESTAMP(ts) PARTITION BY DAY", context);

            // Test ties, NULL keys, tolerances (exact boundary 0s, 1u, 1s, 10s), cross-type key (SYMBOL = VARCHAR),
            // both computed-projection FRAME_LOOKUP and non-table ORDERED_BUILD
            final String[][] pairs = {
                    {"tl", "tr"},
                    {"tl", "tr_ns"},
                    {"tl_ns", "tr"},
                    {"tl_ns", "tr_ns"}
            };
            final String expectedAsofSym = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\t30\t6.0
                    3\t40\t8.0
                    4\t60\t12.0
                    5\t30\t6.0
                    6\tnull\tnull
                    """;
            final String expectedLtSym = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\t10\t2.0
                    3\t35\t7.0
                    4\t50\t10.0
                    5\t30\t6.0
                    6\tnull\tnull
                    """;
            final String expectedAsofTol1u = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\t30\t6.0
                    3\t40\t8.0
                    4\t60\t12.0
                    5\tnull\tnull
                    6\tnull\tnull
                    """;
            final String expectedAsofSymVkCross = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\tnull\tnull
                    3\t40\t8.0
                    4\tnull\tnull
                    5\tnull\tnull
                    6\tnull\tnull
                    """;
            // In tr, row 35 (00:00:04) is O3 relative to 10..30 (00:00:02..00:00:05); o3MoveUncommitted() places
            // uncommitted rows 20, 25, 30 after O3 row 40 at 00:00:05, so row 30 is physically last at 00:00:05.
            final String expectedAsofUnkeyed = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\t30\t6.0
                    3\t30\t6.0
                    4\t60\t12.0
                    5\t60\t12.0
                    6\t60\t12.0
                    """;
            for (String[] pair : pairs) {
                final String l = pair[0];
                final String r = pair[1];
                for (String rightExpr : new String[]{
                        "(SELECT ts, sym, vk, k, id, val * 2 AS v2 FROM " + r + ")",
                        "(SELECT ts, sym, vk, k, id, val * 2 AS v2 FROM " + r + " LIMIT 100)",
                        "((SELECT ts, sym, vk, k, id, val * 2 AS v2 FROM " + r + " ORDER BY ts) TIMESTAMP(ts))"
                }) {
                    final String[][] clauseCases = {
                            {"ASOF JOIN " + rightExpr + " r ON (sym)", expectedAsofSym},
                            {"LT JOIN " + rightExpr + " r ON (sym)", expectedLtSym},
                            {"ASOF JOIN " + rightExpr + " r ON (vk) TOLERANCE 1U", expectedAsofTol1u},
                            {"ASOF JOIN " + rightExpr + " r ON (sym, k) TOLERANCE 1s", expectedAsofTol1u},
                            {"LT JOIN " + rightExpr + " r ON (sym, k) TOLERANCE 10s", expectedLtSym},
                            {"ASOF JOIN " + rightExpr + " r ON l.sym = r.vk", expectedAsofSymVkCross},
                            {"ASOF JOIN " + rightExpr + " r", expectedAsofUnkeyed}
                    };
                    for (String[] tc : clauseCases) {
                        assertBatch(compiler, context, "SELECT l.id, r.id rid, r.v2 FROM " + l + " l " + tc[0], tc[1]);
                    }
                }
            }

            // NULL left timestamp (non-designated TIMESTAMP(ts)) produces NULL match
            engine.execute("CREATE TABLE null_left (id INT, sym SYMBOL, ts TIMESTAMP)", context);
            engine.execute("INSERT INTO null_left VALUES (1, 'a', NULL), (2, 'a', '2024-01-01T00:00:05.000000Z')", context);
            final String expectedNullLeft = """
                    id\trid\tv2
                    1\tnull\tnull
                    2\t30\t6.0
                    """;
            assertBatch(compiler, context,
                    "SELECT l.id, r.id rid, r.v2 FROM (null_left TIMESTAMP(ts)) l ASOF JOIN (SELECT ts, sym, id, val * 2 v2 FROM tr) r ON (sym)",
                    expectedNullLeft);
            assertBatch(compiler, context,
                    "SELECT l.id, r.id rid, r.v2 FROM (null_left TIMESTAMP(ts)) l ASOF JOIN (SELECT ts, sym, id, val * 2 v2 FROM tr LIMIT 100) r ON (sym)",
                    expectedNullLeft);

            // NULL right timestamp in subquery fails cleanly with zero memory leaks in BATCH (TimeRows validates non-NULL timestamps)
            engine.execute("CREATE TABLE null_right (id INT, sym SYMBOL, ts TIMESTAMP)", context);
            engine.execute("INSERT INTO null_right VALUES (1, 'a', NULL), (2, 'a', '2024-01-01T00:00:05.000000Z')", context);
            for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                final String nullRightSql = "SELECT l.id, r.id rid FROM tl l " + joinKind + " ((SELECT * FROM null_right) TIMESTAMP(ts)) r ON (sym)";
                assertThrowsRuntime(compiler, context, QueryEngine.BATCH, nullRightSql, "designated timestamp column cannot be NULL");
            }

            // Empty and 1-row edges
            engine.execute("CREATE TABLE empty_l (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE empty_r (id INT, sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE one_l AS (SELECT * FROM tl LIMIT 1) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE one_r AS (SELECT * FROM tr LIMIT 1) TIMESTAMP(ts) PARTITION BY DAY", context);
            for (String l : new String[]{"empty_l", "one_l"}) {
                final String expAsof = l.equals("empty_l") ? "id\trid\tv2\n" : "id\trid\tv2\n1\tnull\tnull\n";
                final String expLt = l.equals("empty_l") ? "id\trid\n" : "id\trid\n1\tnull\n";
                for (String r : new String[]{"empty_r", "one_r"}) {
                    assertBatch(compiler, context,
                            "SELECT l.id, r.id rid, r.v2 FROM " + l + " l ASOF JOIN (SELECT ts, sym, id, val * 2 v2 FROM " + r + ") r ON (sym)",
                            expAsof);
                    assertBatch(compiler, context,
                            "SELECT l.id, r.id rid FROM " + l + " l LT JOIN (SELECT ts, sym, max(id) id FROM " + r + " SAMPLE BY 1s) r ON (sym)",
                            expLt);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testUnionAllLeftUpperTimeBoundCutoff() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE l1 AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE l2 AS (SELECT 500 + x id, ((500 + x) * 1_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // Right is a non-table in-order subquery (LIMIT 1_000_000) so left UNION ALL stays unmerged (UnionInput)
            // and UnionInput.getMaxTimestamp() bounds TimeBuild at ts = 1_000_000 instead of materializing 1M wide rows!
            final String wide = "(SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r LIMIT 1_000_000)";
            final String sql = "SELECT max(length(r.t)) n, max(r.id) id FROM ((SELECT * FROM l1 UNION ALL SELECT * FROM l2) TIMESTAMP(ts)) l ASOF JOIN " + wide + " r";
            final String plan = explainBatch(compiler, context, sql);
            assertPlanContainsLine(plan, "Union All", 4);
            assertPlanContainsLine(plan, "Ordered Build", 4);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink sink = new StringSink();
                TestUtils.printSql(compiler, context, sql, sink);
                TestUtils.assertEquals("n\tid\n200\t1000\n", sink);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testObservedExpressionGuardrail() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE ol AS (SELECT x id, (x % 5)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE orr AS (SELECT x id, (x % 5)::INT k, x * 2 v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);

            // Observed HostFunctionFactory (canReadAhead() == false) on left driving path keeps ASOF step on 1 driver
            // (no parallel read-ahead) and matches LEGACY's exact invocation count under LIMIT.
            final TestLatchedCounterFunctionFactory.Callback observed = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    return true;
                }
            };
            TestLatchedCounterFunctionFactory.reset(observed);
            try {
                final StringBuilder expectedAsofFull = new StringBuilder("id\tv\n");
                final StringBuilder expectedAsofLim10 = new StringBuilder("id\tv\n");
                final StringBuilder expectedLtFull = new StringBuilder("id\tv\n");
                final StringBuilder expectedLtLim10 = new StringBuilder("id\tv\n");
                for (long x = 1; x <= 3_000; x++) {
                    final String asofLine = x + "\t" + (2 * x) + "\n";
                    final String ltLine = x + "\t" + (x <= 5 ? "null" : Long.toString(2 * (x - 5))) + "\n";
                    expectedAsofFull.append(asofLine);
                    expectedLtFull.append(ltLine);
                    if (x <= 10) {
                        expectedAsofLim10.append(asofLine);
                        expectedLtLim10.append(ltLine);
                    }
                }

                final String observedSubquerySql = "SELECT l.id, r.v FROM (SELECT * FROM ol WHERE test_latched_counter()) l "
                        + "ASOF JOIN (SELECT ts, k, max(v) v FROM orr SAMPLE BY 1s) r ON (k)";
                final String plan = explainBatch(compiler, context, observedSubquerySql);
                assertPlanContainsLine(plan, "Asof Join Sweep", 1);
                TestUtils.assertNotContains(plan, "Ordered Build");
                TestUtils.assertContains(plan, "passes its consumer's demand");
                TestLatchedCounterFunctionFactory.reset(observed);
                assertBatch(compiler, context, observedSubquerySql, expectedAsofFull);
                Assert.assertEquals(3_000, TestLatchedCounterFunctionFactory.getCount());

                final String limitedSql = observedSubquerySql + " LIMIT 10";
                TestLatchedCounterFunctionFactory.reset(observed);
                assertBatch(compiler, context, limitedSql, expectedAsofLim10);
                final int batchCalls = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertEquals("observed function must evaluate exactly 10 rows under LIMIT 10", 10, batchCalls);

                // Observed function on the RIGHT side must ALSO keep ASOF/LT on 1-driver Sweep (never Ordered Build)
                // and report the observed-demand reason (not 'streams rows for a small LIMIT').
                for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                    final boolean isLt = joinKind.equals("LT JOIN");
                    final String expectedSweep = isLt ? "Lt Join Sweep" : "Asof Join Sweep";
                    final String rightObsSql = "SELECT l.id, r.v FROM ol l " + joinKind
                            + " (SELECT ts, k, v FROM orr WHERE test_latched_counter()) r ON (k)";
                    final String rightPlan = explainBatch(compiler, context, rightObsSql);
                    assertPlanContainsLine(rightPlan, expectedSweep, 1);
                    TestUtils.assertNotContains(rightPlan, "Ordered Build");
                    TestUtils.assertContains(rightPlan, "passes its consumer's demand");
                    TestUtils.assertNotContains(rightPlan, "streams rows for a small LIMIT");

                    TestLatchedCounterFunctionFactory.reset(observed);
                    assertBatch(compiler, context, rightObsSql, isLt ? expectedLtFull : expectedAsofFull);
                    final int batFullCalls = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertEquals(rightObsSql + " call count", 3_000, batFullCalls);

                    final String rightObsLimSql = rightObsSql + " LIMIT 10";
                    final String rightLimPlan = explainBatch(compiler, context, rightObsLimSql);
                    assertPlanContainsLine(rightLimPlan, expectedSweep, 1);
                    TestUtils.assertNotContains(rightLimPlan, "Ordered Build");
                    TestUtils.assertContains(rightLimPlan, "passes its consumer's demand");
                    TestUtils.assertNotContains(rightLimPlan, "streams rows for a small LIMIT");

                    TestLatchedCounterFunctionFactory.reset(observed);
                    assertBatch(compiler, context, rightObsLimSql, isLt ? expectedLtLim10 : expectedAsofLim10);
                    final int batLimCalls = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue("right observed calls under LIMIT 10 must not read ahead: batch=" + batLimCalls,
                            batLimCalls > 0 && batLimCalls <= 12);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testTightMemoryTrackerOomZeroLeakAndRecovery() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE ml AS (SELECT x id, (x % 16)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE mr AS (SELECT x id, (x % 16)::INT k, rpad(x::VARCHAR, 256, 'z') wide, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE mr_med AS (SELECT x id, (x % 16)::INT k, rpad(x::VARCHAR, 32, 'z') med, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE mr_med_unord AS (SELECT * FROM mr_med ORDER BY id * 7_919 % 50_021)", context);

            final String mrMedOrderedSubquery = "(SELECT id, k, med, ts FROM mr_med WHERE now() >= 0)";
            final String mrWideOrderedSubquery = "(SELECT id, abs(k) k, wide, ts FROM mr)";

            // 1a) In-order fanned-out left + 40k-row right under 512 KiB limit: AdaptiveAsofSource falls back
            //     at open time to streaming BatchAsofSweep (O(distinct keys) memory) and SUCCEEDS without OOM!
            //     Reuse the SAME compiled factory across tight limit -> unlimited -> generous limit -> tight limit.
            final String expectedBuild = "count\tmax\n5000\t32\n";
            for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                final String buildSql = "SELECT count(), max(length(r.med)) FROM (SELECT * FROM ml LIMIT 5_000) l "
                        + joinKind + " " + mrMedOrderedSubquery + " r ON (k)";
                final String plan = explainBatch(compiler, context, buildSql);
                assertPlanContainsLine(plan, "Ordered Build", 4);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(buildSql, context).getRecordCursorFactory()) {
                    for (long limitBytes : new long[]{512L << 10, 0L, 64L << 20, 512L << 10}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        try {
                            TestUtils.assertEquals(joinKind + " limit=" + limitBytes, expectedBuild, rows(factory, context));
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
            }

            // 1b) Wide 256B VARCHAR right (30k rows -> ~9 MiB Ordered Build) under 2 MiB limit succeeds via Sweep fallback
            final String wideFallbackSql = "SELECT count(), max(length(r.wide)) FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN " + mrWideOrderedSubquery + " r ON (k)";
            final String expectedWideFallback = "count\tmax\n5000\t256\n";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try {
                TestUtils.assertEquals(expectedWideFallback, rows(compiler, context, QueryEngine.BATCH, wideFallbackSql));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 1c) Unknown rowBound() right (SAMPLE BY -> rightRows < 0): <= 4 MiB falls back to Sweep, > 4 MiB runs primary,
            //     plus early stop via LIMIT 3_000, EXPLAIN ANALYZE (exact rows + fallback note), toTop() re-read under tight
            //     limit, async OPEN_STEP suspend/resume, PlanAnalysis segment cleanup, and subquery guards (LIMIT & WHERE).
            final String unknownBoundSql = "SELECT l.id, r.rid FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT ts, k, max(id) rid FROM mr_med SAMPLE BY 1s) r ON (k) LIMIT 3_000";
            final StringBuilder expectedUnknownBoundBuf = new StringBuilder("id\trid\n");
            for (int id = 1; id <= 3_000; id++) {
                expectedUnknownBoundBuf.append(id).append('\t').append(id).append('\n');
            }
            final String expectedUnknownBound = expectedUnknownBoundBuf.toString();
            for (long limitBytes : new long[]{512L << 10, 8L << 20, 0L}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                try {
                    TestUtils.assertEquals("unknownBound limit=" + limitBytes, expectedUnknownBound, rows(compiler, context, QueryEngine.BATCH, unknownBoundSql));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
            // EXPLAIN ANALYZE under 512 KiB (fallback) records exact non-zero rows, non-zero time, and fallback note;
            // under 64 MiB (primary) runs parallel Ordered Build without the fallback note.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try {
                final String fallbackAnalyze = explainAnalyzeBatch(compiler, context, unknownBoundSql);
                assertPlanContainsLineWithRows(fallbackAnalyze, "Limit", 1, 3_000);
                TestUtils.assertContains(fallbackAnalyze, "execution: streamed on one driver under memory limit");
                TestUtils.assertContains(fallbackAnalyze, "Wall Time:");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            final String aggFallbackSql = "SELECT count(), max(length(r.med)) FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN " + mrMedOrderedSubquery + " r ON (k)";
            final String expectedAggFallback = "count\tmax\n5000\t32\n";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try {
                final String aggFallbackAnalyze = explainAnalyzeBatch(compiler, context, aggFallbackSql);
                assertPlanContainsLineWithRows(aggFallbackAnalyze, "Group By", 1, 1);
                TestUtils.assertContains(aggFallbackAnalyze, "execution: streamed on one driver under memory limit");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                final String aggPrimaryAnalyze = explainAnalyzeBatch(compiler, context, aggFallbackSql);
                assertPlanContainsLineWithRows(aggPrimaryAnalyze, "Asof Join", 4, 5_000);
                assertPlanContainsLineWithRows(aggPrimaryAnalyze, "Group By", 1, 1);
                TestUtils.assertNotContains(aggPrimaryAnalyze, "streamed on one driver under memory limit");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // toTop() re-read under tight 512 KiB memory limit + async OPEN_STEP suspend/resume across both
            // fallback-kept (512 KiB) and fallback->primary (64 MiB) + PlanAnalysis segment truncation check
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(aggFallbackSql, context).getRecordCursorFactory()) {
                // Baseline unlimited segment count on primary
                final PlanAnalysis unlimitedMetrics;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    unlimitedMetrics = metrics.metrics();
                    TestUtils.assertEquals(expectedAggFallback, sink);
                }
                Assert.assertTrue("primary must register driver segments", unlimitedMetrics.getMetric(PlanAnalysis.Metric.SEGMENTS) > 0);
                Assert.assertTrue(unlimitedMetrics.getMetric(PlanAnalysis.Metric.DRIVERS) >= 4);
                Assert.assertTrue(unlimitedMetrics.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS) >= 4);

                // Tight 512 KiB: toTop() re-read + OPEN_STEP suspension
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals("toTop pass 1", expectedAggFallback, pass1);
                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals("toTop pass 2", expectedAggFallback, pass2);
                    }
                    assertOpenStepSuspendedMatches(engine, factory, context, expectedAggFallback);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Generous 64 MiB (opens fallback, releases it, truncates segments, opens primary):
                // OPEN_STEP suspension + exact PlanAnalysis segment-count parity with unlimited primary!
                final PlanAnalysis primaryUnderLimitMetrics;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                try {
                    primaryUnderLimitMetrics = assertOpenStepSuspendedMatches(engine, factory, context, expectedAggFallback);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertEquals("fallback->primary must truncate stale fallback segments",
                        unlimitedMetrics.getMetric(PlanAnalysis.Metric.SEGMENTS),
                        primaryUnderLimitMetrics.getMetric(PlanAnalysis.Metric.SEGMENTS));
                Assert.assertEquals(unlimitedMetrics.getMetric(PlanAnalysis.Metric.DRIVERS),
                        primaryUnderLimitMetrics.getMetric(PlanAnalysis.Metric.DRIVERS));
                Assert.assertTrue(primaryUnderLimitMetrics.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS) >= 4);
            }

            final StringBuilder expectedNestedAdaptive = new StringBuilder("id\tmed\n");
            for (int id = 5_000; id >= 4_991; id--) {
                expectedNestedAdaptive.append(id).append('\t').append(rpad(id, 32, 'z')).append('\n');
            }
            final String nestedAdaptiveSql = "SELECT * FROM (SELECT l.id, r.med FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT id, k, med, ts FROM mr_med LIMIT 40_000) r ON (k)) ORDER BY id DESC LIMIT 10";
            assertBatch(compiler, context, nestedAdaptiveSql, expectedNestedAdaptive);
            // Subqueries inside post-join WHERE, SELECT projection, AggregatePlan, and nested right IN (SELECT ...)
            // must cleanly bypass adaptive double-lowering via zero-allocation visitReads traversal.
            final StringBuilder expectedScalarWhere = new StringBuilder("id\tmed\n");
            for (int id = 17; id <= 5_000; id++) {
                expectedScalarWhere.append(id).append('\t').append(rpad(id - 16, 32, 'z')).append('\n');
            }
            final String scalarWhereGuardSql = "SELECT l.id, r.med FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "LT JOIN (SELECT id, k, med, ts FROM mr_med LIMIT 40_000) r ON (k) "
                    + "WHERE l.id > (SELECT min(id) FROM ml) AND r.id < (SELECT max(id) FROM mr_med)";
            assertBatch(compiler, context, scalarWhereGuardSql, expectedScalarWhere);

            final StringBuilder expectedScalarProj = new StringBuilder("id\tflag\tmed\n");
            for (int id = 1; id <= 5_000; id++) {
                expectedScalarProj.append(id).append('\t').append(id > 1).append('\t').append(rpad(id, 32, 'z')).append('\n');
            }
            final String scalarProjGuardSql = "SELECT l.id, l.id > (SELECT min(id) FROM ml) AS flag, r.med FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT id, k, med, ts FROM mr_med LIMIT 40_000) r ON (k)";
            assertBatch(compiler, context, scalarProjGuardSql, expectedScalarProj);

            final String scalarAggGuardSql = "SELECT count(CASE WHEN l.id > (SELECT min(id) FROM ml) THEN r.id END) c "
                    + "FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT id, k, med, ts FROM mr_med LIMIT 40_000) r ON (k)";
            assertBatch(compiler, context, scalarAggGuardSql, "c\n4999\n");

            final StringBuilder expectedNestedSubq = new StringBuilder("id\tmed\n1\t\n");
            for (int id = 2; id <= 5_000; id++) {
                expectedNestedSubq.append(id).append('\t').append(rpad(id, 32, 'z')).append('\n');
            }
            final String nestedSubqGuardSql = "SELECT l.id, r.med FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT id, k, med, ts FROM mr_med WHERE id > (SELECT min(id) FROM mr_med) LIMIT 40_000) r ON (k)";
            assertBatch(compiler, context, nestedSubqGuardSql, expectedNestedSubq);

            final StringBuilder expectedHavingSubq = new StringBuilder("k\tc\n");
            for (int k = 0; k < 16; k++) {
                expectedHavingSubq.append(k).append('\t').append(k >= 1 && k <= 8 ? 313 : 312).append('\n');
            }
            final String havingSubqGuardSql = "SELECT l.k, count() c FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN (SELECT id, k, med, ts FROM mr_med LIMIT 40_000) r ON (k) "
                    + "GROUP BY l.k HAVING count() > (SELECT min(id) FROM ml) ORDER BY l.k";
            assertBatch(compiler, context, havingSubqGuardSql, expectedHavingSubq);

            // 2) Unordered right subquery cannot stream in BatchAsofSweep -> clean OOM under 512 KiB, zero leaks, recovery
            final String unordSql = "SELECT count(), max(length(r.med)) FROM (SELECT * FROM ml LIMIT 5_000) l "
                    + "ASOF JOIN ((SELECT id, k, med, ts FROM mr_med_unord) TIMESTAMP(ts)) r ON (k)";
            final String expectedUnord = "count\tmax\n5000\t32\n";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, unordSql, new StringSink());
                    Assert.fail("expected OOM for unordered right under 512 KiB limit");
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            TestUtils.assertEquals(expectedUnord, rows(compiler, context, QueryEngine.BATCH, unordSql));

            // 3) Tight-limit OOM inside BatchMatchedProjection (fixed + wide VARCHAR computed columns) ->
            //    zero leaks and clean recovery on the SAME compiled factory once the limit is raised!
            //    Use concat() with a 4 KiB literal rather than rpad() because BatchFallibility marks rpad() fallible.
            final String wideMatchedSql = "SELECT count(), max(length(r.w2)) FROM ml l "
                    + "ASOF JOIN (SELECT ts, k, id * 2 AS v2, concat(id::VARCHAR, '" + "w".repeat(4_096) + "') AS w2 FROM mr) r ON (k)";
            final String wideMatchedPlan = explainBatch(compiler, context, wideMatchedSql);
            assertPlanContainsLine(wideMatchedPlan, "Asof Join Frame Lookup", 4);
            final String expectedWideMatched = "count\tmax\n10000\t4101\n";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(wideMatchedSql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 10);
                try {
                    try {
                        rows(factory, context);
                        Assert.fail("expected OOM inside BatchMatchedProjection under 256 KiB limit");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                // Same factory succeeds cleanly after OOM
                TestUtils.assertEquals(expectedWideMatched, rows(factory, context));
            }

            // 4) Computed-projection FRAME_LOOKUP under tight memory limit (native and Parquet)
            final String frameSql = "SELECT count(), sum(r.v2) FROM ml l ASOF JOIN (SELECT ts, k, id * 2 AS v2 FROM mr) r ON (k)";
            final String expectedFrame = "count\tsum\n10000\t100010000\n";
            for (int pass = 0; pass < 2; pass++) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                try {
                    TestUtils.assertEquals("pass=" + pass, expectedFrame, rows(compiler, context, QueryEngine.BATCH, frameSql));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                if (pass == 0) {
                    engine.execute("ALTER TABLE mr CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testMatchedProjectionDeferredCellErrors() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Left has unmatched rows (id=1..3, sym='miss' or before right starts), valid matched rows (id=4..5, qty=10),
            // and a matched row whose right row has qty=0 triggering an implicit constant/bind conversion cell error.
            engine.execute("CREATE TABLE err_l (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO err_l VALUES
                        (1, 'a', '2024-01-01T00:00:01.000000Z'),
                        (2, 'miss', '2024-01-01T00:00:05.000000Z'),
                        (3, 'a', '2024-01-01T00:00:06.000000Z'),
                        (4, 'miss', '2024-01-01T00:00:07.000000Z'),
                        (5, 'a', '2024-01-01T00:00:10.000000Z'),
                        (6, 'miss', '2024-01-01T00:00:12.000000Z')""", context);
            engine.execute("CREATE TABLE err_r (sym SYMBOL, qty INT, vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO err_r VALUES
                        ('a', 10, 'good', '2024-01-01T00:00:05.000000Z'),
                        ('a', 0, 'badrow', '2024-01-01T00:00:09.000000Z')""", context);

            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setChar(0, 'x');
            binds.setTimestamp(1, io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("3000-01-01T00:00:00.000000Z"));

            // 1) Fixed-width failing bind-variable CHAR->INT conversion in CASE ($1 = 'x', passes canProjectedExprFail,
            //    runs on Frame Lookup -> BatchMatchedProjection.scatterFixed -> copyError)
            final String expectedIntLim3 = """
                    id\tv
                    1\tnull
                    2\tnull
                    3\t1
                    """;
            final String expectedIntLt5 = """
                    id\tv
                    1\tnull
                    2\tnull
                    3\t1
                    4\tnull
                    """;
            final String fixedBindSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                    + "(SELECT ts, sym, CASE WHEN qty > 0 THEN 1 ELSE $1::INT END AS v FROM err_r) q ON (sym)";
            assertPlanContainsLine(explainBatch(compiler, context, fixedBindSql), "Asof Join Frame Lookup", 4);
            // LIMIT 3 (rows 1..3: unmatched, unmatched, matched good) and WHERE l.id < 5 MUST NOT throw!
            assertBatch(compiler, context, fixedBindSql + " LIMIT 3", expectedIntLim3);
            assertBatch(compiler, context, fixedBindSql + " WHERE l.id < 5", expectedIntLt5);
            // Full query reads row 5 (matched to qty=0) -> BOTH LEGACY and BATCH throw inconvertible value!
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, fixedBindSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, fixedBindSql, "inconvertible");

            // 2) Fixed-width failing TIMESTAMP->TIMESTAMP_NS overflow conversion in CASE ($2 = '3000-01-01')
            final String tsBindSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                    + "(SELECT ts, sym, CASE WHEN qty > 0 THEN '2024-01-01'::TIMESTAMP_NS ELSE $2::TIMESTAMP_NS END AS v FROM err_r) q ON (sym)";
            assertPlanContainsLine(explainBatch(compiler, context, tsBindSql), "Asof Join Frame Lookup", 4);
            assertBatch(compiler, context, tsBindSql + " LIMIT 3", """
                    id\tv
                    1\t
                    2\t
                    3\t2024-01-01T00:00:00.000000000Z
                    """);
            assertBatch(compiler, context, tsBindSql + " WHERE l.id < 5", """
                    id\tv
                    1\t
                    2\t
                    3\t2024-01-01T00:00:00.000000000Z
                    4\t
                    """);
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, tsBindSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, tsBindSql, "inconvertible");

            // 3) Variable-width column propagating a cell error via scatterVariable -> appendColumnKeepingErrors
            final String varErrSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                    + "(SELECT ts, sym, (CASE WHEN qty > 0 THEN 1 ELSE $1::INT END)::VARCHAR AS v FROM err_r) q ON (sym)";
            assertPlanContainsLine(explainBatch(compiler, context, varErrSql), "Asof Join Frame Lookup", 4);
            assertBatch(compiler, context, varErrSql + " LIMIT 3", """
                    id\tv
                    1\t
                    2\t
                    3\t1
                    """);
            assertBatch(compiler, context, varErrSql + " WHERE l.id < 5", """
                    id\tv
                    1\t
                    2\t
                    3\t1
                    4\t
                    """);
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, varErrSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, varErrSql, "inconvertible");

            // 4) All-matched batch hitting deferred error inside executeAllMatched (every left row matches err_r)
            final String allMatchedErrSql = "SELECT l.id, q.v FROM (SELECT * FROM err_l WHERE sym = 'a' AND id >= 3) l ASOF JOIN "
                    + "(SELECT ts, sym, CASE WHEN qty > 0 THEN 1 ELSE $1::INT END AS v FROM err_r) q ON (sym)";
            assertPlanContainsLine(explainBatch(compiler, context, allMatchedErrSql), "Asof Join Frame Lookup", 4);
            assertBatch(compiler, context, allMatchedErrSql + " LIMIT 1", "id\tv\n3\t1\n");
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, allMatchedErrSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, allMatchedErrSql, "inconvertible");

            // 5) Non-constant fallible CHAR->INT cast falls back to Ordered Build (never Frame Lookup)
            final String fallibleCastSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                    + "(SELECT ts, sym, CASE WHEN qty > 0 THEN '1' ELSE 'x' END::INT AS v FROM err_r) q ON (sym)";
            TestUtils.assertNotContains(explainBatch(compiler, context, fallibleCastSql), "Frame Lookup");
            assertBatch(compiler, context, fallibleCastSql + " WHERE l.id < 5", expectedIntLt5);
            assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, fallibleCastSql, "inconvertible");
            assertThrowsRuntime(compiler, context, QueryEngine.BATCH, fallibleCastSql, "inconvertible");

            // 6) Non-exact DECIMAL calls (CASE / COALESCE / GREATEST with overflowing LONG operand)
            //    must NOT use Frame Lookup and must return exact values on valid rows and fail on overflowing rows.
            engine.execute("CREATE TABLE err_dec_r (sym SYMBOL, qty INT, d76 DECIMAL(76, 60), v_long LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO err_dec_r VALUES
                        ('a', 10, 12.34m, 5, '2024-01-01T00:00:05.000000Z'),
                        ('a', 0, NULL, 1_000_000_000_000_000_000, '2024-01-01T00:00:09.000000Z')""", context);
            final String expectedDecLt5 = "id\tv\n1\t\n2\t\n3\t12.34" + "0".repeat(58) + "\n4\t\n";
            for (String expr : new String[]{
                    "CASE WHEN qty > 0 THEN d76 ELSE v_long END",
                    "coalesce(d76, v_long)",
                    "greatest(d76, v_long)"
            }) {
                final String decSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                        + "(SELECT ts, sym, " + expr + " AS v FROM err_dec_r) q ON (sym)";
                TestUtils.assertNotContains(expr, explainBatch(compiler, context, decSql), "Frame Lookup");
                assertBatch(compiler, context, decSql + " WHERE l.id < 5", expectedDecLt5);
                assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, decSql, "inconvertible");
                assertThrowsRuntime(compiler, context, QueryEngine.BATCH, decSql, "inconvertible");
            }

            // 7) SWITCH selector and searched-CASE first WHEN condition are evaluated unconditionally (must NOT use
            //    Frame Lookup and must fail consistently even when 0 right rows match), whereas SWITCH result
            //    arms (even THEN indexes and trailing ELSE) remain conditional on Frame Lookup.
            for (String unconditionalSwitchExpr : new String[]{
                    "CASE WHEN qty = $1::INT THEN 1 ELSE 2 END",
                    "switch($1::INT, 10, 1, 2)"
            }) {
                final String unconditionalSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                        + "(SELECT ts, sym, " + unconditionalSwitchExpr + " AS v FROM err_r) q ON (sym)";
                TestUtils.assertNotContains(unconditionalSwitchExpr, explainBatch(compiler, context, unconditionalSql), "Frame Lookup");
                assertBatch(compiler, context, unconditionalSql + " LIMIT 1", "id\tv\n1\tnull\n");
                assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, unconditionalSql + " WHERE l.id < 5", "inconvertible");
                assertThrowsRuntime(compiler, context, QueryEngine.BATCH, unconditionalSql + " WHERE l.id < 5", "inconvertible");
                assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, unconditionalSql, "inconvertible");
                assertThrowsRuntime(compiler, context, QueryEngine.BATCH, unconditionalSql, "inconvertible");
            }

            for (String switchArmExpr : new String[]{
                    "switch(qty, 10, 1, $1::INT)",
                    "switch(qty, 10, 1, 0, $1::INT, 2)"
            }) {
                final String switchArmSql = "SELECT l.id, q.v FROM err_l l ASOF JOIN "
                        + "(SELECT ts, sym, " + switchArmExpr + " AS v FROM err_r) q ON (sym)";
                assertPlanContainsLine(explainBatch(compiler, context, switchArmSql), "Asof Join Frame Lookup", 4);
                assertBatch(compiler, context, switchArmSql + " LIMIT 3", expectedIntLim3);
                assertBatch(compiler, context, switchArmSql + " WHERE l.id < 5", expectedIntLt5);
                assertThrowsRuntime(compiler, context, QueryEngine.LEGACY, switchArmSql, "inconvertible");
                assertThrowsRuntime(compiler, context, QueryEngine.BATCH, switchArmSql, "inconvertible");
            }
        });
    }

    @Test(timeout = 120_000)
    public void testMatchedProjectionAllTypesAndVariableWidth() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 512);
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Left starts 3000s before right (all-null batches -> publishAllNull), overlaps with gaps
            // (mixed matched+unmatched batches -> scatterFixed & scatterVariable), and ends all-matched (-> executeAllMatched).
            engine.execute("""
                    CREATE TABLE all_l AS (
                        SELECT
                            x id,
                            CASE WHEN x > 2_500 AND x <= 6_500 AND x % 3 = 0 THEN 'miss'::SYMBOL
                                 ELSE ('s' || (x % 5))::SYMBOL END sym,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) ts
                        FROM long_sequence(9_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE all_r AS (
                        SELECT
                            x id,
                            ('s' || (x % 5))::SYMBOL sym,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('alt' || (x % 4))::SYMBOL END sym2,
                            CASE WHEN x % 11 = 0 THEN NULL
                                 WHEN x % 11 = 1 THEN ''
                                 WHEN x % 11 = 2 THEN 'ab'
                                 WHEN x % 11 = 3 THEN 'emoji_\uD83D\uDE80_utf8_' || x
                                 ELSE 'long_varchar_payload_value_' || x END::VARCHAR vc,
                            CASE WHEN x % 9 = 0 THEN NULL
                                 WHEN x % 9 = 1 THEN ''
                                 ELSE 'str_val_' || x END::STRING st,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE to_uuid(x, x * 7) END u,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE to_long128(x, x * 3) END l128,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE CAST(x AS LONG256) END l256,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE CAST('10.0.' || (x % 250) || '.' || ((x / 250) % 250) AS IPv4) END ip,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_geohash(25) END gh,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 100)::BYTE END b,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 1000)::SHORT END sh,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (65 + (x % 26))::CHAR END ch,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x * 0.25)::FLOAT END fl,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_bin(4, 16, 0) END bin,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 1)::DOUBLE] END arr1,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE ARRAY[ARRAY[x::DOUBLE], ARRAY[(x + 2)::DOUBLE]] END arr2,
                            ((x % 9) / 10.0)::DECIMAL(2, 1) d8,
                            ((x % 500) / 100.0)::DECIMAL(8, 2) d32,
                            ((x % 5_000) / 10000.0)::DECIMAL(16, 4) d64,
                            ((x % 5_000) / 10000.0)::DECIMAL(30, 4) d128,
                            ((x % 5_000) / 10000.0)::DECIMAL(60, 4) d256,
                            timestamp_sequence('2024-01-01T00:45:00.000000Z', 1_000_000) ts
                        FROM long_sequence(6_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setVarchar(0, new io.questdb.std.str.Utf8String("bind_vc_\uD83D\uDE80_val"));
            binds.setStr(1, "bind_sym_val");

            final String[] queries = {
                    // 1) Computed VARCHAR: concat, coalesce, lower, substring (VARCHAR_SLICE), constant, bind variable
                    """
                    SELECT l.id, q.vc_cat, q.vc_coal, q.vc_low, q.vc_sub, q.vc_const, q.vc_bind
                    FROM all_l l
                    ASOF JOIN (
                        SELECT ts, sym,
                               concat(vc, '_x') AS vc_cat,
                               coalesce(vc, '') AS vc_coal,
                               lower(vc) AS vc_low,
                               substring(vc, 1, 6) AS vc_sub,
                               'const_long_varchar_value'::VARCHAR AS vc_const,
                               $1::VARCHAR AS vc_bind
                        FROM all_r
                    ) q ON (sym)""",
                    // 2) Computed STRING, BINARY, DOUBLE[], DOUBLE[][]
                    """
                    SELECT l.id, q.st_cat, q.st_coal, q.bin_c, q.a1_c, q.a2_c
                    FROM all_l l
                    ASOF JOIN (
                        SELECT ts, sym,
                               st || '_s' AS st_cat,
                               coalesce(st, 'def') AS st_coal,
                               CASE WHEN id % 2 = 0 THEN bin ELSE NULL END AS bin_c,
                               CASE WHEN id % 3 = 0 THEN arr1 ELSE NULL END AS a1_c,
                               CASE WHEN id % 4 = 0 THEN arr2 ELSE NULL END AS a2_c
                        FROM all_r
                    ) q ON (sym)""",
                    // 3) Computed SYMBOL (coalesce, CASE between two SYMBOL columns, constant SYMBOL, bind->SYMBOL)
                    //    + outer GROUP BY & Filter verifying SharedDictionaries and getSymbolTable across 4 parallel workers
                    """
                    SELECT l.id, l.sym, q.sym rsym, q.s_coal, q.s_case, q.s_const, q.s_bind, q.s_sw, q.nil_col
                    FROM all_l l
                    ASOF JOIN (
                        SELECT ts, sym,
                               coalesce(sym2, 'fallback'::SYMBOL) AS s_coal,
                               CASE WHEN id % 2 = 0 THEN sym ELSE sym2 END AS s_case,
                               'const_sym'::SYMBOL AS s_const,
                               $2::SYMBOL AS s_bind,
                               CASE sym WHEN 's1' THEN 10 WHEN 's2' THEN 20 ELSE 30 END AS s_sw,
                               NULL AS nil_col
                        FROM all_r
                    ) q ON (sym)
                    WHERE l.sym <> 'none' AND (q.sym IS NULL OR q.s_case <> 'none')""",
                    """
                    SELECT q.s_case, count() c
                    FROM all_l l
                    ASOF JOIN (
                        SELECT ts, sym,
                               CASE WHEN id % 2 = 0 THEN sym ELSE coalesce(sym2, 'fallback'::SYMBOL) END AS s_case
                        FROM all_r
                    ) q ON (sym)
                    GROUP BY q.s_case
                    ORDER BY q.s_case""",
                    // 4) Remaining fixed types: BYTE, SHORT, CHAR, FLOAT, IPV4, UUID, LONG128, LONG256, GEOHASH, DECIMAL8/32/64/128/256
                    """
                    SELECT l.id, q.b2, q.sh2, q.ch2, q.fl2, q.ip2, q.u2, q.l128_2, q.l256_2, q.gh2,
                           q.d8_2, q.d32_2, q.d64_2, q.d128_2, q.d256_2
                    FROM all_l l
                    LT JOIN (
                        SELECT ts, sym,
                               (b + 1)::BYTE AS b2,
                               (sh + 1)::SHORT AS sh2,
                               CASE WHEN id % 2 = 0 THEN ch ELSE 'Z' END AS ch2,
                               fl * 2.0f AS fl2,
                               ip + 1 AS ip2,
                               CASE WHEN id % 3 = 0 THEN u ELSE NULL END AS u2,
                               CASE WHEN id % 4 = 0 THEN l128 ELSE NULL END AS l128_2,
                               CASE WHEN id % 5 = 0 THEN l256 ELSE NULL END AS l256_2,
                               CASE WHEN id % 6 = 0 THEN gh ELSE NULL END AS gh2,
                               d8 + 1.0m AS d8_2,
                               d32 + 1.00m AS d32_2,
                               d64 + 1.0000m AS d64_2,
                               d128 + 1.0000m AS d128_2,
                               d256 + 1.0000m AS d256_2
                        FROM all_r
                    ) q ON (sym)"""
            };

            // Compute exact independent expected output for the deterministic SYMBOL queries (2 and 3)
            final int nAllL = 9_000;
            final long[] allLTs = new long[nAllL];
            final String[] allLSym = new String[nAllL];
            for (int i = 0; i < nAllL; i++) {
                final int x = i + 1;
                allLTs[i] = i * 1_000_000L;
                allLSym[i] = (x > 2_500 && x <= 6_500 && x % 3 == 0) ? "miss" : "s" + (x % 5);
            }
            final int nAllR = 6_500;
            final long[] allRTs = new long[nAllR];
            final String[] allRSym = new String[nAllR];
            final String[] allRSym2 = new String[nAllR];
            for (int i = 0; i < nAllR; i++) {
                final int x = i + 1;
                allRTs[i] = 2_700_000_000L + i * 1_000_000L;
                allRSym[i] = "s" + (x % 5);
                allRSym2[i] = x % 7 == 0 ? null : "alt" + (x % 4);
            }
            final int[] allMatched = matchAsofOrLt(allLTs, allLSym, allRTs, allRSym, false, -1);
            final StringBuilder expectedSymDetail = new StringBuilder("id\tsym\trsym\ts_coal\ts_case\ts_const\ts_bind\ts_sw\tnil_col\n");
            final TreeMap<String, Long> symGroupCounts = new TreeMap<>();
            long symNullCount = 0;
            for (int i = 0; i < nAllL; i++) {
                final int r = allMatched[i];
                if (r < 0) {
                    expectedSymDetail.append(i + 1).append('\t').append(allLSym[i]).append("\t\t\t\t\t\tnull\tnull\n");
                    symNullCount++;
                } else {
                    final int rid = r + 1;
                    final String sym2 = allRSym2[r];
                    final String sCoal = sym2 != null ? sym2 : "fallback";
                    final String sCase = (rid % 2 == 0) ? allRSym[r] : sym2;
                    final int sSw = "s1".equals(allRSym[r]) ? 10 : ("s2".equals(allRSym[r]) ? 20 : 30);
                    expectedSymDetail.append(i + 1).append('\t').append(allLSym[i]).append('\t').append(allRSym[r])
                            .append('\t').append(sCoal)
                            .append('\t').append(sCase != null ? sCase : "")
                            .append("\tconst_sym\tbind_sym_val\t").append(sSw).append("\tnull\n");
                    final String gKey = (rid % 2 == 0) ? allRSym[r] : sCoal;
                    symGroupCounts.merge(gKey, 1L, Long::sum);
                }
            }
            final StringBuilder expectedSymGroup = new StringBuilder("s_case\tc\n");
            if (symNullCount > 0) {
                expectedSymGroup.append('\t').append(symNullCount).append('\n');
            }
            for (Map.Entry<String, Long> e : symGroupCounts.entrySet()) {
                expectedSymGroup.append(e.getKey()).append('\t').append(e.getValue()).append('\n');
            }

            // Capture non-Frame-Lookup streaming Sweep baselines on BATCH (parallel(1) + LIMIT 10_000 on right)
            // for all 5 queries (covers rnd_bin & rnd_geohash columns in queries 1 & 4 as well).
            final String[] baselines = new String[queries.length];
            for (int qi = 0; qi < queries.length; qi++) {
                final String baselineSql = queries[qi]
                        .replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ")
                        .replace("FROM all_r", "FROM all_r LIMIT 10_000");
                TestUtils.assertNotContains(baselineSql, explainBatch(compiler, context, baselineSql), "Frame Lookup");
                baselines[qi] = rows(compiler, context, QueryEngine.BATCH, baselineSql);
            }
            TestUtils.assertEquals("independent oracle for query 2", expectedSymDetail, baselines[2]);
            TestUtils.assertEquals("independent oracle for query 3", expectedSymGroup, baselines[3]);

            for (int pass = 0; pass < 2; pass++) {
                for (int qi = 0; qi < queries.length; qi++) {
                    final String sql = queries[qi];
                    final String plan = explainBatch(compiler, context, sql);
                    final String expectedOp = sql.contains("LT JOIN") ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup";
                    assertPlanContainsLine(plan, expectedOp, 4);
                    TestUtils.assertNotContains(sql + "\n" + plan, plan, "Ordered Build");
                    assertBatch(compiler, context, sql, baselines[qi]);
                }
                if (pass == 0) {
                    engine.execute("ALTER TABLE all_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testMatchedProjectionUpstreamMappingAndExplainAnalyze() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE um_l AS (
                        SELECT x id, ('s' || (x % 5))::SYMBOL sym, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE um_r AS (
                        SELECT x id, ('s' || (x % 5))::SYMBOL sym, (x * 1.5)::DOUBLE p, ('v_' || x)::VARCHAR vc,
                               timestamp_sequence('2024-01-01T00:10:00', 1_200_000) ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Upstream selective filter + non-zero LIMIT slice produces non-zero identityStart / indexed mappings
            // feeding BatchMatchedProjection on both ASOF and LT.
            final int nUmR = 4_000;
            final long[] umRTs = new long[nUmR];
            final String[] umRSym = new String[nUmR];
            for (int i = 0; i < nUmR; i++) {
                umRTs[i] = 600_000_000L + i * 1_200_000L;
                umRSym[i] = "s" + ((i + 1) % 5);
            }
            final List<Integer> slicedIds = new ArrayList<>();
            final List<Integer> filteredIds = new ArrayList<>();
            for (int x = 1; x <= 5_000; x++) {
                if (x % 3 != 0) {
                    slicedIds.add(x);
                }
                if (x % 4 == 1 || x % 4 == 2) {
                    filteredIds.add(x);
                }
            }
            final List<Integer> slicedSub = slicedIds.subList(400, 3_000);
            for (String joinKind : new String[]{"ASOF JOIN", "LT JOIN"}) {
                final boolean isLt = joinKind.equals("LT JOIN");
                final String expectedOp = isLt ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup";
                final String slicedSql = "SELECT l.id, q.p2, q.vc2 FROM (SELECT * FROM um_l WHERE id % 3 <> 0 LIMIT 400, 3_000) l "
                        + joinKind + " (SELECT ts, sym, p * 2 AS p2, concat(vc, '_m') AS vc2 FROM um_r) q ON (sym)";
                final String filteredSql = "SELECT l.id, q.p2, q.vc2 FROM (SELECT * FROM um_l WHERE id % 4 = 1 OR id % 4 = 2) l "
                        + joinKind + " (SELECT ts, sym, p * 2 AS p2, concat(vc, '_m') AS vc2 FROM um_r) q ON (sym)";
                final String[] sqls = {slicedSql, filteredSql};
                @SuppressWarnings("unchecked")
                final List<Integer>[] idLists = new List[]{slicedSub, filteredIds};
                for (int si = 0; si < sqls.length; si++) {
                    final String sql = sqls[si];
                    final List<Integer> ids = idLists[si];
                    final long[] lTs = new long[ids.size()];
                    final String[] lSym = new String[ids.size()];
                    for (int i = 0; i < ids.size(); i++) {
                        final int id = ids.get(i);
                        lTs[i] = (id - 1L) * 1_000_000L;
                        lSym[i] = "s" + (id % 5);
                    }
                    final int[] m = matchAsofOrLt(lTs, lSym, umRTs, umRSym, isLt, -1);
                    final StringSink exp = new StringSink();
                    exp.put("id\tp2\tvc2\n");
                    for (int i = 0; i < ids.size(); i++) {
                        exp.put(ids.get(i)).put('\t');
                        if (m[i] < 0) {
                            exp.put("null\t\n");
                        } else {
                            final int rid = m[i] + 1;
                            putDoubleOrNull(exp, rid * 1.5 * 2.0);
                            exp.put("\tv_").put(rid).put("_m\n");
                        }
                    }
                    final String plan = explainBatch(compiler, context, sql);
                    assertPlanContainsLine(plan, expectedOp, 4);
                    TestUtils.assertNotContains(plan, "Ordered Build");
                    assertBatch(compiler, context, sql, exp);
                }
            }

            // EXPLAIN ANALYZE on computed-projection FRAME_LOOKUP verifies exact row counts & timing attribution
            final String analyzeSql = "SELECT l.id, q.p2, q.vc2 FROM um_l l "
                    + "ASOF JOIN (SELECT ts, sym, p * 2 AS p2, concat(vc, '_a') AS vc2 FROM um_r) q ON (sym)";
            final String analyze = explainAnalyzeBatch(compiler, context, analyzeSql);
            assertPlanContainsLineWithRows(analyze, "Asof Join Frame Lookup", 4, 5_000);
            TestUtils.assertContains(analyze, "Wall Time:");
        });
    }

    @Test(timeout = 120_000)
    public void testUnionAllUpperBoundAndLimitEdgeCases() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE ua_empty (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ua_low AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ua_high AS (SELECT 500 + x id, ((500 + x) * 1_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ua_high_ns AS (SELECT id, ts::TIMESTAMP_NS ts FROM ua_high) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ua_r AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ua_unord AS (SELECT * FROM ua_low ORDER BY id * 7_919 % 503)", context);

            final String rightSubq = "(SELECT id, ts, rpad(id::VARCHAR, 128, 'x') t FROM ua_r LIMIT 50_000)";

            // (a) 1 empty + 1 non-empty branch
            assertBatch(compiler, context,
                    "SELECT max(r.id) id, count() c FROM ((SELECT * FROM ua_empty UNION ALL SELECT * FROM ua_low) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r",
                    "id\tc\n500\t500\n");
            // (b) Both branches empty
            assertBatch(compiler, context,
                    "SELECT max(r.id) id, count() c FROM ((SELECT * FROM ua_empty UNION ALL SELECT * FROM ua_empty) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r",
                    "id\tc\nnull\t0\n");
            // (c) Mixed TIMESTAMP + TIMESTAMP_NS branches (boundedTimeType returns -1; no premature cutoff!)
            final String mixedTsSql = "SELECT max(r.id) id, count() c FROM ((SELECT * FROM ua_low UNION ALL SELECT * FROM ua_high_ns) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r";
            TestUtils.assertEquals("id\tc\n1000\t1000\n", rows(compiler, context, QueryEngine.BATCH, mixedTsSql));
            // (d) Shifted timestamp branch (projected ts is computed -> boundedTimeType returns -1; no premature cutoff!)
            final String shiftedSql = "SELECT max(r.id) id, count() c FROM ((SELECT id, (ts + 2_000_000)::TIMESTAMP ts FROM ua_low UNION ALL SELECT * FROM ua_low) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r";
            TestUtils.assertEquals("id\tc\n2500\t1000\n", rows(compiler, context, QueryEngine.BATCH, shiftedSql));
            // (e) Reversed branch ranges (branch 1 > branch 2 -> max takes branch 1's 1_000_000)
            final String reversedSql = "SELECT max(r.id) id, count() c FROM ((SELECT * FROM ua_high UNION ALL SELECT * FROM ua_low) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r";
            TestUtils.assertEquals("id\tc\n1000\t1000\n", rows(compiler, context, QueryEngine.BATCH, reversedSql));
            // (f) 1 table branch + 1 subquery branch (long_sequence -> UnionInput.getMaxTimestamp returns Long.MAX_VALUE)
            final String tablePlusSubqSql = "SELECT max(r.id) id, count() c FROM ((SELECT * FROM ua_low UNION ALL SELECT 2000 + x id, ((2000 + x) * 1_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts)) l ASOF JOIN " + rightSubq + " r";
            TestUtils.assertEquals("id\tc\n2500\t1000\n", rows(compiler, context, QueryEngine.BATCH, tablePlusSubqSql));

            // LIMIT & order edge cases on non-table right subquery
            final String nonTableRight = "(SELECT ts, max(id) rid FROM ua_r SAMPLE BY 1T)";
            // LIMIT 0
            assertBatch(compiler, context, "SELECT l.id, r.rid FROM ua_r l ASOF JOIN " + nonTableRight + " r LIMIT 0", "id\trid\n");
            // Brief LIMIT lo, hi (5..15 -> <= 2048 -> streaming Sweep, Workers = 1)
            final StringBuilder expectedBriefRange = new StringBuilder("id\trid\n");
            for (int id = 6; id <= 15; id++) {
                expectedBriefRange.append(id).append('\t').append(id).append('\n');
            }
            final String briefRangeSql = "SELECT l.id, r.rid FROM ua_r l ASOF JOIN " + nonTableRight + " r LIMIT 5, 15";
            assertPlanContainsLine(explainBatch(compiler, context, briefRangeSql), "Asof Join Sweep", 1);
            assertBatch(compiler, context, briefRangeSql, expectedBriefRange);
            // Large LIMIT lo, hi (5..5_000 -> > 2048 -> parallel Ordered Build, Workers = 4)
            final StringBuilder expectedLargeRange = new StringBuilder("id\trid\n");
            for (int id = 6; id <= 5_000; id++) {
                expectedLargeRange.append(id).append('\t').append(id).append('\n');
            }
            final String largeRangeSql = "SELECT l.id, r.rid FROM ua_r l ASOF JOIN " + nonTableRight + " r LIMIT 5, 5_000";
            assertPlanContainsLine(explainBatch(compiler, context, largeRangeSql), "Ordered Build", 4);
            assertBatch(compiler, context, largeRangeSql, expectedLargeRange);
            // Top-K (ORDER BY l.id DESC LIMIT 10) reads all rows -> NOT brief -> parallel Ordered Build, Workers = 4
            final StringBuilder expectedTopK = new StringBuilder("id\trid\n");
            for (int id = 50_000; id >= 49_991; id--) {
                expectedTopK.append(id).append('\t').append(id).append('\n');
            }
            final String topKSql = "SELECT l.id, r.rid FROM ua_r l ASOF JOIN " + nonTableRight + " r ORDER BY l.id DESC LIMIT 10";
            final String topKPlan = explainBatch(compiler, context, topKSql);
            assertPlanContainsLine(topKPlan, "Ordered Build", 4);
            TestUtils.assertNotContains(topKPlan, "Join Sweep");
            assertBatch(compiler, context, topKSql, expectedTopK);
            // Unordered left + LIMIT 10 -> NOT isInTimeOrder -> Ordered Build (never Sweep!), matches sorted result
            final String unordLimSql = "SELECT l.id, r.rid FROM ((SELECT * FROM ua_unord) TIMESTAMP(ts)) l ASOF JOIN " + nonTableRight + " r LIMIT 10";
            final String unordLimPlan = explainBatch(compiler, context, unordLimSql);
            assertPlanContainsLine(unordLimPlan, "Ordered Build", 4);
            TestUtils.assertNotContains(unordLimPlan, "Join Sweep");
            final StringBuilder expectedOrdered = new StringBuilder("id\trid\n");
            for (int id = 1; id <= 500; id++) {
                expectedOrdered.append(id).append('\t').append(id).append('\n');
            }
            final String unordFullSql = "SELECT l.id, r.rid FROM ((SELECT * FROM ua_unord) TIMESTAMP(ts)) l ASOF JOIN " + nonTableRight + " r ORDER BY l.id";
            TestUtils.assertEquals(expectedOrdered, rows(compiler, context, QueryEngine.BATCH, unordFullSql));
        });
    }

    @Test(timeout = 120_000)
    public void testRepeatedExecutionToTopAndBindVariables() throws Exception {
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE bl AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(2_500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE br AS (SELECT x id, (x % 5)::INT k, (x * 2)::LONG v, timestamp_sequence('2024-01-01T00:05:00', 1_000_000) ts FROM long_sequence(2_500)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final String[] queries = {
                    // Computed-projection FRAME_LOOKUP with bind variable $1 (mix of unmatched prefix + matched suffix)
                    "SELECT l.id, r.adj FROM bl l ASOF JOIN (SELECT ts, k, v + $1 AS adj FROM br) r ON (k)",
                    // Parallel subquery ORDERED_BUILD with bind variable $1
                    "SELECT l.id, r.adj FROM (SELECT * FROM bl LIMIT 2_500) l LT JOIN (SELECT ts, k, max(v) + $1 AS adj FROM br SAMPLE BY 2s) r ON (k)"
            };
            final long[] blTs = new long[2_500];
            final Integer[] blK = new Integer[2_500];
            final long[] brTs = new long[2_500];
            final long[] brSample2Ts = new long[2_500];
            final Integer[] brK = new Integer[2_500];
            for (int i = 0; i < 2_500; i++) {
                blTs[i] = i * 1_000_000L;
                blK[i] = (i + 1) % 5;
                brTs[i] = 300_000_000L + i * 1_000_000L;
                brSample2Ts[i] = 300_000_000L + (i / 2) * 2_000_000L;
                brK[i] = (i + 1) % 5;
            }
            final int[][] matchedByQuery = {
                    matchAsofOrLt(blTs, blK, brTs, brK, false, -1),
                    matchAsofOrLt(blTs, blK, brSample2Ts, brK, true, -1)
            };
            final long[] bindValues = {10L, Numbers.LONG_NULL, -5L, 100L};
            final BindVariableService binds = context.getBindVariableService();

            for (int qi = 0; qi < queries.length; qi++) {
                final String sql = queries[qi];
                final int[] matched = matchedByQuery[qi];
                final String[] expected = new String[bindValues.length];
                for (int i = 0; i < bindValues.length; i++) {
                    final long bv = bindValues[i];
                    final StringSink exp = new StringSink();
                    exp.put("id\tadj\n");
                    for (int l = 0; l < 2_500; l++) {
                        exp.put(l + 1).put('\t');
                        if (matched[l] < 0 || bv == Numbers.LONG_NULL) {
                            exp.put("null\n");
                        } else {
                            exp.put(2L * (matched[l] + 1) + bv).put('\n');
                        }
                    }
                    expected[i] = exp.toString();
                }
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int i = 0; i < bindValues.length; i++) {
                        binds.clear();
                        binds.setLong(0, bindValues[i]);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink pass1 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                            TestUtils.assertEquals(sql + " bind=" + bindValues[i] + " pass1", expected[i], pass1);
                            // Re-read via toTop() on same cursor
                            cursor.toTop();
                            final StringSink pass2 = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                            TestUtils.assertEquals(sql + " bind=" + bindValues[i] + " toTop", expected[i], pass2);
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSingleThreadZeroTaxFastPathAndRuntimeActiveDriverOne() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);

        // 1) sharedQueryWorkerCount == 0 (compile-time 1 thread): Workers = 1, single box, no Gather
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st_l AS (SELECT x id, (x % 8)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE st_r AS (SELECT x id, (x % 8)::INT k, (x * 3)::LONG v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE st_r_unord AS (SELECT * FROM st_r ORDER BY id * 7_919 % 5_003)");

            final StringBuilder expSt0 = new StringBuilder("id\tv2\n");
            final StringBuilder expSt1 = new StringBuilder("id\tmv\n");
            final StringBuilder expSt2 = new StringBuilder("id\tv\n");
            for (long x = 1; x <= 5_000; x++) {
                expSt0.append(x).append('\t').append(6 * x).append('\n');
                expSt1.append(x).append('\t').append(3 * x).append('\n');
                expSt2.append(x).append('\t').append(x <= 8 ? "null" : 3 * (x - 8)).append('\n');
            }
            final String[][] zeroWorkerCases = {
                    // Computed-projection table right -> Frame Lookup (Workers = 1, single box)
                    {
                            "SELECT l.id, r.v2 FROM st_l l ASOF JOIN (SELECT ts, k, v * 2 AS v2 FROM st_r) r ON (k)",
                            expSt0.toString(),
                            "Asof Join Frame Lookup"
                    },
                    // In-order subquery right -> Sweep (Workers = 1, single box, no Ordered Build)
                    {
                            "SELECT l.id, r.mv FROM st_l l ASOF JOIN (SELECT ts, k, max(v) mv FROM st_r SAMPLE BY 2s) r ON (k)",
                            expSt1.toString(),
                            "Asof Join Sweep"
                    },
                    // Unordered subquery right -> inline Ordered Build (Workers = 1, single box, no Gather)
                    {
                            "SELECT l.id, r.v FROM st_l l LT JOIN ((SELECT * FROM st_r_unord) TIMESTAMP(ts)) r ON (k)",
                            expSt2.toString(),
                            "Ordered Build"
                    }
            };
            for (String[] tc : zeroWorkerCases) {
                final String sql = tc[0];
                final String expected = tc[1];
                final String expectedOp = tc[2];
                final String plan = rows(QueryEngine.BATCH, "EXPLAIN " + sql);
                assertPlanContainsLine(plan, expectedOp, 1);
                Assert.assertFalse("unexpected Gather on 0 workers:\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box on 0 workers:\n" + plan, 3, countSeparatorLines(plan));
                TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
            }
        });

        // 2) PARALLEL(1) on 4-worker pool (0 fiber launches, Workers = 1, single box) AND
        //    runtime activeDriverCount == 1 on cached 4-worker compiled plans (0 workers context + 500 -> 30_000 -> 500 rows)
        runOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE rt_l AS (SELECT x id, (x % 10)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE rt_r AS (SELECT x id, (x % 10)::INT k, (x * 2)::LONG v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE rt_r_unord AS (SELECT * FROM rt_r ORDER BY id * 7_919 % 503)", context);

            final StringBuilder expRt0_500 = new StringBuilder("id\tv2\n");
            final StringBuilder expRt1_500 = new StringBuilder("id\tmv\n");
            final StringBuilder expRt2_500 = new StringBuilder("id\tv\n");
            final long[] rt500Ts = new long[500];
            final long[] rt500Sample2Ts = new long[500];
            final Integer[] rt500K = new Integer[500];
            final long[] rt500V = new long[500];
            for (int i = 0; i < 500; i++) {
                final long x = i + 1;
                rt500Ts[i] = i * 1_000_000L;
                rt500Sample2Ts[i] = (i / 2) * 2_000_000L;
                rt500K[i] = (int) (x % 10);
                rt500V[i] = x * 2;
                expRt0_500.append(x).append('\t').append(4 * x).append('\n');
                expRt1_500.append(x).append('\t').append(2 * x).append('\n');
                expRt2_500.append(x).append('\t').append(x <= 10 ? "null" : 2 * (x - 10)).append('\n');
            }
            final int[] mLt500 = matchAsofOrLt(rt500Ts, rt500K, rt500Sample2Ts, rt500K, true, -1);
            final StringBuilder expRtLt_500 = new StringBuilder("id\tmv\n");
            for (int i = 0; i < 500; i++) {
                expRtLt_500.append(i + 1).append('\t').append(mLt500[i] < 0 ? "null" : rt500V[mLt500[i]]).append('\n');
            }

            // PARALLEL(1) compile-time collapsing + 0 fiber launches
            final String[][] parallelOneCases = {
                    {
                            "SELECT /*+ parallel(1) */ l.id, r.v2 FROM rt_l l ASOF JOIN (SELECT ts, k, v * 2 AS v2 FROM rt_r) r ON (k)",
                            expRt0_500.toString(),
                            "Asof Join Frame Lookup"
                    },
                    {
                            "SELECT /*+ parallel(1) */ l.id, r.mv FROM rt_l l ASOF JOIN (SELECT ts, k, max(v) mv FROM rt_r SAMPLE BY 2s) r ON (k)",
                            expRt1_500.toString(),
                            "Asof Join Sweep"
                    },
                    {
                            "SELECT /*+ parallel(1) */ l.id, r.v FROM rt_l l LT JOIN ((SELECT * FROM rt_r_unord) TIMESTAMP(ts)) r ON (k)",
                            expRt2_500.toString(),
                            "Ordered Build"
                    }
            };
            for (String[] tc : parallelOneCases) {
                final String sql = tc[0];
                final String expected = tc[1];
                final String plan = explainBatch(compiler, context, sql);
                assertPlanContainsLine(plan, tc[2], 1);
                Assert.assertFalse("unexpected Gather under PARALLEL(1):\n" + plan, plan.contains("Gather"));
                Assert.assertEquals("expected single box under PARALLEL(1):\n" + plan, 3, countSeparatorLines(plan));
                final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals(sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
                Assert.assertEquals("expected 0 fiber launches under PARALLEL(1) for " + sql,
                        launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            }

            // Precompute 30k-row expected outputs for cached 4-worker factories (500 rows on day 1 + 29_500 rows on day 2)
            final long[] rt30kTs = new long[30_000];
            final long[] rt30kSample2Ts = new long[30_000];
            final Integer[] rt30kK = new Integer[30_000];
            final long[] rt30kV = new long[30_000];
            final StringBuilder expRt0_30k = new StringBuilder("id\tv2\n");
            final StringBuilder expRt1_30k = new StringBuilder("id\tmv\n");
            for (int i = 0; i < 500; i++) {
                rt30kTs[i] = rt500Ts[i];
                rt30kSample2Ts[i] = rt500Sample2Ts[i];
                rt30kK[i] = rt500K[i];
                rt30kV[i] = rt500V[i];
                expRt0_30k.append(i + 1).append('\t').append(2 * rt30kV[i]).append('\n');
                expRt1_30k.append(i + 1).append('\t').append(rt30kV[i]).append('\n');
            }
            for (int j = 0; j < 29_500; j++) {
                final int i = 500 + j;
                final long x = j + 1;
                rt30kTs[i] = 86_400_000_000L + j * 1_000_000L;
                rt30kSample2Ts[i] = 86_400_000_000L + (j / 2) * 2_000_000L;
                rt30kK[i] = (int) (x % 10);
                rt30kV[i] = x * 2;
                expRt0_30k.append(500 + x).append('\t').append(2 * rt30kV[i]).append('\n');
                expRt1_30k.append(500 + x).append('\t').append(rt30kV[i]).append('\n');
            }
            final int[] mLt3k = matchAsofOrLt(
                    Arrays.copyOf(rt30kTs, 3_000),
                    Arrays.copyOf(rt30kK, 3_000),
                    rt30kSample2Ts,
                    rt30kK,
                    true,
                    -1
            );
            final StringBuilder expRtLt_30k = new StringBuilder("id\tmv\n");
            for (int i = 0; i < 3_000; i++) {
                expRtLt_30k.append(i + 1).append('\t').append(mLt3k[i] < 0 ? "null" : rt30kV[mLt3k[i]]).append('\n');
            }

            // Cached 4-worker factories: test runtime activeDriverCount == 1 -> scale up to 4 -> shrink back to 1
            final String[] cachedQueries = {
                    "SELECT l.id, r.v2 FROM rt_l l ASOF JOIN (SELECT ts, k, v * 2 AS v2 FROM rt_r) r ON (k)",
                    "SELECT l.id, r.mv FROM rt_l l ASOF JOIN (SELECT ts, k, max(v) mv FROM rt_r SAMPLE BY 2s) r ON (k)",
                    "SELECT l.id, r.mv FROM (SELECT * FROM rt_l LIMIT 3_000) l LT JOIN (SELECT ts, k, max(v) mv FROM rt_r SAMPLE BY 2s) r ON (k)"
            };
            final String[] expected500s = {expRt0_500.toString(), expRt1_500.toString(), expRtLt_500.toString()};
            final String[] expected30ks = {expRt0_30k.toString(), expRt1_30k.toString(), expRtLt_30k.toString()};
            for (int qi = 0; qi < cachedQueries.length; qi++) {
                final String sql = cachedQueries[qi];
                final String expected500 = expected500s[qi];
                final String expected30k = expected30ks[qi];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Pass A: small table (500 rows) on 4-worker context -> activeDriverCount == 1, 0 fiber launches
                    long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql + " (500 rows)", expected500, rows(factory, context));
                    Assert.assertEquals(sql + " launched fibers on 500 rows", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));

                    // Pass B: grow tables to 30_000 rows -> parallel execution on 4 workers AND 0-worker context on same factory
                    engine.execute("INSERT INTO rt_l SELECT 500 + x, (x % 10)::INT, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(29_500)", context);
                    engine.execute("INSERT INTO rt_r SELECT 500 + x, (x % 10)::INT, (x * 2)::LONG, timestamp_sequence('2024-01-02', 1_000_000) FROM long_sequence(29_500)", context);
                    TestUtils.assertEquals(sql + " (30k rows, 4w)", expected30k, rows(factory, context));

                    // Run the SAME 4-worker compiled factory with sharedQueryWorkerCount == 0 -> 0 fiber launches!
                    try (SqlExecutionContextImpl zeroWorkerCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                        zeroWorkerCtx.setQueryEngine(QueryEngine.BATCH);
                        launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        TestUtils.assertEquals(sql + " (30k rows, 0w)", expected30k, rows(factory, zeroWorkerCtx));
                        Assert.assertEquals(sql + " launched fibers with 0-worker context", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    }

                    // Pass C: truncate back to 500 rows -> back to 0 fiber launches
                    engine.execute("TRUNCATE TABLE rt_l", context);
                    engine.execute("TRUNCATE TABLE rt_r", context);
                    engine.execute("INSERT INTO rt_l SELECT x, (x % 10)::INT, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(500)", context);
                    engine.execute("INSERT INTO rt_r SELECT x, (x % 10)::INT, (x * 2)::LONG, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(500)", context);
                    launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql + " (back to 500 rows)", expected500, rows(factory, context));
                    Assert.assertEquals(sql + " launched fibers after shrinking back", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }
            }
        });
    }

    private static void assertBatch(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws SqlException {
        TestUtils.assertEquals(sql, expected, rows(compiler, context, QueryEngine.BATCH, sql));
    }

    private static int[] matchAsofOrLt(
            long[] leftTs,
            @Nullable Object[] leftKeys,
            long[] rightTs,
            @Nullable Object[] rightKeys,
            boolean isLt,
            long tolerance
    ) {
        final int n = leftTs.length;
        final int m = rightTs.length;
        final int[] matched = new int[n];
        final Map<Object, Integer> lastByKey = leftKeys != null ? new HashMap<>() : null;
        int lastUnkeyed = -1;
        int r = 0;
        for (int l = 0; l < n; l++) {
            final long lts = leftTs[l];
            if (lts == Numbers.LONG_NULL) {
                matched[l] = -1;
                continue;
            }
            while (r < m && (isLt ? rightTs[r] < lts : rightTs[r] <= lts)) {
                if (lastByKey != null) {
                    lastByKey.put(rightKeys[r], r);
                } else {
                    lastUnkeyed = r;
                }
                r++;
            }
            final int idx;
            if (lastByKey != null) {
                final Integer found = lastByKey.get(leftKeys[l]);
                idx = found != null ? found : -1;
            } else {
                idx = lastUnkeyed;
            }
            if (idx >= 0 && tolerance >= 0 && (lts - rightTs[idx]) > tolerance) {
                matched[l] = -1;
            } else {
                matched[l] = idx;
            }
        }
        return matched;
    }

    private static void putDoubleOrNull(StringSink sink, double value) {
        if (Numbers.isFinite(value)) {
            sink.put(value);
        } else {
            sink.put("null");
        }
    }

    private static String rpad(long value, int length, char pad) {
        final String s = Long.toString(value);
        return s.length() >= length ? s.substring(0, length) : s + String.valueOf(pad).repeat(length - s.length());
    }

    private static String sortLinesWithHeader(String text) {
        final String[] lines = text.split("\n");
        if (lines.length <= 2) {
            return text;
        }
        Arrays.sort(lines, 1, lines.length);
        final StringBuilder sb = new StringBuilder(text.length());
        for (String line : lines) {
            sb.append(line).append('\n');
        }
        return sb.toString();
    }

    private static void assertThrowsRuntime(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engineMode, String sql, String expectedMessage) throws SqlException {
        context.setQueryEngine(engineMode);
        try {
            TestUtils.printSql(compiler, context, sql, new StringSink());
            Assert.fail("expected failure containing '" + expectedMessage + "' in " + engineMode + " for: " + sql);
        } catch (RuntimeException e) {
            TestUtils.assertContains(engineMode + ": " + sql, e.getMessage(), expectedMessage);
        }
    }

    private static void assertPlanContainsLine(String plan, String operation, int workers) {
        final String workerCol = " " + workers + " |";
        final boolean matched = plan.lines().anyMatch(line -> line.contains(operation) && line.endsWith(workerCol));
        Assert.assertTrue("expected '" + operation + "' with Workers=" + workers + " in:\n" + plan, matched);
    }

    private static void assertPlanContainsLineWithRows(String analyzePlan, String operation, int workers, long expectedRows) {
        final boolean hasSeg = analyzePlan.contains("| Seg |");
        final int workersCol = hasSeg ? 5 : 4;
        final int rowsCol = hasSeg ? 6 : 5;
        final int timeCol = hasSeg ? 7 : 6;
        for (String line : analyzePlan.split("\n")) {
            if (line.contains(operation)) {
                final String[] parts = line.split("\\|");
                if (parts.length > timeCol) {
                    final String workersStr = parts[workersCol].trim();
                    final String rowsStr = parts[rowsCol].trim().replace(",", "");
                    if (workersStr.isEmpty() || rowsStr.isEmpty()) {
                        continue;
                    }
                    final int actualWorkers = Integer.parseInt(workersStr);
                    final long actualRows = Long.parseLong(rowsStr);
                    if (actualWorkers == workers && actualRows == expectedRows && !parts[timeCol].trim().isEmpty()) {
                        return;
                    }
                }
            }
        }
        Assert.fail("expected '" + operation + "' with Workers=" + workers + ", Rows=" + expectedRows + " in:\n" + analyzePlan);
    }

    private static int countSeparatorLines(String plan) {
        int count = 0;
        for (String line : plan.split("\n")) {
            if (line.length() >= 4 && line.chars().allMatch(c -> c == '-')) {
                count++;
            }
        }
        return count;
    }

    private static String explainAnalyzeBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN ANALYZE " + sql, sink);
        return sink.toString();
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
        return sink.toString();
    }

    private static long extractTableScanRows(String analyzePlan, String tableName) {
        final boolean hasSeg = analyzePlan.contains("| Seg |");
        final int rowsCol = hasSeg ? 6 : 5;
        for (String line : analyzePlan.split("\n")) {
            if (line.contains("Table Scan") && line.contains("| " + tableName + " ")) {
                final String[] parts = line.split("\\|");
                if (parts.length > rowsCol) {
                    final String rowsStr = parts[rowsCol].trim().replace(",", "");
                    return Long.parseLong(rowsStr);
                }
            }
        }
        return -1;
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) throws SqlException {
        context.setQueryEngine(engine);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, sql, sink);
        return sink.toString();
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private String rows(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            final StringSink sink = new StringSink();
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis assertOpenStepSuspendedMatches(
            CairoEngine engine,
            RecordCursorFactory factory,
            SqlExecutionContext context,
            String expected
    ) throws Exception {
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
        final AtomicInteger openWaits = new AtomicInteger();
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            synchronized (paused) {
                final Object key = pipeline != null ? pipeline : sink;
                if (!paused.computeIfAbsent(key, k -> new IntHashSet()).add(stage + 1)) {
                    return;
                }
            }
            if (stage == BatchTestHooks.OPEN_STEP) {
                openWaits.incrementAndGet();
            }
            sink.accept(new InjectedWait(wakes));
            throw QueryPendingException.INSTANCE;
        });
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, w -> {
            }));
            final StringSink actual = new StringSink();
            CursorPrinter.println(factory.getMetadata(), actual);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                }
            }
            TestUtils.assertEquals(expected, actual);
            Assert.assertTrue("expected OPEN_STEP suspension", openWaits.get() > 0);
            return metrics.metrics();
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
        }
    }

    private void runOnWorkers(int workers, WorkerTest test) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("subquery-asof", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        final FiberRuntime runtime = Objects.requireNonNull(pool.getFiberRuntime());
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, runtime), configuration, LOG));
    }

    private static final class InjectedWait extends TaskWait {
        private final ConcurrentLinkedQueue<Runnable> wakes;

        private InjectedWait(ConcurrentLinkedQueue<Runnable> wakes) {
            this.wakes = wakes;
        }

        @Override
        public void arm(Runnable wake) {
            wakes.add(wake);
        }

        @Override
        public void close() {
        }

        @Override
        public int getReason() {
            return FiberWaitCoordinator.REASON_PROGRESS;
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
