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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.join.JoinSides;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Deterministic regression tests for Wave-2 Track 8:
 * anti-seesaw build-side selection (P1-82/P1-83/P1-84), float NULL/signed-zero key parity,
 * SYMBOL reverse-map bitset pre-filter (P1-8) and UNION ALL dictionary preservation (P1-7),
 * Rust merge skip+gather and bind-LIMIT sizing (P1-17), cached SYMBOL Top-N (P1-98),
 * lagging LIMIT chunk sizing (P1-99), bounded index sampling + probe-cost anti-seesaw (P1-95/M1),
 * unsealed covering ASOF distinct-key priming (P1-96), and static reusable posting cursor rebind (P1-97).
 */
public class BatchWave2Track8Test extends AbstractCairoTest {

    @Test
    public void testFloatNegativeNanAndZeroJoinAndInParity() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-float-keys", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("CREATE TABLE tf (k INT, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("""
                    INSERT INTO tf VALUES
                        (1, 0.0, 0.0::FLOAT, '2024-01-01T00:00:01.000000Z'),
                        (2, -0.0, -0.0::FLOAT, '2024-01-01T00:00:02.000000Z'),
                        (3, NULL, NULL, '2024-01-01T00:00:03.000000Z'),
                        (4, 1.5, 1.5::FLOAT, '2024-01-01T00:00:04.000000Z'),
                        (5, -1.5, -1.5::FLOAT, '2024-01-01T00:00:05.000000Z'),
                        (6, 1e30, 1e30::FLOAT, '2024-01-01T00:00:06.000000Z'),
                        (7, -1e30, -1e30::FLOAT, '2024-01-01T00:00:07.000000Z'),
                        (8, 2.25, 2.25::FLOAT, '2024-01-01T00:00:08.000000Z')""", ctx);
            db.execute("CREATE TABLE tf_zero_pos (k INT, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("""
                    INSERT INTO tf_zero_pos VALUES
                        (10, 0.0, 0.0::FLOAT, '2024-01-01T00:00:01.500000Z'),
                        (20, 1.5, 1.5::FLOAT, '2024-01-01T00:00:04.500000Z')""", ctx);
            db.execute("CREATE TABLE tf_zero_neg (k INT, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("""
                    INSERT INTO tf_zero_neg VALUES
                        (100, -0.0, -0.0::FLOAT, '2024-01-01T00:00:01.000000Z'),
                        (200, 1.5, 1.5::FLOAT, '2024-01-01T00:00:04.000000Z')""", ctx);

            // BATCH canonicalizes -0.0 -> +0.0 and -NaN -> +NaN natively in Rust KeyReader across all join types
            // without injecting redundant (+ 0.0) key projections.
            final String joinExpected = """
                    k\tbk
                    1\t1
                    1\t2
                    2\t1
                    2\t2
                    3\t3
                    4\t5
                    5\t4
                    6\t7
                    7\t6
                    """;
            final String leftJoinExpected = """
                    k\tbk
                    1\t1
                    1\t2
                    2\t1
                    2\t2
                    3\t3
                    4\t5
                    5\t4
                    6\t7
                    7\t6
                    8\tnull
                    """;
            final String asofDoubleExpected = "k\trk\n10\t100\n20\t200\n";
            ctx.setQueryEngine(QueryEngine.BATCH);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k bk FROM tf a JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.d = b.nd ORDER BY a.k, bk", joinExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k bk FROM tf a JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.f = b.nf ORDER BY a.k, bk", joinExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k bk FROM tf a LEFT JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.d = b.nd ORDER BY a.k, bk", leftJoinExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k bk FROM tf a LEFT JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.f = b.nf ORDER BY a.k, bk", leftJoinExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k rk FROM tf_zero_pos a ASOF JOIN tf_zero_neg b ON (d)", asofDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k rk FROM tf_zero_pos a ASOF JOIN tf_zero_neg b ON (f)", asofDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k rk FROM tf_zero_pos a LT JOIN tf_zero_neg b ON (d)", asofDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT a.k, b.k rk FROM tf_zero_pos a LT JOIN tf_zero_neg b ON (f)", asofDoubleExpected);

            final String inDoubleExpected = "k\n1\n2\n3\n4\n5\n6\n7\n";
            final String notInDoubleExpected = "k\n8\n";
            final String existsNegZeroExpected = "k\n1\n2\n";
            final String notExistsNegZeroExpected = "k\n3\n4\n5\n6\n7\n8\n";
            final String existsNonNullExpected = "k\n1\n2\n4\n5\n6\n7\n";
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf a WHERE EXISTS (SELECT 1 FROM tf b WHERE a.d = b.d AND b.k = 2) ORDER BY k", existsNegZeroExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf a WHERE EXISTS (SELECT 1 FROM tf b WHERE a.f = b.f AND b.k = 2) ORDER BY k", existsNegZeroExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf a WHERE NOT EXISTS (SELECT 1 FROM tf b WHERE a.d = b.d AND b.k = 2) ORDER BY k", notExistsNegZeroExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf a WHERE EXISTS (SELECT 1 FROM tf b WHERE a.d = -b.d AND b.d IS NOT NULL) ORDER BY k", existsNonNullExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf a WHERE EXISTS (SELECT 1 FROM tf b WHERE a.f = -b.f AND b.f IS NOT NULL) ORDER BY k", existsNonNullExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf WHERE d IN (SELECT -d FROM tf) ORDER BY k", inDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf WHERE d NOT IN (SELECT -d FROM tf) ORDER BY k", notInDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf WHERE f IN (SELECT -f FROM tf) ORDER BY k", inDoubleExpected);
            assertBatchEquals(compiler, ctx, "SELECT k FROM tf WHERE f NOT IN (SELECT -f FROM tf) ORDER BY k", notInDoubleExpected);

            // Verify BATCH plans key directly on plain float columns (Hash Semi Join, no + 0.0 projection)
            final String inPlan = runSql(compiler, ctx, QueryEngine.BATCH, "EXPLAIN SELECT k FROM tf WHERE d IN (SELECT -d FROM tf)");
            Assert.assertTrue("expected Hash Semi Join for DOUBLE IN: " + inPlan, inPlan.contains("Semi Join") || inPlan.contains("Hash Join"));
            Assert.assertFalse("must not inject redundant + 0.0 projection: " + inPlan, inPlan.contains("+ 0.0"));
            final String existsPlan = runSql(compiler, ctx, QueryEngine.BATCH, "EXPLAIN SELECT k FROM tf a WHERE EXISTS (SELECT 1 FROM tf b WHERE a.d = b.d AND b.k = 2)");
            Assert.assertTrue("expected Hash Semi Join for DOUBLE EXISTS: " + existsPlan, existsPlan.contains("Semi Join") || existsPlan.contains("Hash Join"));
            Assert.assertFalse("must not inject redundant + 0.0 projection: " + existsPlan, existsPlan.contains("+ 0.0"));

            // Decorrelated LATERAL scalar aggregate on -0.0 vs +0.0 matches both rows symmetrically
            assertBatchEquals(compiler, ctx,
                    "SELECT a.k, (SELECT count(*) FROM tf b WHERE b.d = a.d) c FROM tf a WHERE a.k IN (1, 2, 3) ORDER BY a.k",
                    "k\tc\n1\t2\n2\t2\n3\t1\n");

            // LEGACY path is unchanged from HEAD (JoinKeyProjection/CorrelationKeyProjection/StepKeyProjection are BATCH-only)
            final String legacyJoinExpected = """
                    k\tbk
                    1\t2
                    2\t1
                    4\t5
                    5\t4
                    6\t7
                    7\t6
                    """;
            TestUtils.assertEquals("LEGACY DOUBLE JOIN -d", legacyJoinExpected,
                    runSql(compiler, ctx, QueryEngine.LEGACY, "SELECT a.k, b.k bk FROM tf a JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.d = b.nd ORDER BY a.k, bk"));
            TestUtils.assertEquals("LEGACY FLOAT JOIN -f", legacyJoinExpected,
                    runSql(compiler, ctx, QueryEngine.LEGACY, "SELECT a.k, b.k bk FROM tf a JOIN (SELECT k, -d nd, -f nf FROM tf) b ON a.f = b.nf ORDER BY a.k, bk"));
        }, configuration, LOG));
    }

    @Test
    public void testIndexBoundedSamplingHighKeyCountUnsealedAsofAndCursorRebind() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-index", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 1. P1-95: bounded sampling past MAX_ESTIMATE_PROBES=256 + probe-cost anti-seesaw
            db.execute("""
                    CREATE TABLE idx_plain (
                        sym SYMBOL,
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE idx_post (
                        sym SYMBOL CAPACITY 25_000 INDEX TYPE POSTING,
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE idx_cov (
                        sym SYMBOL CAPACITY 25_000 INDEX TYPE POSTING INCLUDE (v, lbl, ts),
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE idx_bmp (
                        sym SYMBOL CAPACITY 25_000 INDEX,
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            for (String tbl : new String[]{"idx_plain", "idx_post", "idx_cov", "idx_bmp"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            ('s' || (x % 20_000))::SYMBOL,
                            x,
                            ('payload_text_segment_' || (x % 200))::VARCHAR,
                            timestamp_sequence('2024-01-01', 3_000_000L)
                        FROM long_sequence(80_000)""", ctx);
            }

            // 300 literal keys (> 256 old cliff, ~1.5% selectivity): index MUST be retained
            final String in300 = buildInList("s", 300);
            final String legacy300 = "SELECT count(), sum(v) FROM idx_plain WHERE sym IN (" + in300 + ")";
            for (String tbl : new String[]{"idx_post", "idx_cov", "idx_bmp"}) {
                final String sql = "SELECT count(), sum(v) FROM " + tbl + " WHERE sym IN (" + in300 + ")";
                final String plan = explainBatch(compiler, ctx, sql);
                TestUtils.assertContains(tbl + " must keep index at 300 keys:\n" + plan, plan, "Index Scan");
                TestUtils.assertNotContains(tbl + " must not fall back at 300 keys:\n" + plan, plan, "exceed the index estimate limit");
                assertBatchMatchesLegacy(compiler, ctx, sql, legacy300);
            }

            // 5,000 literal keys (25% selectivity + huge probe cost): anti-seesaw MUST fall back to scan
            final String in5000 = buildInList("s", 5_000);
            final String post5000 = "SELECT count(), sum(v) FROM idx_post WHERE sym IN (" + in5000 + ")";
            final String plan5000 = explainBatch(compiler, ctx, post5000);
            TestUtils.assertContains("5,000 keys must fall back from posting index:\n" + plan5000, plan5000, "sampled rows");
            assertBatchMatchesLegacy(compiler, ctx, post5000, "SELECT count(), sum(v) FROM idx_plain WHERE sym IN (" + in5000 + ")");

            // 2. index M1: high-selectivity literal IN on covering index falls back without hint, stays covering with hint
            db.execute("""
                    CREATE TABLE cov_sel_plain (
                        sym SYMBOL,
                        v DOUBLE,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE cov_sel (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (v, lbl, ts),
                        v DOUBLE,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            for (String tbl : new String[]{"cov_sel_plain", "cov_sel"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            ('k' || (x % 10))::SYMBOL,
                            x * 0.25,
                            ('v_' || (x % 50))::VARCHAR,
                            timestamp_sequence('2024-02-01', 10_000_000L)
                        FROM long_sequence(20_000)""", ctx);
            }
            final String highSelIn = "('k0', 'k1', 'k2', 'k3', 'k4', 'k5')";
            final String adaptiveCovSql = "SELECT sym, v, lbl, ts FROM cov_sel WHERE sym IN " + highSelIn + " ORDER BY ts";
            final String forcedCovSql = "SELECT /*+ force_use_covering */ sym, v, lbl, ts FROM cov_sel WHERE sym IN " + highSelIn + " ORDER BY ts";
            final String legacyCovSql = "SELECT sym, v, lbl, ts FROM cov_sel_plain WHERE sym IN " + highSelIn + " ORDER BY ts";

            final String adaptiveCovPlan = runSql(compiler, ctx, QueryEngine.BATCH, "EXPLAIN ANALYZE " + adaptiveCovSql);
            TestUtils.assertContains("high-selectivity literal IN must fall back at runtime without hint:\n" + adaptiveCovPlan, adaptiveCovPlan, "sampled rows");
            final String forcedCovPlan = runSql(compiler, ctx, QueryEngine.BATCH, "EXPLAIN ANALYZE " + forcedCovSql);
            TestUtils.assertContains("force_use_covering must keep covering index at runtime:\n" + forcedCovPlan, forcedCovPlan, "covering index");
            TestUtils.assertNotContains("force_use_covering must not fall back:\n" + forcedCovPlan, forcedCovPlan, "sampled rows");
            assertBatchMatchesLegacy(compiler, ctx, adaptiveCovSql, legacyCovSql);
            assertBatchMatchesLegacy(compiler, ctx, forcedCovSql, legacyCovSql);

            // 3. P1-96: unsealed active-partition covering ASOF/LT with 2,000 symbols and only 5 distinct left keys
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE asof_active_plain (
                        k SYMBOL CAPACITY 4_096,
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE asof_active_cov (
                        k SYMBOL CAPACITY 4_096 INDEX TYPE POSTING INCLUDE (v, lbl, ts),
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL""", ctx);
            for (String tbl : new String[]{"asof_active_plain", "asof_active_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            ('sym_' || (x % 2_000))::SYMBOL,
                            x * 10,
                            ('active_val_' || (x % 100))::VARCHAR,
                            timestamp_sequence('2025-01-01', 1_000_000L)
                        FROM long_sequence(25_000)""", ctx);
                // Add an O3 batch into the SAME active unsealed partition so sparse gens exist
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            ('sym_' || (x % 2_000))::SYMBOL,
                            x * 100,
                            ('o3_val_' || (x % 50))::VARCHAR,
                            timestamp_sequence('2025-01-01T00:05:00', 500_000L)
                        FROM long_sequence(1_000)""", ctx);
            }
            db.execute("""
                    CREATE TABLE asof_left AS (
                        SELECT
                            x id,
                            CASE WHEN x % 7 = 0 THEN 'sym_missing'::SYMBOL ELSE ('sym_' || ((x % 5) * 31))::SYMBOL END k,
                            timestamp_sequence('2025-01-01T00:00:05', 50_000_000L) ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            final String activeAsofSql = "SELECT /*+ asof_index(l r) */ l.id, l.k, r.v, r.lbl FROM asof_left l ASOF JOIN asof_active_cov r ON (k)";
            final String activeAsofLegacy = "SELECT l.id, l.k, r.v, r.lbl FROM asof_left l ASOF JOIN asof_active_plain r ON (k)";
            final String activeLtSql = "SELECT /*+ asof_index(l r) */ l.id, l.k, r.v, r.lbl FROM asof_left l LT JOIN asof_active_cov r ON (k)";
            final String activeLtLegacy = "SELECT l.id, l.k, r.v, r.lbl FROM asof_left l LT JOIN asof_active_plain r ON (k)";
            TestUtils.assertContains(explainBatch(compiler, ctx, activeAsofSql), "covering index: k");
            assertBatchMatchesLegacy(compiler, ctx, activeAsofSql, activeAsofLegacy);
            assertBatchMatchesLegacy(compiler, ctx, activeLtSql, activeLtLegacy);

            // 4. P1-97: static reusable posting cursor rebind across 6 partitions, ALTER TABLE ADD COLUMN, FSST VARCHAR, NULLs
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE rebind_plain (
                        k SYMBOL,
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE rebind_cov (
                        k SYMBOL INDEX TYPE POSTING INCLUDE (v, lbl, ts),
                        v LONG,
                        lbl VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            for (String tbl : new String[]{"rebind_plain", "rebind_cov"}) {
                // Partitions 0..2: before ADD COLUMN, with NULLs and long repetitive VARCHARs
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 19 = 0 THEN NULL ELSE ('p' || (x % 12))::SYMBOL END,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE x END,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('repeated_compressible_prefix_for_fsst_' || (x % 7))::VARCHAR END,
                            timestamp_sequence('2024-03-01', 40_000_000L)
                        FROM long_sequence(6_500)""", ctx);
                db.execute("ALTER TABLE " + tbl + " ADD COLUMN extra VARCHAR", ctx);
                // Partitions 3..5: after ADD COLUMN
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 17 = 0 THEN NULL ELSE ('p' || (x % 12))::SYMBOL END,
                            x + 10_000,
                            ('post_alter_compressible_text_' || (x % 9))::VARCHAR,
                            timestamp_sequence('2024-03-05', 40_000_000L),
                            CASE WHEN x % 5 = 0 THEN NULL ELSE ('extra_' || (x % 15))::VARCHAR END
                        FROM long_sequence(6_500)""", ctx);
            }
            db.execute("""
                    CREATE TABLE rebind_left AS (
                        SELECT
                            x id,
                            CASE WHEN x % 10 = 0 THEN NULL ELSE ('p' || (x % 12))::SYMBOL END k,
                            timestamp_sequence('2024-03-01T01:00:00', 800_000_000L) ts
                        FROM long_sequence(600)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            // Multi-partition covering ASOF + LT + ASC/DESC covering IN scans (including NULL key)
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT /*+ asof_index(l r) */ l.id, l.k, r.v, r.lbl FROM rebind_left l ASOF JOIN rebind_cov r ON (k)",
                    "SELECT l.id, l.k, r.v, r.lbl FROM rebind_left l ASOF JOIN rebind_plain r ON (k)");
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT /*+ asof_index(l r) */ l.id, l.k, r.v, r.lbl FROM rebind_left l LT JOIN rebind_cov r ON (k)",
                    "SELECT l.id, l.k, r.v, r.lbl FROM rebind_left l LT JOIN rebind_plain r ON (k)");
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT /*+ force_use_covering */ k, v, lbl, ts FROM rebind_cov WHERE k IN ('p0', 'p5', NULL) ORDER BY ts ASC",
                    "SELECT k, v, lbl, ts FROM rebind_plain WHERE k IN ('p0', 'p5', NULL) ORDER BY ts ASC");
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT /*+ force_use_covering */ k, v, lbl, ts FROM rebind_cov WHERE k IN ('p0', 'p5', NULL) ORDER BY ts DESC",
                    "SELECT k, v, lbl, ts FROM rebind_plain WHERE k IN ('p0', 'p5', NULL) ORDER BY ts DESC");
        }, configuration, LOG));
    }

    @Test
    public void testJoinBuildSideSelectionRightLeftFilteredStarAndKeptPlanGrowth() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-join-sides", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // Large table (~35 MiB raw payload if built into a hash table) vs tiny 200-row table
            db.execute("""
                    CREATE TABLE big_j AS (
                        SELECT
                            (x % 500)::INT k,
                            x v,
                            (x % 100)::INT p,
                            rpad('x', 256, 'a')::VARCHAR payload
                        FROM long_sequence(120_000)
                    )""", ctx);
            db.execute("""
                    CREATE TABLE small_j AS (
                        SELECT
                            x::INT k,
                            (x * 3)::LONG v,
                            (x % 100)::INT r
                        FROM long_sequence(200)
                    )""", ctx);

            // Compute exact expectations with LEGACY before applying a tight 6 MiB query memory limit
            final String rightCountSql = "SELECT count(), sum(a.v), min(length(a.payload)) FROM small_j b RIGHT JOIN big_j a ON b.k = a.k";
            final String rightTopSql = "SELECT b.k, a.v, length(a.payload) len FROM small_j b RIGHT JOIN big_j a ON b.k = a.k ORDER BY a.v LIMIT 5";
            final String leftGroupSql = "SELECT b.k % 7 g, count(), sum(a.v), min(length(a.payload)) FROM small_j b LEFT JOIN big_j a ON b.k = a.k GROUP BY g ORDER BY g";
            final String starFilteredSql = "SELECT count(), sum(sm.v + f.v), min(length(f.payload)) FROM (SELECT * FROM small_j WHERE r < 50) sm JOIN (SELECT * FROM big_j WHERE p < 90) f ON sm.k = f.k";

            final String expectedRightCount = runSql(compiler, ctx, QueryEngine.LEGACY, rightCountSql);
            final String expectedRightTop = runSql(compiler, ctx, QueryEngine.LEGACY, rightTopSql);
            final String expectedLeftGroup = runSql(compiler, ctx, QueryEngine.LEGACY, leftGroupSql);
            final String expectedStarFiltered = runSql(compiler, ctx, QueryEngine.LEGACY, starFilteredSql);

            // A 6 MiB memory limit easily fits building small_j (200 rows) and CANNOT fit building big_j (120k * 256B > 30 MiB)
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
            try {
                ctx.setQueryEngine(QueryEngine.BATCH);
                // P1-83: RIGHT JOIN builds small left table instead of huge right table
                assertBatchEquals(compiler, ctx, rightCountSql, expectedRightCount);
                assertBatchEquals(compiler, ctx, rightTopSql, expectedRightTop);
                // P1-82: order-unobserved LEFT JOIN under GROUP BY builds small left table
                assertBatchEquals(compiler, ctx, leftGroupSql, expectedLeftGroup);
                // P1-82: Tier 3 filtered star join builds small filtered dimension instead of large filtered fact
                assertBatchEquals(compiler, ctx, starFilteredSql, expectedStarFiltered);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // P1-84: kept plans re-derive build side at open after compile-time small table grows past big table
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("CREATE TABLE grow_a (k INT, v LONG, payload VARCHAR)", ctx);
            db.execute("INSERT INTO grow_a SELECT (x % 500)::INT, x, rpad('g', 256, 'z')::VARCHAR FROM long_sequence(20)", ctx);
            db.execute("CREATE TABLE steady_b AS (SELECT (x % 500)::INT k, (x * 2)::LONG v FROM long_sequence(1_000))", ctx);

            final String[] keptSqls = {
                    "SELECT count() FROM grow_a a JOIN steady_b b ON a.k = b.k",
                    "SELECT count() FROM grow_a a JOIN steady_b b ON a.k = b.k WHERE a.v > 7",
                    "SELECT a.k, a.v, b.v bv, length(a.payload) len FROM grow_a a JOIN steady_b b ON a.k = b.k ORDER BY a.v, b.v LIMIT 5",
                    "SELECT b.k, sum(a.v) s, min(length(a.payload)) m FROM grow_a a JOIN steady_b b ON a.k = b.k GROUP BY b.k ORDER BY b.k LIMIT 20"
            };

            ctx.setQueryEngine(QueryEngine.BATCH);
            final RecordCursorFactory[] keptFactories = new RecordCursorFactory[keptSqls.length];
            try {
                // Compile while grow_a (20 rows) << steady_b (1,000 rows), so compile-time planned build is grow_a
                for (int i = 0; i < keptSqls.length; i++) {
                    keptFactories[i] = compiler.compile(keptSqls[i], ctx).getRecordCursorFactory();
                    // Warm once on small grow_a
                    runFactory(keptFactories[i], ctx);
                }

                // Now grow grow_a to 120,020 rows (~35 MiB payload)
                ctx.setQueryEngine(QueryEngine.LEGACY);
                db.execute("INSERT INTO grow_a SELECT (x % 500)::INT, x + 20, rpad('g', 256, 'z')::VARCHAR FROM long_sequence(120_000)", ctx);

                final String[] expectedAfterGrowth = new String[keptSqls.length];
                for (int i = 0; i < keptSqls.length; i++) {
                    expectedAfterGrowth[i] = runSql(compiler, ctx, QueryEngine.LEGACY, keptSqls[i]);
                }

                // Re-execute the SAME compiled factories under a 6 MiB limit: must flip to building steady_b (1,000 rows)
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
                try {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (int i = 0; i < keptSqls.length; i++) {
                        final String actual = runFactory(keptFactories[i], ctx);
                        TestUtils.assertEquals(keptSqls[i], expectedAfterGrowth[i], actual);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            } finally {
                for (RecordCursorFactory factory : keptFactories) {
                    if (factory != null) {
                        factory.close();
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testJoinSidesThreeTierAntiSeesawSelection() {
        // Tier 1: both exact pre-dynamic-filter reported sizes -> strictly smaller wins, tie keeps planned side
        Assert.assertTrue(JoinSides.chooseMasterBuilt(100, 100, 101, 101, false));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(101, 101, 100, 100, true));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(100, 100, 100, 100, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(100, 100, 100, 100, false));

        // Tier 2: exact master vs filtered slave
        // Filtered upper bound <= exact reported -> build filtered slave
        Assert.assertFalse(JoinSides.chooseMasterBuilt(5_000, 5_000, -1, 5_000, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(5_000, 5_000, -1, 1_000, true));
        // Exact master <= 65_536 -> build exact master even when slave bound is unknown or slightly larger
        Assert.assertTrue(JoinSides.chooseMasterBuilt(65_536, 65_536, -1, 65_537, false));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(65_536, 65_536, -1, -1, false));
        // Exact master > 65_536 and exact * 4 <= filtered bound -> build exact master
        Assert.assertTrue(JoinSides.chooseMasterBuilt(100_000, 100_000, -1, 400_000, false));
        // Near-tie above 65_536 -> keep planner order (anti-seesaw)
        Assert.assertFalse(JoinSides.chooseMasterBuilt(100_000, 100_000, -1, 399_999, false));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(100_000, 100_000, -1, 399_999, true));

        // Tier 2 symmetric: filtered master vs exact slave
        Assert.assertTrue(JoinSides.chooseMasterBuilt(5_000, -1, 5_000, 5_000, false));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(65_537, -1, 65_536, 65_536, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(-1, -1, 65_536, 65_536, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(400_000, -1, 100_000, 100_000, true));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(399_999, -1, 100_000, 100_000, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(399_999, -1, 100_000, 100_000, false));

        // Tier 3: both filtered
        // Decisive 4x bound gap -> build smaller side
        Assert.assertTrue(JoinSides.chooseMasterBuilt(100_000, -1, -1, 400_000, false));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(400_000, -1, -1, 100_000, true));
        // Small (<= 65_536) vs large (> 256_000) -> build smaller side
        Assert.assertTrue(JoinSides.chooseMasterBuilt(65_536, -1, -1, 256_001, false));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(256_001, -1, -1, 65_536, true));
        // Non-decisive gap -> preserve planner order (prevents 100M-filtered vs 10M-filtered seesaw)
        Assert.assertFalse(JoinSides.chooseMasterBuilt(65_536, -1, -1, 256_000, false));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(65_536, -1, -1, 256_000, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(100_000, -1, -1, 399_999, false));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(399_999, -1, -1, 100_000, true));
        Assert.assertFalse(JoinSides.chooseMasterBuilt(4_000_000, -1, -1, 4_000_000, false));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(4_000_000, -1, -1, 4_000_000, true));

        // Selective filter estimate overrides raw pre-filter upper bound in both directions.
        // Master exact = 50_000 vs slave raw bound = 500_000 with selective estimate = 5_000 -> build slave.
        Assert.assertFalse(JoinSides.chooseMasterBuilt(50_000, 50_000, -1, -1, 500_000, 5_000, true));
        // Symmetric: master raw bound = 500_000 with selective estimate = 5_000 vs slave exact = 50_000 -> build master.
        Assert.assertTrue(JoinSides.chooseMasterBuilt(500_000, -1, 5_000, 50_000, 50_000, -1, false));
        // Non-selective filter estimate (250_000 > 50_000 * 4) -> build smaller exact side.
        Assert.assertTrue(JoinSides.chooseMasterBuilt(50_000, 50_000, -1, -1, 500_000, 250_000, false));
        // Both filtered with decisive estimate gap -> build smaller estimated side.
        Assert.assertFalse(JoinSides.chooseMasterBuilt(500_000, -1, 200_000, -1, 500_000, 10_000, true));
        Assert.assertTrue(JoinSides.chooseMasterBuilt(500_000, -1, 10_000, -1, 500_000, 200_000, false));
    }

    @Test
    public void testSelectiveFilteredLargeTableIsChosenAsBuildSide() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-join-sel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // Mid-sized unfiltered table (60k rows with 256-byte payload => ~15 MiB if built)
            db.execute("""
                    CREATE TABLE mid_unfiltered AS (
                        SELECT
                            (x % 2_000)::INT k,
                            x v,
                            rpad('m', 256, 'm')::VARCHAR payload
                        FROM long_sequence(60_000)
                    )""", ctx);
            // Large table (200k rows) with 1% selective predicate (p = 0 => 2,000 rows)
            db.execute("""
                    CREATE TABLE big_filtered AS (
                        SELECT
                            (x % 2_000)::INT k,
                            x v,
                            (x % 100)::INT p
                        FROM long_sequence(200_000)
                    )""", ctx);

            final String midFirstSql = "SELECT count(), sum(m.v), sum(b.v), min(length(m.payload)) "
                    + "FROM mid_unfiltered m JOIN big_filtered b ON m.k = b.k WHERE b.p = 0";
            final String bigFirstSql = "SELECT count(), sum(m.v), sum(b.v), min(length(m.payload)) "
                    + "FROM big_filtered b JOIN mid_unfiltered m ON b.k = m.k WHERE b.p = 0";
            final String serialMidFirstSql = "SELECT /*+ parallel(1) */ count(), sum(m.v), sum(b.v), min(length(m.payload)) "
                    + "FROM mid_unfiltered m JOIN big_filtered b ON m.k = b.k WHERE b.p = 0";
            final String serialBigFirstSql = "SELECT /*+ parallel(1) */ count(), sum(m.v), sum(b.v), min(length(m.payload)) "
                    + "FROM big_filtered b JOIN mid_unfiltered m ON b.k = m.k WHERE b.p = 0";

            final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, midFirstSql);

            // Under a 6 MiB query memory limit, building mid_unfiltered (60k * 256B > 15 MiB)
            // exceeds memory, whereas building the selectively filtered big_filtered (2,000 rows) fits easily.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
            try {
                ctx.setQueryEngine(QueryEngine.BATCH);
                assertBatchEquals(compiler, ctx, midFirstSql, expected);
                assertBatchEquals(compiler, ctx, bigFirstSql, expected);
                assertBatchEquals(compiler, ctx, serialMidFirstSql, expected);
                assertBatchEquals(compiler, ctx, serialBigFirstSql, expected);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSortRustGatherSkipBindLimitCachedSymbolTopNAndLaggingLimit() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-sort-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 1. P1-17b: Rust Streams::skip + gather_fixed + gather_var across 3 branches (native, Parquet, absent column)
            for (int b = 0; b < 3; b++) {
                db.execute("CREATE TABLE ms" + b + " ("
                        + "ts TIMESTAMP, "
                        + "b1 BYTE, "
                        + "s2 SHORT, "
                        + "i4 INT, "
                        + "l8 LONG, "
                        + "u16 UUID, "
                        + "vc VARCHAR, "
                        + "st STRING, "
                        + "sym SYMBOL"
                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                db.execute("INSERT INTO ms" + b + " SELECT "
                        + "timestamp_sequence('2024-05-01', 100_000L) + " + (b * 33_000L) + ", "
                        + "(x % 120)::BYTE, "
                        + "(x % 30_000)::SHORT, "
                        + "CASE WHEN x % 17 = 0 THEN NULL ELSE x::INT END, "
                        + "x * 10 + " + b + ", "
                        + "CASE WHEN x % 23 = 0 THEN NULL ELSE rnd_uuid4() END, "
                        + "CASE WHEN x % 19 = 0 THEN NULL WHEN x % 3 = 0 THEN ('inline_' || (x % 50))::VARCHAR ELSE ('long_out_of_line_varchar_payload_' || x)::VARCHAR END, "
                        + "CASE WHEN x % 13 = 0 THEN NULL ELSE ('str_' || (x % 97))::STRING END, "
                        + "('s' || (x % 40))::SYMBOL "
                        + "FROM long_sequence(10_000)", ctx);
            }
            // Add an extra column only after data exists in ms2 so ms2 has an absent-column partition
            db.execute("ALTER TABLE ms0 ADD COLUMN opt VARCHAR", ctx);
            db.execute("ALTER TABLE ms1 ADD COLUMN opt VARCHAR", ctx);
            db.execute("ALTER TABLE ms2 ADD COLUMN opt VARCHAR", ctx);
            db.execute("INSERT INTO ms0 SELECT timestamp_sequence('2024-05-03', 100_000L), 1::BYTE, 2::SHORT, x::INT, x, NULL, 'v'::VARCHAR, 's'::STRING, 's0'::SYMBOL, ('opt_' || x)::VARCHAR FROM long_sequence(500)", ctx);
            db.execute("ALTER TABLE ms1 CONVERT PARTITION TO PARQUET WHERE ts >= '2024-05-01'", ctx);

            final String unionSql = "SELECT ts, b1, s2, i4, l8, u16, vc, st, sym, opt FROM ms0"
                    + " UNION ALL SELECT ts, b1, s2, i4, l8, u16, vc, st, sym, opt FROM ms1"
                    + " UNION ALL SELECT ts, b1, s2, i4, l8, u16, vc, st, sym, opt FROM ms2";
            assertBatchMatchesLegacy(compiler, ctx, unionSql + " ORDER BY ts ASC LIMIT 12_000, 12_060", unionSql + " ORDER BY ts ASC LIMIT 12_000, 12_060");
            assertBatchMatchesLegacy(compiler, ctx, unionSql + " ORDER BY ts DESC LIMIT 8_000, 8_050", unionSql + " ORDER BY ts DESC LIMIT 8_000, 8_050");

            // 2. P1-17a: bind LIMIT parallelism chosen at open across brief/parallel/brief reuse + large-offset small-window LIMIT
            db.execute("CREATE TABLE bm0 AS (SELECT (x * 2)::TIMESTAMP ts, x v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE bm1 AS (SELECT (x * 2 + 1)::TIMESTAMP ts, x v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            final String bindMergeSql = "SELECT ts, v FROM bm0 UNION ALL SELECT ts, v FROM bm1 ORDER BY ts LIMIT $1";
            final BindVariableService binds = ctx.getBindVariableService();
            try (RecordCursorFactory batchFactory = compileInEngine(compiler, ctx, QueryEngine.BATCH, bindMergeSql)) {
                for (long lim : new long[]{10L, 50_000L, 5L}) {
                    binds.clear();
                    binds.setLong(0, lim);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String batchOut = runFactory(batchFactory, ctx);
                    final String legacyOut = runSql(compiler, ctx, QueryEngine.LEGACY,
                            "SELECT ts, v FROM bm0 UNION ALL SELECT ts, v FROM bm1 ORDER BY ts LIMIT " + lim);
                    TestUtils.assertEquals("bind LIMIT " + lim, legacyOut, batchOut);
                }
            } finally {
                binds.clear();
            }
            // Large hi with tiny (hi - lo): must NOT take brief-limit serial path incorrectly and must return exact rows
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT ts, v FROM bm0 UNION ALL SELECT ts, v FROM bm1 ORDER BY ts LIMIT 70_000, 70_015",
                    "SELECT ts, v FROM bm0 UNION ALL SELECT ts, v FROM bm1 ORDER BY ts LIMIT 70_000, 70_015");

            // 3. P1-98: SYMBOL Top-N over filtered scan (both cold and after symbol reader caches sorted order)
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE sym_topn AS (
                        SELECT
                            ('sym_' || lpad(((x * 37) % 5_000)::VARCHAR, 5, '0'))::SYMBOL s,
                            x v,
                            timestamp_sequence('2024-06-01', 1_000_000L) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            final String symTopNSql = "SELECT s, v FROM sym_topn WHERE v % 3 = 0 ORDER BY s ASC, v ASC LIMIT 25";
            final String symTopNDescSql = "SELECT s, v FROM sym_topn WHERE v % 3 = 0 ORDER BY s DESC, v DESC LIMIT 25";
            // Cold run
            assertBatchMatchesLegacy(compiler, ctx, symTopNSql, symTopNSql);
            // Warm symbol sorted-key cache via unfiltered ORDER BY s LIMIT 10
            assertBatchMatchesLegacy(compiler, ctx, "SELECT s FROM sym_topn ORDER BY s ASC LIMIT 10", "SELECT s FROM sym_topn ORDER BY s ASC LIMIT 10");
            // Cached run over filtered scan
            assertBatchMatchesLegacy(compiler, ctx, symTopNSql, symTopNSql);
            assertBatchMatchesLegacy(compiler, ctx, symTopNDescSql, symTopNDescSql);

            // 4. P1-99: lagging negative-hi LIMIT (LIMIT 0, -1 and LIMIT lo, -k)
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT ts, v FROM bm0 LIMIT 0, -1",
                    "SELECT ts, v FROM bm0 LIMIT 0, -1");
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT ts, v FROM bm0 LIMIT 100, -100",
                    "SELECT ts, v FROM bm0 LIMIT 100, -100");
            assertBatchMatchesLegacy(compiler, ctx,
                    "SELECT ts, v FROM bm0 LIMIT 39_990, -5",
                    "SELECT ts, v FROM bm0 LIMIT 39_990, -5");
        }, configuration, LOG));
    }

    @Test
    public void testSymbolBitsetHighCardinalityAndUnionAllSymbolJoin() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-sym-join", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 1. P1-8: 60,000 distinct probe symbols x 300 build symbols (0.5% hit rate -> CompactRows bitset)
            db.execute("""
                    CREATE TABLE u_probe AS (
                        SELECT
                            CASE WHEN x % 500 = 0 THEN NULL ELSE ('sym_' || (x % 60_000))::SYMBOL END s,
                            x v
                        FROM long_sequence(120_000)
                    )""", ctx);
            db.execute("""
                    CREATE TABLE u_dim_low AS (
                        SELECT
                            CASE WHEN x = 1 THEN NULL ELSE ('sym_' || (x * 197))::SYMBOL END s,
                            x w
                        FROM long_sequence(300)
                    )""", ctx);
            db.execute("""
                    CREATE TABLE u_dim_mid AS (
                        SELECT
                            ('sym_' || (x * 2))::SYMBOL s,
                            x w
                        FROM long_sequence(10_000)
                    )""", ctx);

            for (String dim : new String[]{"u_dim_low", "u_dim_mid"}) {
                for (String joinKind : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                    final String sql = "SELECT count(), sum(u.v), sum(d.w) FROM u_probe u " + joinKind + " " + dim + " d ON u.s = d.s";
                    assertBatchMatchesLegacy(compiler, ctx, sql, sql);
                }
                final String semiSql = "SELECT count(), sum(v) FROM u_probe WHERE s IN (SELECT s FROM " + dim + ")";
                final String antiSql = "SELECT count(), sum(v) FROM u_probe WHERE s NOT IN (SELECT s FROM " + dim + ")";
                // Compute exact independent SEMI/ANTI oracle in Java (QuestDB IN/NOT IN matches NULL with NULL)
                final boolean dimHasNull = dim.equals("u_dim_low");
                long semiCnt = 0;
                long semiSum = 0;
                long antiCnt = 0;
                long antiSum = 0;
                for (int x = 1; x <= 120_000; x++) {
                    final boolean isNull = x % 500 == 0;
                    final boolean matched;
                    if (isNull) {
                        matched = dimHasNull;
                    } else {
                        final int symId = x % 60_000;
                        if (dimHasNull) {
                            matched = symId > 0 && symId % 197 == 0 && (symId / 197) >= 2 && (symId / 197) <= 300;
                        } else {
                            matched = symId > 0 && (symId & 1) == 0 && (symId / 2) >= 1 && (symId / 2) <= 10_000;
                        }
                    }
                    if (matched) {
                        semiCnt++;
                        semiSum += x;
                    } else {
                        antiCnt++;
                        antiSum += x;
                    }
                }
                assertBatchEquals(compiler, ctx, semiSql, "count\tsum\n" + semiCnt + "\t" + semiSum + "\n");
                assertBatchEquals(compiler, ctx, antiSql, "count\tsum\n" + antiCnt + "\t" + antiSum + "\n");
            }

            // 2. P1-7: UNION ALL SYMBOL join preserving per-branch dictionaries when only join key reads SYMBOL
            db.execute("""
                    CREATE TABLE ua1 AS (
                        SELECT ('sym_' || (x % 20_000))::SYMBOL s, x v FROM long_sequence(30_000)
                    )""", ctx);
            db.execute("""
                    CREATE TABLE ua2 AS (
                        SELECT ('sym_' || ((x * 3) % 20_000))::SYMBOL s, x v FROM long_sequence(30_000)
                    )""", ctx);

            // Key-only SYMBOL use across UNION ALL (preserves per-branch dictionaries!)
            final String unionJoinKeyOnly = "SELECT count(), sum(u.v), sum(d.w) FROM ("
                    + "SELECT s, v FROM ua1 WHERE v <= 20_000 UNION ALL SELECT s, v FROM ua2 WHERE v <= 20_000"
                    + ") u JOIN u_dim_low d ON u.s = d.s";
            assertBatchMatchesLegacy(compiler, ctx, unionJoinKeyOnly, unionJoinKeyOnly);

            // Also verify when SYMBOL is projected/grouped above UNION ALL (dictionary unification still active!)
            final String unionJoinProjected = "SELECT u.s, count() c, sum(u.v) sv FROM ("
                    + "SELECT s, v FROM ua1 WHERE v <= 5_000 UNION ALL SELECT s, v FROM ua2 WHERE v <= 5_000"
                    + ") u JOIN u_dim_low d ON u.s = d.s GROUP BY u.s ORDER BY u.s";
            assertBatchMatchesLegacy(compiler, ctx, unionJoinProjected, unionJoinProjected);
        }, configuration, LOG));
    }

    @Test
    public void testUnionAllReversedBranchSymbolDictionariesAcrossBoundaries() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-p1-7-rev", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // Distinct reversed SYMBOL encodings:
            // rev_a: 0='A', 1='B'; rev_b: 0='B', 1='A'; rev_c: 0='C', 1='B', 2='A'
            db.execute("CREATE TABLE rev_a (ts TIMESTAMP, s SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("INSERT INTO rev_a VALUES ('2024-01-01T00:00:01Z', 'A', 10), ('2024-01-01T00:00:02Z', 'B', 100)", ctx);
            db.execute("INSERT INTO rev_a SELECT timestamp_sequence('2024-01-01T00:01:00Z', 1_000_000L), CASE WHEN x % 3 = 0 THEN 'A' ELSE 'B' END::SYMBOL, CASE WHEN x % 3 = 0 THEN 10L ELSE 100L END FROM long_sequence(2_000)", ctx);

            db.execute("CREATE TABLE rev_b (ts TIMESTAMP, s SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("INSERT INTO rev_b VALUES ('2024-01-01T00:00:01.5Z', 'B', 1_000), ('2024-01-01T00:00:02.5Z', 'A', 1)", ctx);
            db.execute("INSERT INTO rev_b SELECT timestamp_sequence('2024-01-01T00:01:00.5Z', 1_000_000L), CASE WHEN x % 4 = 0 THEN 'B' ELSE 'A' END::SYMBOL, CASE WHEN x % 4 = 0 THEN 1_000L ELSE 1L END FROM long_sequence(2_000)", ctx);

            db.execute("CREATE TABLE rev_c (ts TIMESTAMP, s SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("INSERT INTO rev_c VALUES ('2024-01-01T00:00:01.2Z', 'C', 5), ('2024-01-01T00:00:02.2Z', 'B', 50), ('2024-01-01T00:00:03.2Z', 'A', 500)", ctx);
            db.execute("INSERT INTO rev_c SELECT timestamp_sequence('2024-01-01T00:01:00.2Z', 1_000_000L), CASE WHEN x % 3 = 0 THEN 'C' WHEN x % 3 = 1 THEN 'B' ELSE 'A' END::SYMBOL, x FROM long_sequence(1_500)", ctx);

            db.execute("CREATE TABLE rev_dim (s SYMBOL, w LONG)", ctx);
            db.execute("INSERT INTO rev_dim VALUES ('A', 2), ('B', 7), ('C', 13)", ctx);

            // (a) Direct parallel UNION ALL join: per-branch dictionaries preserved (no Cast on s) and exact weighted sum
            final String directParallelSql = "SELECT count(), sum(u.v * d.w) FROM ("
                    + "SELECT s, v FROM rev_a UNION ALL SELECT s, v FROM rev_b"
                    + ") u JOIN rev_dim d ON u.s = d.s";
            final String directPlan = explainBatch(compiler, ctx, directParallelSql);
            TestUtils.assertNotContains("direct parallel P1-7 must skip Cast/shared dict:\n" + directPlan, directPlan, "Cast");
            assertBatchMatchesLegacy(compiler, ctx, directParallelSql, directParallelSql);

            // (a2) Direct serial UNION ALL join via /*+ parallel(1) */
            final String directSerialSql = "SELECT /*+ parallel(1) */ count(), sum(u.v * d.w) FROM ("
                    + "SELECT s, v FROM rev_a UNION ALL SELECT s, v FROM rev_b"
                    + ") u JOIN rev_dim d ON u.s = d.s";
            assertBatchMatchesLegacy(compiler, ctx, directSerialSql, directParallelSql);

            // (b) Serial-to-parallel FanOutInput boundary: LIMIT makes both branches serial Subplans
            final String fanOutSql = "SELECT count(), sum(u.v * d.w) FROM ("
                    + "(SELECT s, v FROM rev_a LIMIT 1_000) UNION ALL (SELECT s, v FROM rev_b LIMIT 1_000)"
                    + ") u JOIN rev_dim d ON u.s = d.s";
            assertBatchMatchesLegacy(compiler, ctx, fanOutSql, fanOutSql);

            // (c) Gather / RIGHT / LEFT / FULL / ORDER BY / LIMIT boundaries
            for (String joinKind : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                final String q = "SELECT count(), sum(u.v * d.w) FROM ("
                        + "SELECT s, v FROM rev_a UNION ALL SELECT s, v FROM rev_b"
                        + ") u " + joinKind + " rev_dim d ON u.s = d.s";
                assertBatchMatchesLegacy(compiler, ctx, q, q);
            }
            final String orderedLimitSql = "SELECT u.v, d.w FROM ("
                    + "SELECT s, v FROM rev_a UNION ALL SELECT s, v FROM rev_b"
                    + ") u JOIN rev_dim d ON u.s = d.s ORDER BY u.v, d.w LIMIT 20";
            assertBatchMatchesLegacy(compiler, ctx, orderedLimitSql, orderedLimitSql);

            // (d) Nested merged UNION ALL inside non-merged outer UNION ALL
            final String nestedMergedSql = "SELECT count(), sum(u.v * d.w) FROM ("
                    + "(SELECT ts, s, v FROM rev_a UNION ALL SELECT ts, s, v FROM rev_b ORDER BY ts)"
                    + " UNION ALL SELECT ts, s, v FROM rev_c"
                    + ") u JOIN rev_dim d ON u.s = d.s";
            assertBatchMatchesLegacy(compiler, ctx, nestedMergedSql, nestedMergedSql);

            // (e) 3-way nested mixed serial + parallel UNION ALL
            final String mixedThreeWaySql = "SELECT count(), sum(u.v * d.w) FROM ("
                    + "((SELECT s, v FROM rev_a LIMIT 1_000) UNION ALL (SELECT s, v FROM rev_b LIMIT 1_000))"
                    + " UNION ALL SELECT s, v FROM rev_c"
                    + ") u JOIN rev_dim d ON u.s = d.s";
            assertBatchMatchesLegacy(compiler, ctx, mixedThreeWaySql, mixedThreeWaySql);
        }, configuration, LOG));
    }

    @Test
    public void testBatchMergeArrayStringAbsentAndDynamicSymbolOwner() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("w2-merge-edge", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("CREATE TABLE ma0 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE ma1 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("INSERT INTO ma0 SELECT timestamp_sequence('2024-07-01', 1_000_000L), x::INT FROM long_sequence(400)", ctx);
            db.execute("INSERT INTO ma1 SELECT timestamp_sequence('2024-07-01T00:00:00.5Z', 1_000_000L), x::INT FROM long_sequence(400)", ctx);
            // Add SYMBOL column only after data exists so partition 0 of ma0 has LAYOUT_ABSENT while ma1 has values
            db.execute("ALTER TABLE ma0 ADD COLUMN sym SYMBOL", ctx);
            db.execute("ALTER TABLE ma1 ADD COLUMN sym SYMBOL", ctx);
            db.execute("INSERT INTO ma1 SELECT timestamp_sequence('2024-07-02', 1_000_000L), (x + 400)::INT, ('tag_' || (x % 13))::SYMBOL FROM long_sequence(400)", ctx);

            // 1. ARRAY_STRING (both populated and ABSENT via unmatched LEFT JOIN) must not enter gatherFixed
            final String arrStrSql = "SELECT ts, current_schemas(true) sc FROM ma0"
                    + " UNION ALL SELECT ts, current_schemas(false) sc FROM ma1 ORDER BY ts ASC LIMIT 200";
            final String arrStrDescSql = "SELECT ts, current_schemas(true) sc FROM ma0"
                    + " UNION ALL SELECT ts, current_schemas(false) sc FROM ma1 ORDER BY ts DESC LIMIT 200";
            final String arrStrAbsentSql = "SELECT a.ts, b.sc FROM ma0 a LEFT JOIN (SELECT v, current_schemas(true) sc FROM ma1 WHERE v < 0) b ON a.v = b.v"
                    + " UNION ALL SELECT a.ts, b.sc FROM ma1 a LEFT JOIN (SELECT v, current_schemas(false) sc FROM ma0 WHERE v < 0) b ON a.v = b.v ORDER BY ts ASC LIMIT 200";
            assertBatchMatchesLegacy(compiler, ctx, arrStrSql, arrStrSql);
            assertBatchMatchesLegacy(compiler, ctx, arrStrDescSql, arrStrDescSql);
            assertBatchMatchesLegacy(compiler, ctx, arrStrAbsentSql, arrStrAbsentSql);

            // 2. SYMBOL with branch 0 ABSENT + branch 1 non-absent, and dynamic v::SYMBOL with BufferOwner symbolOwner
            final String absentSymMerge = "SELECT ts, sym, v FROM ma0 UNION ALL SELECT ts, sym, v FROM ma1 ORDER BY ts ASC";
            final String absentSymMergeDesc = "SELECT ts, sym, v FROM ma0 UNION ALL SELECT ts, sym, v FROM ma1 ORDER BY ts DESC LIMIT 500";
            final String dynamicSymMerge = "SELECT ts, ('d_' || (v % 19))::SYMBOL ds, v FROM ma0"
                    + " UNION ALL SELECT ts, ('d_' || (v % 19))::SYMBOL ds, v FROM ma1 ORDER BY ts ASC";
            assertBatchMatchesLegacy(compiler, ctx, absentSymMerge, absentSymMerge);
            assertBatchMatchesLegacy(compiler, ctx, absentSymMergeDesc, absentSymMergeDesc);
            assertBatchMatchesLegacy(compiler, ctx, dynamicSymMerge, dynamicSymMerge);
        }, configuration, LOG));
    }

    @Test
    public void testPostingCursorRebindAcrossGrowingCoverCountAndImplicitNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pc_small (k SYMBOL INDEX TYPE POSTING INCLUDE (v), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pc_small SELECT ('k' || (x % 5))::SYMBOL, x * 10, timestamp_sequence('2024-08-01', 1_000_000L) FROM long_sequence(50)");

            // Table with 4 covered columns and columnTop > 0 (implicit NULLs on rows 0..19)
            execute("CREATE TABLE pc_wide (v LONG, c2 INT, c3 VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pc_wide SELECT x, x::INT, ('w_' || x)::VARCHAR, timestamp_sequence('2024-08-01', 1_000_000L) FROM long_sequence(20)");
            execute("ALTER TABLE pc_wide ADD COLUMN k SYMBOL");
            execute("ALTER TABLE pc_wide ALTER COLUMN k ADD INDEX TYPE POSTING INCLUDE (v, c2, c3, ts)");
            execute("INSERT INTO pc_wide SELECT x + 20, (x + 20)::INT, ('w_' || (x + 20))::VARCHAR, timestamp_sequence('2024-08-01T00:01:00Z', 1_000_000L), CASE WHEN x % 4 = 0 THEN NULL ELSE ('k' || (x % 5))::SYMBOL END FROM long_sequence(40)");

            try (TableReader rSmall = getReader("pc_small");
                 TableReader rWide = getReader("pc_wide")) {
                final int smallSymCol = rSmall.getMetadata().getColumnIndex("k");
                final int wideSymCol = rWide.getMetadata().getColumnIndex("k");
                rSmall.openPartition(0);
                rWide.openPartition(0);

                // Backward cursor: coverCount 1 -> coverCount 4, hitting implicit NULLs in readSingleForKey
                final PostingIndexBwdReader bwdSmall = (PostingIndexBwdReader) rSmall.getIndexReader(0, smallSymCol, IndexReader.DIR_BACKWARD);
                final PostingIndexBwdReader bwdWide = (PostingIndexBwdReader) rWide.getIndexReader(0, wideSymCol, IndexReader.DIR_BACKWARD);
                final int smallKey = TableUtils.toIndexKey(rSmall.getSymbolMapReader(smallSymCol).keyOf("k1"));
                final int wideKey = TableUtils.toIndexKey(rWide.getSymbolMapReader(wideSymCol).keyOf("k1"));
                CoveringRowCursor bwdCursor = null;
                try {
                    bwdCursor = bwdSmall.getDetachedCursor(smallKey, 0, 49, new int[]{0}, null);
                    Assert.assertTrue(bwdCursor.hasNext());
                    final long smallRow = bwdCursor.next();
                    Assert.assertEquals((smallRow + 1) * 10L, bwdCursor.getCoveredLong(0));

                    // Rebind directly from coverCount=1 onto coverCount=4 and hit implicit-NULL readSingleForKey
                    // while keyBlockAddrs still has length 1 (< bwdOwner.coverCount == 4)
                    bwdCursor = bwdWide.getDetachedCursor(0, 0, 19, new int[]{0, 1, 2, 3}, bwdCursor);
                    final int implicitRow = bwdCursor.readSingleForKey(0, 0, 19);
                    Assert.assertEquals(19, implicitRow);

                    // Now read a populated non-NULL key on coverCount=4 (grows keyBlockAddrs to 4 cleanly)
                    bwdCursor = bwdWide.getDetachedCursor(wideKey, 0, 59, new int[]{0, 1, 2, 3}, bwdCursor);
                    Assert.assertTrue(bwdCursor.hasNext());
                    final long wideRow = bwdCursor.next();
                    Assert.assertEquals(wideRow + 1, bwdCursor.getCoveredLong(0));
                    Assert.assertEquals((int) (wideRow + 1), bwdCursor.getCoveredInt(1));
                } finally {
                    if (bwdCursor != null) {
                        bwdCursor.close();
                    }
                }

                // Forward cursor: coverCount 1 -> coverCount 4 rebind
                final PostingIndexFwdReader fwdSmall = (PostingIndexFwdReader) rSmall.getIndexReader(0, smallSymCol, IndexReader.DIR_FORWARD);
                final PostingIndexFwdReader fwdWide = (PostingIndexFwdReader) rWide.getIndexReader(0, wideSymCol, IndexReader.DIR_FORWARD);
                CoveringRowCursor fwdCursor = null;
                try {
                    fwdCursor = fwdSmall.getDetachedCursor(smallKey, 0, 49, new int[]{0}, null);
                    Assert.assertTrue(fwdCursor.hasNext());
                    final long smallRow = fwdCursor.next();
                    Assert.assertEquals((smallRow + 1) * 10L, fwdCursor.getCoveredLong(0));

                    fwdCursor = fwdWide.getDetachedCursor(wideKey, 0, 59, new int[]{0, 1, 2, 3}, fwdCursor);
                    Assert.assertTrue(fwdCursor.hasNext());
                    final long wideRow = fwdCursor.next();
                    Assert.assertEquals(wideRow + 1, fwdCursor.getCoveredLong(0));
                    Assert.assertEquals((int) (wideRow + 1), fwdCursor.getCoveredInt(1));
                } finally {
                    if (fwdCursor != null) {
                        fwdCursor.close();
                    }
                }
            }
        });
    }

    private static void assertBatchEquals(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws SqlException {
        final String actual = runSql(compiler, ctx, QueryEngine.BATCH, sql);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertBatchMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String batchSql,
            String legacySql
    ) throws SqlException {
        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, legacySql);
        final String actual = runSql(compiler, ctx, QueryEngine.BATCH, batchSql);
        if (batchSql.toUpperCase().contains("ORDER BY") || batchSql.toUpperCase().contains("LIMIT")) {
            TestUtils.assertEquals(batchSql, expected, actual);
        } else {
            TestUtils.assertEquals(batchSql, sortBody(expected), sortBody(actual));
        }
    }

    private static String buildInList(String prefix, int count) {
        final StringBuilder sb = new StringBuilder(count * 9);
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('\'').append(prefix).append(i).append('\'');
        }
        return sb.toString();
    }

    private static RecordCursorFactory compileInEngine(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            QueryEngine engine,
            String sql
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(engine);
        try {
            return compiler.compile(sql, ctx).getRecordCursorFactory();
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String explainBatch(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        return runSql(compiler, ctx, QueryEngine.BATCH, "EXPLAIN " + sql);
    }

    private static String runFactory(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    private static String runSql(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            QueryEngine engine,
            String sql
    ) throws SqlException {
        final QueryEngine prev = ctx.getQueryEngine();
        ctx.setQueryEngine(engine);
        try {
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, ctx, sql, sink);
            return sink.toString();
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String sortBody(String table) {
        final int nl = table.indexOf('\n');
        if (nl < 0 || nl + 1 >= table.length()) {
            return table;
        }
        final String header = table.substring(0, nl + 1);
        final String[] lines = table.substring(nl + 1).split("\n");
        Arrays.sort(lines);
        return header + String.join("\n", lines) + "\n";
    }
}
