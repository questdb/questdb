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

package io.questdb.test.griffin.fuzz;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Seeded large-scale fuzzer targeting execution regimes that small-table fuzz tests miss:
 * <ul>
 *     <li>tables of 50,000 to 200,000 rows (multi-morsel races and >32,768 runtime-filter sampling),</li>
 *     <li>wide VARCHAR keys with high group cardinality (buffer-ownership bugs across GROUP BY, DISTINCT, set ops, string_agg),</li>
 *     <li>small Parquet data pages (page-pruning and dictionary-filter bugs),</li>
 *     <li>tight {@code cairo.query.memory.limit.bytes} sweeps across the OOM boundary (frame-pinning and cleanup safety),</li>
 *     <li>subquery parity against both materialized-subquery and LEGACY oracles (shared-optimiser blind spots and mark joins).</li>
 * </ul>
 * Override {@code -Dquestdb.fuzz.s0=L -Dquestdb.fuzz.s1=L} to replay a seed and
 * {@code -Dquestdb.fuzz.queries=N} to scale query iterations locally.
 */
public class BatchLargeScaleFuzzTest extends AbstractCairoTest {
    private static final int DEFAULT_BUDGET = Integer.getInteger(FuzzConfig.QUERIES_PROP, 200);
    private static final int WORKER_COUNT = 4;

    @Test
    public void testLargeScaleMultiMorselAndRuntimeFilterParity() throws Exception {
        final Rnd rnd = seededRnd("testLargeScaleMultiMorselAndRuntimeFilterParity");
        final int factRows = 50_000 + rnd.nextInt(150_001);
        final int dimRows = 200 + rnd.nextInt(1_800);
        final int iterations = Math.max(8, Math.min(DEFAULT_BUDGET / 20, 40));
        LOG.info().$("large-scale fuzz [factRows=").$(factRows)
                .$(", dimRows=").$(dimRows)
                .$(", iterations=").$(iterations).I$();

        final TestWorkerPool pool = new TestWorkerPool("large-scale-fuzz", WORKER_COUNT, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE fact AS ("
                            + "SELECT x id, "
                            + "(x % 5_000)::INT k, "
                            + "(x % 37)::INT g, "
                            + "(x % 200)::STRING::SYMBOL sym, "
                            + "('wide_fact_payload_' || (x % 3_000) || '_' || (x % 17))::VARCHAR vc, "
                            + "(x * 0.25) d, "
                            + "timestamp_sequence('2024-01-01', 10_000_000) ts "
                            + "FROM long_sequence(" + factRows + ")"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "CREATE TABLE dim AS ("
                            + "SELECT x id, "
                            + "((x * 7) % 5_000)::INT k, "
                            + "((x * 3) % 200)::STRING::SYMBOL sym, "
                            + "(x % 11)::INT tag "
                            + "FROM long_sequence(" + dimRows + ")"
                            + ")",
                    context
            );
            engine.execute("ALTER TABLE fact CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'", context);

            for (int i = 0; i < iterations; i++) {
                final String readMode = rnd.nextBoolean() ? "mmap" : "io";
                final String parallel = rnd.nextInt(5) == 0 ? "parallel(1) " : "";
                final String rf = rnd.nextBoolean() ? "runtime_filter((d f)) " : "";
                final String hints = "/*+ " + parallel + rf + "read_mode(" + readMode + ") */ ";
                final int tagCut = 1 + rnd.nextInt(10);
                final int gMod = 1 + rnd.nextInt(36);
                final String sql = switch (i % 4) {
                    case 0 -> "SELECT " + hints + "f.g, count() c, sum(f.id) s FROM fact f JOIN dim d ON f.k = d.k "
                            + "WHERE d.tag < " + tagCut + " AND f.g <= " + gMod + " GROUP BY f.g ORDER BY f.g";
                    case 1 -> "SELECT " + hints + "d.tag, f.sym, count() c FROM fact f JOIN dim d ON f.sym = d.sym "
                            + "WHERE d.tag < " + tagCut + " AND f.id % 13 = 0 GROUP BY d.tag, f.sym ORDER BY d.tag, f.sym LIMIT 100";
                    case 2 -> "SELECT " + hints + "f.k, count() c FROM fact f JOIN dim d ON f.k = d.k "
                            + "WHERE f.id % 7 = 0 AND d.tag < " + tagCut + " GROUP BY f.k ORDER BY f.k LIMIT 200";
                    default ->
                            "SELECT " + hints + "count() c, min(f.id) mn, max(f.id) mx FROM fact f LEFT JOIN dim d ON f.k = d.k "
                                    + "WHERE f.g = " + (rnd.nextInt(37));
                };
                assertBatchMatchesLegacyWithRewind(engine, compiler, context, sql, "iter=" + i);
            }
        }, configuration, LOG));
    }

    @Test
    public void testWideVarcharHighCardinalityGroupOwnership() throws Exception {
        final Rnd rnd = seededRnd("testWideVarcharHighCardinalityGroupOwnership");
        final int rows = 50_000 + rnd.nextInt(50_001);
        final int cardinality = 5_000 + rnd.nextInt(20_000);
        final int padLen = 18 + rnd.nextInt(24);
        final String prefix = "a_longer_text_value_".repeat(1 + padLen / 20);
        LOG.info().$("wide-varchar fuzz [rows=").$(rows)
                .$(", cardinality=").$(cardinality)
                .$(", prefixLen=").$(prefix.length()).I$();

        final TestWorkerPool pool = new TestWorkerPool("wide-varchar-fuzz", WORKER_COUNT, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE big_vc AS ("
                            + "SELECT x id, "
                            + "(x % " + cardinality + ")::INT k, "
                            + "(x % 64)::INT grp, "
                            + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('" + prefix + "' || (x % " + cardinality + "))::VARCHAR END vc, "
                            + "(x * 0.5) d, "
                            + "timestamp_sequence('2024-01-01', 1_000_000) ts "
                            + "FROM long_sequence(" + rows + ")"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "CREATE TABLE big_vc_b AS ("
                            + "SELECT ('" + prefix + "' || ((x * 2) % " + cardinality + "))::VARCHAR vc "
                            + "FROM long_sequence(" + (cardinality / 2) + ")"
                            + ")",
                    context
            );

            final String[] queries = {
                    // C1 exact shape: DISTINCT over high-cardinality wide VARCHAR GROUP BY (parallel + serial)
                    "SELECT DISTINCT * FROM (SELECT vc, k, sum(id) s FROM big_vc GROUP BY vc, k) ORDER BY k, vc LIMIT 500",
                    "SELECT /*+ parallel(1) */ DISTINCT * FROM (SELECT vc, k, sum(id) s FROM big_vc GROUP BY vc, k) ORDER BY k, vc LIMIT 500",
                    // GROUP BY over SAMPLE BY with wide VARCHAR key
                    "SELECT ts, vc, count() c FROM (SELECT ts, vc, sum(d) s FROM big_vc WHERE id <= 25_000 SAMPLE BY 10m) GROUP BY ts, vc ORDER BY ts, vc LIMIT 500",
                    // DISTINCT over EXCEPT / INTERSECT of wide VARCHARs
                    "SELECT DISTINCT vc FROM (SELECT vc FROM big_vc WHERE id <= 20_000 EXCEPT SELECT vc FROM big_vc_b) ORDER BY vc LIMIT 500",
                    "SELECT DISTINCT vc FROM (SELECT vc FROM big_vc WHERE id <= 20_000 INTERSECT SELECT vc FROM big_vc_b) ORDER BY vc LIMIT 500",
                    // string_agg over wide VARCHARs
                    "SELECT grp, length(string_agg(vc, ',')) len, count(vc) cnt FROM big_vc WHERE id <= 15_000 GROUP BY grp ORDER BY grp",
                    // HAVING over high-cardinality wide VARCHAR GROUP BY
                    "SELECT vc, count() c FROM big_vc GROUP BY vc HAVING count() > 2 ORDER BY vc LIMIT 500"
            };
            for (int i = 0; i < queries.length; i++) {
                assertBatchMatchesLegacyWithRewind(engine, compiler, context, queries[i], "wide-vc#" + i);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSmallParquetDataPagesPruningAndReadParity() throws Exception {
        final Rnd rnd = seededRnd("testSmallParquetDataPagesPruningAndReadParity");
        final int pageBytes = 4_096 * (1 + rnd.nextInt(4));
        final int rowGroupRows = 4_096 * (1 + rnd.nextInt(3));
        final int rows = 50_000 + rnd.nextInt(30_001);
        final int iterations = Math.max(8, Math.min(DEFAULT_BUDGET / 20, 32));
        LOG.info().$("small-parquet-pages fuzz [rows=").$(rows)
                .$(", pageBytes=").$(pageBytes)
                .$(", rowGroupRows=").$(rowGroupRows)
                .$(", iterations=").$(iterations).I$();

        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, pageBytes);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, rowGroupRows);
        final TestWorkerPool pool = new TestWorkerPool("small-pages-fuzz", WORKER_COUNT, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> {
            try {
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute(
                            "CREATE TABLE pq_small AS ("
                                    + "SELECT x id, "
                                    + "CASE WHEN x % 73 = 0 THEN NULL ELSE (x % 400)::INT END k, "
                                    + "CASE WHEN x % 59 = 0 THEN NULL ELSE ('sym_' || (x % 150))::SYMBOL END sym, "
                                    + "CASE WHEN x % 61 = 0 THEN NULL ELSE ('vc_page_test_' || (x % 300))::VARCHAR END vc, "
                                    + "(x % 1_000)::DOUBLE d, "
                                    + "timestamp_sequence('2024-01-01', 5_000_000) ts "
                                    + "FROM long_sequence(" + rows + ")"
                                    + ") TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute("ALTER TABLE pq_small CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                    engine.execute(
                            "CREATE TABLE pq_dim AS ("
                                    + "SELECT (x * 5 % 400)::INT k, ('sym_' || (x * 3 % 150))::SYMBOL sym, (x % 7)::INT tag "
                                    + "FROM long_sequence(120)"
                                    + ")",
                            context
                    );

                    for (int i = 0; i < iterations; i++) {
                        final String mode = rnd.nextBoolean() ? "mmap" : "io";
                        final String rf = rnd.nextBoolean() ? "runtime_filter((d f)) " : "";
                        final String hint = "/*+ " + rf + "read_mode(" + mode + ") */ ";
                        final int lo = rnd.nextInt(200);
                        final int hi = lo + 20 + rnd.nextInt(150);
                        final String symPick = "'sym_" + rnd.nextInt(150) + "'";
                        final String sql = switch (i % 5) {
                            // H3 shape: SYMBOL join key with runtime filter over small Parquet data pages
                            case 0 ->
                                    "SELECT " + hint + "f.sym, count() c, sum(f.id) s FROM pq_small f JOIN pq_dim d ON f.sym = d.sym "
                                            + "WHERE d.tag < " + (1 + rnd.nextInt(6)) + " GROUP BY f.sym ORDER BY f.sym";
                            // INT join key with NULLs + runtime filter
                            case 1 ->
                                    "SELECT " + hint + "count() c, sum(f.id) s FROM pq_small f JOIN pq_dim d ON f.k = d.k "
                                            + "WHERE d.tag = " + rnd.nextInt(7);
                            // Range + dictionary filter over small pages
                            case 2 -> "SELECT " + hint + "sym, count() c, min(d) mn, max(d) mx FROM pq_small "
                                    + "WHERE k BETWEEN " + lo + " AND " + hi + " GROUP BY sym ORDER BY sym";
                            // Point SYMBOL filter + VARCHAR projection
                            case 3 ->
                                    "SELECT " + hint + "id, sym, vc FROM pq_small WHERE sym = " + symPick + " ORDER BY id LIMIT 200";
                            default ->
                                    "SELECT " + hint + "count() c, count(sym) cs, count(vc) cv FROM pq_small WHERE d >= " + lo + " AND d <= " + hi;
                        };
                        assertBatchMatchesLegacyWithRewind(engine, compiler, context, sql, "pq-small#" + i);
                    }
                }, configuration, LOG);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1024 * 1024);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            }
        });
    }

    @Test
    public void testMemoryLimitOomBoundarySweep() throws Exception {
        final Rnd rnd = seededRnd("testMemoryLimitOomBoundarySweep");
        final int rows = 50_000 + rnd.nextInt(20_001);
        LOG.info().$("oom-boundary fuzz [rows=").$(rows).I$();

        final TestWorkerPool pool = new TestWorkerPool("oom-sweep-fuzz", WORKER_COUNT, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE om_a AS ("
                            + "SELECT x id, (x % 4_000)::INT k, ('payload_om_a_' || (x % 3_000))::VARCHAR vc, "
                            + "(x * 1.5) d, timestamp_sequence('2024-01-01', 2_000_000) ts "
                            + "FROM long_sequence(" + rows + ")"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "CREATE TABLE om_b AS ("
                            + "SELECT x id, (x % 4_000)::INT k, ('payload_om_b_' || (x % 3_000))::VARCHAR vc, "
                            + "(x * 2.5) d, timestamp_sequence('2024-01-01T00:00:01', 2_000_000) ts "
                            + "FROM long_sequence(" + rows + ")"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute("ALTER TABLE om_a CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
            engine.execute("ALTER TABLE om_b CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

            final String[] queries = {
                    // C2 exact shape: ordered UNION ALL over multi-10k Parquet tables
                    "SELECT id, k, vc, ts FROM om_a UNION ALL SELECT id, k, vc, ts FROM om_b ORDER BY ts",
                    // High-cardinality GROUP BY over Parquet
                    "SELECT count() c, max(s) mx FROM (SELECT vc, sum(d) s FROM om_a GROUP BY vc)",
                    // Parallel hash join over Parquet
                    "SELECT count() c, sum(a.id) s FROM om_a a JOIN (SELECT k, max(d) md FROM om_b GROUP BY k) b ON a.k = b.k",
                    // Sort below LIMIT over Parquet UNION ALL (ts DESC breaks cross-table ties deterministically)
                    "SELECT id, k, vc, ts FROM om_a UNION ALL SELECT id, k, vc, ts FROM om_b ORDER BY k DESC, id DESC, ts DESC LIMIT 5000"
            };
            final String[] expected = new String[queries.length];
            for (int i = 0; i < queries.length; i++) {
                expected[i] = runDigest(engine, compiler, context, QueryEngine.LEGACY, queries[i]);
            }

            final long[] baseLimits = {
                    16L << 10,
                    64L << 10,
                    128L << 10,
                    512L << 10,
                    1L << 20,
                    2L << 20,
                    4L << 20,
                    5L << 20,
                    6L << 20,
                    8L << 20,
                    32L << 20
            };
            final long[] sweepLimits = new long[baseLimits.length + 3];
            System.arraycopy(baseLimits, 0, sweepLimits, 0, baseLimits.length);
            for (int r = 0; r < 3; r++) {
                sweepLimits[baseLimits.length + r] = (512L << 10) + (rnd.nextLong(7L << 20));
            }

            for (int q = 0; q < queries.length; q++) {
                int succeeded = 0;
                int oomHit = 0;
                for (long limitBytes : sweepLimits) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                    try {
                        final String actual = runDigest(engine, compiler, context, QueryEngine.BATCH, queries[q]);
                        TestUtils.assertEquals("query#" + q + " limit=" + limitBytes, expected[q], actual);
                        succeeded++;
                    } catch (CairoException e) {
                        Assert.assertTrue(
                                "Expected OOM CairoException at limit=" + limitBytes + " for query#" + q + ", got: " + e.getMessage(),
                                e.isOutOfMemory() || Chars.contains(e.getFlyweightMessage(), "memory limit")
                        );
                        oomHit++;
                    } finally {
                        Assert.assertNull("memory tracker leaked after query#" + q, context.getMemoryTracker());
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }
                LOG.info().$("oom-boundary query#").$(q)
                        .$(" [succeeded=").$(succeeded)
                        .$(", oomHit=").$(oomHit).I$();
                Assert.assertTrue("Expected at least one generous limit to succeed for query#" + q, succeeded > 0);
                Assert.assertTrue("Expected at least one tight limit to hit OOM for query#" + q, oomHit > 0);
                // Verify zero lingering corruption after OOM sweep
                final String afterSweep = runDigest(engine, compiler, context, QueryEngine.BATCH, queries[q]);
                TestUtils.assertEquals("post-sweep recovery query#" + q, expected[q], afterSweep);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSubqueryParityAgainstMaterializedAndLegacyOracle() throws Exception {
        final Rnd rnd = seededRnd("testSubqueryParityAgainstMaterializedAndLegacyOracle");
        final int outerRows = 2_000 + rnd.nextInt(4_000);
        final int innerRows = 300 + rnd.nextInt(700);
        final int iterations = Math.max(10, Math.min(DEFAULT_BUDGET / 15, 40));
        LOG.info().$("subquery-oracle fuzz [outerRows=").$(outerRows)
                .$(", innerRows=").$(innerRows)
                .$(", iterations=").$(iterations).I$();

        final TestWorkerPool pool = new TestWorkerPool("subquery-oracle-fuzz", WORKER_COUNT, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE sq_outer AS ("
                            + "SELECT x id, "
                            + "CASE WHEN x % 41 = 0 THEN NULL ELSE (x % 200)::INT END k, "
                            + "(x % 13)::INT g, "
                            + "CASE WHEN x % 37 = 0 THEN NULL ELSE ('s_' || (x % 80))::SYMBOL END sym, "
                            + "CASE WHEN x % 43 = 0 THEN NULL ELSE ('v_' || (x % 100))::VARCHAR END vc, "
                            + "timestamp_sequence('2024-01-01', 60_000_000) ts "
                            + "FROM long_sequence(" + outerRows + ")"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "CREATE TABLE sq_inner AS ("
                            + "SELECT x id, "
                            + "CASE WHEN x % 29 = 0 THEN NULL ELSE ((x * 3) % 200)::INT END k, "
                            + "(x % 13)::INT g, "
                            + "CASE WHEN x % 23 = 0 THEN NULL ELSE ('s_' || ((x * 2) % 80))::SYMBOL END sym, "
                            + "CASE WHEN x % 31 = 0 THEN NULL ELSE ('v_' || ((x * 2) % 100))::VARCHAR END vc, "
                            + "(x % 100)::INT score "
                            + "FROM long_sequence(" + innerRows + ")"
                            + ")",
                    context
            );
            engine.execute(
                    "CREATE TABLE sq_inner2 AS ("
                            + "SELECT ((x * 5) % 200)::INT k, (x % 13)::INT g "
                            + "FROM long_sequence(" + (innerRows / 2) + ")"
                            + ")",
                    context
            );

            for (int i = 0; i < iterations; i++) {
                final int scoreCut = 10 + rnd.nextInt(80);
                final int gPick = rnd.nextInt(13);
                final String matTable = "tmp_mat_" + i;
                try {
                    switch (i % 5) {
                        case 0 -> {
                            // Materialized oracle vs BATCH mark join: k IN (subquery) below OR
                            engine.execute("CREATE TABLE " + matTable + " AS (SELECT DISTINCT k, 1 m FROM sq_inner WHERE score > " + scoreCut + ")", context);
                            final String oracleSql = "SELECT o.id FROM sq_outer o LEFT JOIN " + matTable + " d ON o.k = d.k "
                                    + "WHERE o.g = " + gPick + " OR d.m IS NOT NULL ORDER BY o.id";
                            final String actualSql = "SELECT id FROM sq_outer WHERE g = " + gPick
                                    + " OR k IN (SELECT k FROM sq_inner WHERE score > " + scoreCut + ") ORDER BY id";
                            assertOracleParity(engine, compiler, context, oracleSql, actualSql, "in-or#" + i);
                        }
                        case 1 -> {
                            // Materialized oracle vs BATCH mark join: EXISTS below OR (TPC-DS q10/q35 shape)
                            engine.execute("CREATE TABLE " + matTable + " AS (SELECT DISTINCT k, 1 m FROM sq_inner WHERE score < " + scoreCut + ")", context);
                            final String matTable2 = matTable + "_b";
                            try {
                                engine.execute("CREATE TABLE " + matTable2 + " AS (SELECT DISTINCT k, 1 m FROM sq_inner2 WHERE g = " + gPick + ")", context);
                                final String oracleSql = "SELECT o.id FROM sq_outer o LEFT JOIN " + matTable + " d ON o.k = d.k "
                                        + "LEFT JOIN " + matTable2 + " e ON o.k = e.k "
                                        + "WHERE d.m IS NOT NULL OR e.m IS NOT NULL ORDER BY o.id";
                                final String actualSql = "SELECT id FROM sq_outer o "
                                        + "WHERE EXISTS (SELECT 1 FROM sq_inner i WHERE i.k = o.k AND i.score < " + scoreCut + ") "
                                        + "OR EXISTS (SELECT 1 FROM sq_inner2 j WHERE j.k = o.k AND j.g = " + gPick + ") ORDER BY id";
                                assertOracleParity(engine, compiler, context, oracleSql, actualSql, "exists-or-exists#" + i);
                            } finally {
                                engine.execute("DROP TABLE IF EXISTS " + matTable2, context);
                            }
                        }
                        case 2 -> {
                            // Materialized oracle vs BATCH: correlated NOT EXISTS below OR
                            engine.execute("CREATE TABLE " + matTable + " AS (SELECT DISTINCT k, g, 1 m FROM sq_inner WHERE score >= " + scoreCut + ")", context);
                            final String oracleSql = "SELECT o.id FROM sq_outer o LEFT JOIN " + matTable + " d ON o.k = d.k AND o.g = d.g "
                                    + "WHERE o.g = " + gPick + " OR d.m IS NULL ORDER BY o.id";
                            final String actualSql = "SELECT id FROM sq_outer o WHERE o.g = " + gPick
                                    + " OR NOT EXISTS (SELECT 1 FROM sq_inner i WHERE i.k = o.k AND i.g = o.g AND i.score >= " + scoreCut + ") ORDER BY id";
                            assertOracleParity(engine, compiler, context, oracleSql, actualSql, "not-exists-or#" + i);
                        }
                        case 3 -> {
                            // Materialized derived-table oracle + LEGACY parity: GROUP BY subquery with outer filter
                            engine.execute("CREATE TABLE " + matTable + " AS (SELECT k, count() cnt, sum(score) sc FROM sq_inner GROUP BY k)", context);
                            final String oracleSql = "SELECT o.g, count() c, sum(d.sc) s FROM sq_outer o JOIN " + matTable + " d ON o.k = d.k "
                                    + "WHERE d.cnt > 1 AND o.g <= " + gPick + " GROUP BY o.g ORDER BY o.g";
                            final String actualSql = "SELECT o.g, count() c, sum(d.sc) s FROM sq_outer o "
                                    + "JOIN (SELECT k, count() cnt, sum(score) sc FROM sq_inner GROUP BY k) d ON o.k = d.k "
                                    + "WHERE d.cnt > 1 AND o.g <= " + gPick + " GROUP BY o.g ORDER BY o.g";
                            assertOracleParity(engine, compiler, context, oracleSql, actualSql, "derived-join#" + i);
                            assertBatchMatchesLegacyWithRewind(engine, compiler, context, actualSql, "derived-join-legacy#" + i);
                        }
                        default -> {
                            // Scalar subquery parity: materialized max + LEGACY parity
                            final String scalarSql = "SELECT count() c, sum(id) s FROM sq_outer "
                                    + "WHERE k >= (SELECT max(k) FROM sq_inner WHERE score < " + scoreCut + ") OR g = " + gPick;
                            assertBatchMatchesLegacyWithRewind(engine, compiler, context, scalarSql, "scalar-or#" + i);
                        }
                    }
                } finally {
                    engine.execute("DROP TABLE IF EXISTS " + matTable, context);
                }
            }
        }, configuration, LOG));
    }

    private static void assertBatchMatchesLegacyWithRewind(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String label
    ) throws Exception {
        final String expected = runRows(engine, compiler, context, QueryEngine.LEGACY, sql);
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = engine.select(compiler, sql, context)) {
            final StringSink pass1 = new StringSink();
            final StringSink pass2 = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(factory.getMetadata(), pass1);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), pass1);
                }
                cursor.toTop();
                CursorPrinter.println(factory.getMetadata(), pass2);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), pass2);
                }
            }
            TestUtils.assertEquals(label + " pass1 vs LEGACY: " + sql, expected, pass1.toString());
            TestUtils.assertEquals(label + " pass2 (toTop) vs LEGACY: " + sql, expected, pass2.toString());
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertOracleParity(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String oracleSql,
            String actualSql,
            String label
    ) throws Exception {
        final String expected = runRows(engine, compiler, context, QueryEngine.LEGACY, oracleSql);
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = engine.select(compiler, actualSql, context)) {
            final StringSink pass1 = new StringSink();
            final StringSink pass2 = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(factory.getMetadata(), pass1);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), pass1);
                }
                cursor.toTop();
                CursorPrinter.println(factory.getMetadata(), pass2);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), pass2);
                }
            }
            TestUtils.assertEquals(label + " pass1\noracle: " + oracleSql + "\nactual: " + actualSql, expected, pass1.toString());
            TestUtils.assertEquals(label + " pass2 (toTop)\noracle: " + oracleSql + "\nactual: " + actualSql, expected, pass2.toString());
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String runDigest(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine queryEngine,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (
                RecordCursorFactory factory = engine.select(compiler, sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink row = new StringSink();
            CursorPrinter.println(factory.getMetadata(), row);
            long hash = 1125899906842597L;
            hash = mixHash(hash, row);
            long count = 0;
            while (cursor.hasNext()) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row);
                hash = mixHash(hash, row);
                count++;
            }
            return count + ":" + hash;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static long mixHash(long hash, CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            hash = (hash * 31L) ^ text.charAt(i);
        }
        return hash;
    }

    private static String runRows(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine queryEngine,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (
                RecordCursorFactory factory = engine.select(compiler, sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static Rnd seededRnd(String testName) {
        final String s0Prop = System.getProperty("questdb.fuzz.s0");
        final String s1Prop = System.getProperty("questdb.fuzz.s1");
        final Rnd rnd;
        if (s0Prop != null && s1Prop != null) {
            rnd = new Rnd(Long.parseLong(s0Prop), Long.parseLong(s1Prop));
        } else {
            rnd = TestUtils.generateRandom(LOG);
        }
        LOG.info().$(testName).$(" random seeds [s0=").$(rnd.getSeed0()).$(", s1=").$(rnd.getSeed1()).I$();
        return rnd;
    }
}
