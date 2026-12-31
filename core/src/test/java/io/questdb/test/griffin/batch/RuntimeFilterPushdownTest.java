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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * End-to-end correctness and plan-shape tests for dynamic runtime filter pushdown across all pass-through operators,
 * hard barriers (Level 4 {@code Dynamic Filter}), star and snowflake joins, composite keys, {@code BuildSide.SMALLER}
 * both directions, {@code NULL} matching, all supported column types, default-OFF zero impact, and {@code LEGACY}
 * parity under both parallel (4 workers) and single-thread ({@code parallel(1)}) execution with {@code toTop()}
 * re-read checks.
 */
public class RuntimeFilterPushdownTest extends AbstractCairoTest {

    @Test
    public void testAllColumnTypesNullsAndSpecialValues() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final String[][] typeCases = {
                    {"BYTE", "((x % 60) - 30)::BYTE", "((x % 5) - 2)::BYTE"},
                    {"SHORT", "((x % 500) - 250)::SHORT", "((x % 7) - 3)::SHORT"},
                    {"INT", "CASE WHEN x % 17 = 0 THEN NULL WHEN x % 19 = 0 THEN -2_147_483_647 ELSE (x % 500)::INT END",
                            "CASE WHEN x = 1 THEN -2_147_483_647 WHEN x = 2 THEN NULL ELSE (x * 7 % 500)::INT END"},
                    {"LONG", "CASE WHEN x % 17 = 0 THEN NULL WHEN x % 19 = 0 THEN 9_223_372_036_854_775_807 ELSE (x % 500)::LONG END",
                            "CASE WHEN x = 1 THEN 9_223_372_036_854_775_807 WHEN x = 2 THEN NULL ELSE (x * 11 % 500)::LONG END"},
                    {"DATE", "CASE WHEN x % 13 = 0 THEN NULL ELSE ((x % 200 - 100) * 86_400_000L)::DATE END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x * 5 % 200 - 100) * 86_400_000L)::DATE END"},
                    {"TIMESTAMP", "CASE WHEN x % 13 = 0 THEN NULL ELSE ((x % 200 - 100) * 86_400_000_000L)::TIMESTAMP END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x * 5 % 200 - 100) * 86_400_000_000L)::TIMESTAMP END"},
                    {"TIMESTAMP_NS", "CASE WHEN x % 13 = 0 THEN NULL ELSE ((x % 200 - 100) * 86_400_000_000_000L + (x % 3))::TIMESTAMP_NS END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x * 5 % 200 - 100) * 86_400_000_000_000L)::TIMESTAMP_NS END"},
                    {"IPv4", "CASE WHEN x % 11 = 0 THEN NULL WHEN x % 23 = 0 THEN '255.255.255.255'::IPv4 WHEN x % 29 = 0 THEN '0.0.0.1'::IPv4 ELSE ('10.0.' || ((x / 50) % 4) || '.' || (x % 50 + 1))::IPv4 END",
                            "CASE WHEN x = 1 THEN '255.255.255.255'::IPv4 WHEN x = 2 THEN '0.0.0.1'::IPv4 WHEN x = 3 THEN NULL ELSE ('10.0.0.' || (x % 10 + 1))::IPv4 END"},
                    {"CHAR", "CASE WHEN x % 11 = 0 THEN NULL ELSE substring('ABCDEFGHIJKLMNOPQRSTUVWXYZ', ((x % 26) + 1)::INT, 1)::CHAR END",
                            "CASE WHEN x = 1 THEN NULL ELSE substring('ABCDEFGHIJKLMNOPQRSTUVWXYZ', ((x % 5) + 1)::INT, 1)::CHAR END"},
                    {"FLOAT", "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 17 = 0 THEN -0.0::FLOAT WHEN x % 19 = 0 THEN 0.0::FLOAT WHEN x % 23 = 0 THEN (1.0 / 0.0)::FLOAT WHEN x % 29 = 0 THEN (-1.0 / 0.0)::FLOAT ELSE ((x % 200) * 0.25)::FLOAT END",
                            "CASE WHEN x = 1 THEN 0.0::FLOAT WHEN x = 2 THEN (1.0 / 0.0)::FLOAT WHEN x = 3 THEN (-1.0 / 0.0)::FLOAT WHEN x = 4 THEN NULL ELSE ((x * 3 % 200) * 0.25)::FLOAT END"},
                    {"DOUBLE", "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 17 = 0 THEN -0.0 WHEN x % 19 = 0 THEN 0.0 WHEN x % 23 = 0 THEN (1.0 / 0.0) WHEN x % 29 = 0 THEN (-1.0 / 0.0) ELSE ((x % 200) * 0.125) END",
                            "CASE WHEN x = 1 THEN -0.0 WHEN x = 2 THEN (1.0 / 0.0) WHEN x = 3 THEN (-1.0 / 0.0) WHEN x = 4 THEN NULL ELSE ((x * 3 % 200) * 0.125) END"},
                    {"DECIMAL(2, 1)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 19 - 9) * 0.5)::DECIMAL(2, 1) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 5 - 2) * 0.5)::DECIMAL(2, 1) END"},
                    {"DECIMAL(4, 2)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 50 - 25) * 0.25)::DECIMAL(4, 2) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 7 - 3) * 0.25)::DECIMAL(4, 2) END"},
                    {"DECIMAL(9, 3)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 200 - 100) * 0.125)::DECIMAL(9, 3) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 10 - 5) * 0.125)::DECIMAL(9, 3) END"},
                    {"DECIMAL(18, 4)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 200 - 100) * 1.0001)::DECIMAL(18, 4) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 10 - 5) * 1.0001)::DECIMAL(18, 4) END"},
                    {"DECIMAL(38, 5)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 200 - 100) * 100.00001)::DECIMAL(38, 5) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 10 - 5) * 100.00001)::DECIMAL(38, 5) END"},
                    {"DECIMAL(76, 6)", "CASE WHEN x % 11 = 0 THEN NULL ELSE ((x % 200 - 100) * 1000.000001)::DECIMAL(76, 6) END",
                            "CASE WHEN x = 1 THEN NULL ELSE ((x % 10 - 5) * 1000.000001)::DECIMAL(76, 6) END"},
                    {"UUID", "CASE WHEN x % 11 = 0 THEN NULL ELSE to_uuid(x % 200, 42) END",
                            "CASE WHEN x = 1 THEN NULL ELSE to_uuid(x * 7 % 200, 42) END"},
                    {"LONG256", "CASE WHEN x % 11 = 0 THEN NULL ELSE to_long256(x % 200, 1, 2, 3) END",
                            "CASE WHEN x = 1 THEN NULL ELSE to_long256(x * 7 % 200, 1, 2, 3) END"},
                    {"GEOHASH(5b)", "CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 30)::GEOHASH(5b) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 5)::GEOHASH(5b) END"},
                    {"GEOHASH(3c)", "CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 200)::GEOHASH(3c) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 10)::GEOHASH(3c) END"},
                    {"GEOHASH(6c)", "CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 200)::GEOHASH(6c) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 10)::GEOHASH(6c) END"},
                    {"GEOHASH(12c)", "CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 200)::GEOHASH(12c) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 10)::GEOHASH(12c) END"},
                    {"VARCHAR", "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 17 = 0 THEN '' WHEN x % 19 = 0 THEN 'caf\u00e9_' || (x % 5) WHEN x % 23 = 0 THEN 'mus_\uD834\uDD1E_' || (x % 5) WHEN x % 29 = 0 THEN 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_' || (x % 10) ELSE 'val_' || (x % 200) END::VARCHAR",
                            "CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN '' WHEN x = 3 THEN 'caf\u00e9_1' WHEN x = 4 THEN 'mus_\uD834\uDD1E_2' WHEN x = 5 THEN 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_3' ELSE 'val_' || (x * 5 % 200) END::VARCHAR"},
                    {"STRING", "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 17 = 0 THEN '' WHEN x % 19 = 0 THEN 'caf\u00e9_' || (x % 5) WHEN x % 23 = 0 THEN 'mus_\uD834\uDD1E_' || (x % 5) WHEN x % 29 = 0 THEN 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_' || (x % 10) ELSE 'val_' || (x % 200) END::STRING",
                            "CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN '' WHEN x = 3 THEN 'caf\u00e9_1' WHEN x = 4 THEN 'mus_\uD834\uDD1E_2' WHEN x = 5 THEN 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_3' ELSE 'val_' || (x * 5 % 200) END::STRING"},
                    {"SYMBOL", "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 17 = 0 THEN '' ELSE ('sym_' || ((x + 37) % 200)) END::SYMBOL",
                            "CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN '' ELSE ('sym_' || (x * 5 % 200)) END::SYMBOL"},
            };

            for (int i = 0; i < typeCases.length; i++) {
                final String fact = "rf_tf_" + i;
                final String dim = "rf_td_" + i;
                engine.execute("CREATE TABLE " + fact + " AS (SELECT x id, (" + typeCases[i][1] + ") k FROM long_sequence(1_200))", context);
                engine.execute("CREATE TABLE " + dim + " AS (SELECT x did, (" + typeCases[i][2] + ") k FROM long_sequence(15))", context);

                final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM " + fact + " f JOIN " + dim + " d ON f.k = d.k";
                final String ref = "SELECT f.id, d.did FROM " + fact + " f JOIN " + dim + " d ON f.k = d.k";
                assertRows(sql, ref, compiler, context);
            }

            // Cross-precision TIMESTAMP <-> TIMESTAMP_NS (including sub-microsecond ns rows that must NOT match)
            engine.execute(
                    """
                            CREATE TABLE rf_ts_us AS (
                                SELECT x id, (1_700_000_000_000_000L + (x % 50) * 1_000_000L)::TIMESTAMP ts_us
                                FROM long_sequence(1_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_ts_ns AS (
                                SELECT x id, (1_700_000_000_000_000_000L + (x % 50) * 1_000_000_000L + (x % 2) * 500L)::TIMESTAMP_NS ts_ns
                                FROM long_sequence(1_000)
                            )""",
                    context
            );
            assertRows(
                    "SELECT /*+ leading(n u) runtime_filter */ n.id, u.id uid FROM rf_ts_ns n JOIN (SELECT * FROM rf_ts_us WHERE id <= 10) u ON n.ts_ns = u.ts_us",
                    "SELECT n.id, u.id uid FROM rf_ts_ns n JOIN (SELECT * FROM rf_ts_us WHERE id <= 10) u ON n.ts_ns = u.ts_us",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(u n) runtime_filter */ u.id, n.id nid FROM rf_ts_us u JOIN (SELECT * FROM rf_ts_ns WHERE id <= 10) n ON u.ts_us = n.ts_ns",
                    "SELECT u.id, n.id nid FROM rf_ts_us u JOIN (SELECT * FROM rf_ts_ns WHERE id <= 10) n ON u.ts_us = n.ts_ns",
                    compiler,
                    context
            );

            // Cross-type text joins: SYMBOL <-> VARCHAR and STRING <-> VARCHAR
            engine.execute("CREATE TABLE rf_sym_t AS (SELECT x id, CASE WHEN x % 9 = 0 THEN NULL ELSE ('k_' || (x % 100)) END::SYMBOL k FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE rf_vc_t AS (SELECT x did, CASE WHEN x = 1 THEN NULL ELSE ('k_' || (x * 7 % 100)) END::VARCHAR k FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE rf_str_t AS (SELECT x sid, CASE WHEN x % 9 = 0 THEN NULL ELSE ('k_' || (x % 100)) END::STRING k FROM long_sequence(1_000))", context);
            assertRows(
                    "SELECT /*+ leading(s v) runtime_filter */ s.id, v.did FROM rf_sym_t s JOIN rf_vc_t v ON s.k = v.k",
                    "SELECT s.id, v.did FROM rf_sym_t s JOIN rf_vc_t v ON s.k = v.k",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(s v) runtime_filter */ s.sid, v.did FROM rf_str_t s JOIN rf_vc_t v ON s.k = v.k",
                    "SELECT s.sid, v.did FROM rf_str_t s JOIN rf_vc_t v ON s.k = v.k",
                    compiler,
                    context
            );

            // Exact dense bitset boundary for few keys: range <= 65_536 (exact bitset) vs range > 65_536
            // (Bloom filter). Many keys get the bitset for a larger range: here one key in 50 places.
            engine.execute("CREATE TABLE rf_bound_f AS (SELECT x id, (x * 13 % 100_000)::LONG k FROM long_sequence(2_000))", context);
            engine.execute("CREATE TABLE rf_bound_dense AS (SELECT x did, CASE WHEN x = 1 THEN 10L ELSE 65_500L END k FROM long_sequence(2))", context);
            engine.execute("CREATE TABLE rf_bound_bloom AS (SELECT x did, CASE WHEN x = 1 THEN 10L ELSE 80_000L END k FROM long_sequence(2))", context);

            final String denseSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_bound_f f JOIN rf_bound_dense d ON f.k = d.k";
            assertRows(denseSql, "SELECT f.id, d.did FROM rf_bound_f f JOIN rf_bound_dense d ON f.k = d.k", compiler, context);
            final String denseAnalyze = explain("EXPLAIN ANALYZE " + denseSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(denseAnalyze, "exact bitset");

            engine.execute("CREATE TABLE rf_bound_f_many AS (SELECT x id, (x * 13 % 500_000)::LONG k FROM long_sequence(15_000))", context);
            engine.execute("CREATE TABLE rf_bound_many AS (SELECT x did, x * 50 k FROM long_sequence(10_000))", context);
            final String manySql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_bound_f_many f JOIN rf_bound_many d ON f.k = d.k";
            assertRows(manySql, "SELECT f.id, d.did FROM rf_bound_f_many f JOIN rf_bound_many d ON f.k = d.k", compiler, context);
            final String manyAnalyze = explain("EXPLAIN ANALYZE " + manySql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(manyAnalyze, "10000 keys (exact bitset ");

            final String bloomSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_bound_f f JOIN rf_bound_bloom d ON f.k = d.k";
            assertRows(bloomSql, "SELECT f.id, d.did FROM rf_bound_f f JOIN rf_bound_bloom d ON f.k = d.k", compiler, context);
            final String bloomAnalyze = explain("EXPLAIN ANALYZE " + bloomSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(bloomAnalyze, "bloom ");
        });
    }

    @Test
    public void testAllHardBarriersLevel4AndSafeNonPushdown() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createFactDimTables(engine, context);

            // 1. LEFT JOIN / FULL JOIN null-extended side must NOT drop unmatched rows
            for (String sql : new String[]{
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM fact f LEFT JOIN dim d ON f.k = d.k",
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM fact f FULL JOIN dim d ON f.k = d.k",
            }) {
                assertRows(sql, stripRfHint(sql), compiler, context);
            }

            // 2. LIMIT / OFFSET barrier -> Level 4 Dynamic Filter node above Limit
            final String limitSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                    + " FROM (SELECT id, k FROM fact ORDER BY id LIMIT 50, 450) p"
                    + " JOIN dim d ON p.k = d.k";
            assertRows(limitSql, stripRfHint(limitSql), compiler, context);
            final String limitPlan = explain("EXPLAIN " + limitSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(limitPlan, "Dynamic Filter");
            final String limitAnalyze = explain("EXPLAIN ANALYZE " + limitSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(limitAnalyze, "dynamic filter stats:");
            TestUtils.assertContains(limitAnalyze, "kept ");

            // 3. SAMPLE BY barrier -> Level 4 Dynamic Filter above Sample By
            final String sampleSql = "SELECT /*+ leading(s d) runtime_filter */ s.ts, s.k, s.cnt, d.did"
                    + " FROM (SELECT ts, k, count() cnt FROM fact SAMPLE BY 1h) s"
                    + " JOIN dim d ON s.k = d.k";
            assertRows(sampleSql, stripRfHint(sampleSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + sampleSql, QueryEngine.BATCH, compiler, context), "Dynamic Filter");

            // 4. Non-partitioned Window -> Level 4 Dynamic Filter above Window
            final String windowSql = "SELECT /*+ leading(w d) runtime_filter */ w.id, w.rn, d.did"
                    + " FROM (SELECT id, k, row_number() OVER (ORDER BY id) rn FROM fact) w"
                    + " JOIN dim d ON w.k = d.k";
            assertRows(windowSql, stripRfHint(windowSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + windowSql, QueryEngine.BATCH, compiler, context), "Dynamic Filter");

            // 5. Non-key LatestBy -> Level 4 Dynamic Filter above Latest By
            final String latestSql = "SELECT /*+ leading(l d) runtime_filter */ l.id, l.sym, d.did"
                    + " FROM (SELECT id, k, sym, ts FROM fact LATEST ON ts PARTITION BY sym) l"
                    + " JOIN dim d ON l.k = d.k";
            assertRows(latestSql, stripRfHint(latestSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + latestSql, QueryEngine.BATCH, compiler, context), "Dynamic Filter");

            // 6. ROLLUP / CUBE barrier -> Level 4 Dynamic Filter above Group By
            final String rollupSql = "SELECT /*+ leading(g d) runtime_filter */ g.k, g.g, g.c, d.did"
                    + " FROM (SELECT k, g, count() c FROM fact GROUP BY ROLLUP(k, g)) g"
                    + " JOIN dim d ON g.k = d.k";
            assertRows(rollupSql, stripRfHint(rollupSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + rollupSql, QueryEngine.BATCH, compiler, context), "Dynamic Filter");

            // 7. SharedReadPlan CTE and self-join on CTE (no deadlock; shared producer untouched; per-reader Level 4)
            final String cteSql = "WITH c AS (SELECT id, k, v FROM fact WHERE v > 10)"
                    + " SELECT /*+ runtime_filter */ a.id, d.did, b.cnt"
                    + " FROM c a JOIN dim d ON a.k = d.k"
                    + " JOIN (SELECT k, count() cnt FROM c GROUP BY k) b ON a.k = b.k";
            assertRows(cteSql, stripRfHint(cteSql), compiler, context);

            // 8. Fallible expression (1 / x) barrier: must NOT divide by zero on filtered-out rows
            engine.execute("CREATE TABLE rf_fallible AS (SELECT x id, (x % 50)::INT k, (CASE WHEN x % 5 = 0 THEN 0 ELSE x END)::INT d FROM long_sequence(500))", context);
            final String fallibleSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, p.q, d.did"
                    + " FROM (SELECT id, k, 100 / d q FROM rf_fallible WHERE d <> 0) p"
                    + " JOIN dim d ON p.k = d.k";
            assertRows(fallibleSql, stripRfHint(fallibleSql), compiler, context);

            // 9. Observed expression (rnd_int()): safe execution without crash
            final String observedSql = "SELECT /*+ leading(p d) runtime_filter */ count()"
                    + " FROM (SELECT id, k, rnd_int(0, 10, 0) r FROM fact) p"
                    + " JOIN dim d ON p.k = d.k";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(observedSql, context).getRecordCursorFactory()) {
                final String out = text(factory, context);
                Assert.assertTrue(out, out.startsWith("count\n"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAllPassThroughOperators() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createFactDimTables(engine, context);

            // 1. Project (computed columns, reordered columns, aliased columns)
            final String projectSql = "SELECT /*+ leading(p d) runtime_filter */ p.id2, p.k_alias, d.did"
                    + " FROM (SELECT id * 2 id2, k k_alias, v + 1 v1 FROM fact) p"
                    + " JOIN dim d ON p.k_alias = d.k";
            assertRows(projectSql, stripRfHint(projectSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + projectSql, QueryEngine.BATCH, compiler, context), "dynamic filter:");

            // 2. Lossless widening CAST (BYTE/SHORT/INT -> LONG) including out-of-range narrowed short-circuit
            engine.execute("CREATE TABLE rf_narrow AS (SELECT x id, ((x % 200) - 100)::BYTE b, ((x % 500) - 250)::SHORT s, (x % 1_000)::INT i FROM long_sequence(1_500))", context);
            engine.execute("CREATE TABLE rf_wide_in AS (SELECT x did, (x * 7 - 50)::LONG k FROM long_sequence(12))", context);
            engine.execute("CREATE TABLE rf_wide_oor AS (SELECT x did, (100_000L + x)::LONG k FROM long_sequence(5))", context);

            for (String col : new String[]{"b", "s", "i"}) {
                final String widenSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                        + " FROM (SELECT id, " + col + "::LONG k FROM rf_narrow) p"
                        + " JOIN rf_wide_in d ON p.k = d.k";
                assertRows(widenSql, stripRfHint(widenSql), compiler, context);
                TestUtils.assertContains(explain("EXPLAIN " + widenSql, QueryEngine.BATCH, compiler, context), "dynamic filter:");
            }
            // Out-of-range LONG build keys against BYTE::LONG -> 0 rows
            final String oorSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                    + " FROM (SELECT id, b::LONG k FROM rf_narrow) p"
                    + " JOIN rf_wide_oor d ON p.k = d.k";
            assertRows(oorSql, stripRfHint(oorSql), compiler, context);

            // 3. Static Filter combined with Runtime Filter
            final String filterSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM fact f JOIN dim d ON f.k = d.k WHERE f.v % 3 = 0";
            assertRows(filterSql, stripRfHint(filterSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + filterSql, QueryEngine.BATCH, compiler, context), "dynamic filter:");

            // 4. Sort, Distinct, GroupBy
            for (String sql : new String[]{
                    "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did FROM (SELECT id, k FROM fact ORDER BY v DESC) p JOIN dim d ON p.k = d.k",
                    "SELECT /*+ leading(p d) runtime_filter */ p.k, d.did FROM (SELECT DISTINCT k FROM fact) p JOIN dim d ON p.k = d.k",
                    "SELECT /*+ leading(g d) runtime_filter */ g.k, g.cnt, d.did FROM (SELECT k, count() cnt FROM fact GROUP BY k) g JOIN dim d ON g.k = d.k",
            }) {
                assertRows(sql, stripRfHint(sql), compiler, context);
                TestUtils.assertContains(explain("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context), "dynamic filter:");
            }

            // 5. Semi (EXISTS), Right, Left (master build)
            assertRows(
                    "SELECT /*+ runtime_filter */ f.id FROM fact f WHERE EXISTS (SELECT 1 FROM dim d WHERE d.k = f.k)",
                    "SELECT DISTINCT f.id FROM fact f JOIN dim d ON f.k = d.k",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(d f) runtime_filter */ f.id, d.did FROM dim d RIGHT JOIN fact f ON f.k = d.k",
                    "SELECT f.id, d.did FROM fact f LEFT JOIN dim d ON f.k = d.k",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM fact f RIGHT JOIN dim d ON f.k = d.k",
                    "SELECT f.id, d.did FROM dim d LEFT JOIN fact f ON f.k = d.k",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(d f) runtime_filter */ d.did, f.id FROM dim d LEFT JOIN fact f ON d.k = f.k",
                    "SELECT d.did, f.id FROM dim d LEFT JOIN fact f ON d.k = f.k",
                    compiler,
                    context
            );

            // 6. Set operations: UNION ALL, UNION, INTERSECT, EXCEPT (pushdown into branches)
            engine.execute("CREATE TABLE fact2 AS (SELECT (x + 10_000) id, (x % 400)::INT k, x v, ('s' || (x % 20))::SYMBOL sym, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY", context);
            for (String op : new String[]{"UNION ALL", "UNION", "INTERSECT", "EXCEPT"}) {
                final String setSql = "SELECT /*+ leading(u d) runtime_filter */ u.k, d.did"
                        + " FROM (SELECT k FROM fact " + op + " SELECT k FROM fact2) u"
                        + " JOIN dim d ON u.k = d.k";
                assertRows(setSql, stripRfHint(setSql), compiler, context);
            }

            // 7. Window(PARTITION BY k) and LatestBy(PARTITION BY sym)
            final String partWinSql = "SELECT /*+ leading(w d) runtime_filter */ w.id, w.s, d.did"
                    + " FROM (SELECT id, k, sum(v) OVER (PARTITION BY k ORDER BY id) s FROM fact) w"
                    + " JOIN dim d ON w.k = d.k";
            assertRows(partWinSql, stripRfHint(partWinSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + partWinSql, QueryEngine.BATCH, compiler, context), "dynamic filter:");

            engine.execute("CREATE TABLE dim_sym AS (SELECT x did, ('s' || x)::SYMBOL sym FROM long_sequence(4))", context);
            final String partLatestSql = "SELECT /*+ leading(l d) runtime_filter */ l.id, l.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM fact LATEST ON ts PARTITION BY sym) l"
                    + " JOIN dim_sym d ON l.sym = d.sym";
            assertRows(partLatestSql, stripRfHint(partLatestSql), compiler, context);
            TestUtils.assertContains(explain("EXPLAIN " + partLatestSql, QueryEngine.BATCH, compiler, context), "dynamic filter:");

            // 8. GuardedRead (bind variable nullable predicate: $1 IS NULL OR v = $1)
            bindVariableService.clear();
            bindVariableService.setLong(0, 42);
            final String guardedSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                    + " FROM (SELECT id, k, v FROM fact WHERE $1 IS NULL OR v >= $1) p"
                    + " JOIN dim d ON p.k = d.k";
            assertRows(guardedSql, stripRfHint(guardedSql), compiler, context);
            bindVariableService.setLong(0, io.questdb.std.Numbers.LONG_NULL);
            assertRows(guardedSql, stripRfHint(guardedSql), compiler, context);
        });
    }

    @Test
    public void testBuildSideSmallerBothDirections() throws Exception {
        final String savedInputRoot = inputRoot;
        inputRoot = root;
        try {
            assertOnWorkers((engine, compiler, context) -> {
                engine.execute("CREATE TABLE small_t AS (SELECT x id, (x * 7 % 500)::INT k, x v FROM long_sequence(80))", context);
                engine.execute("CREATE TABLE large_t AS (SELECT x id, (x % 500)::INT k, x v FROM long_sequence(8_000))", context);
                writeParquet(engine, "small_t", "rf_smaller_small.parquet");
                writeParquet(engine, "large_t", "rf_smaller_large.parquet");

                // Direction A: slave (read_parquet small: 80 rows) < master (large_t: 8,000 rows) -> slave builds (rf#1a active, rf#1b bypassed)
                final String sqlSlaveSmaller = "SELECT /*+ runtime_filter */ a.id, b.id bid FROM large_t a JOIN read_parquet('rf_smaller_small.parquet') b ON a.k = b.k";
                final String refSlaveSmaller = "SELECT a.id, b.id bid FROM large_t a JOIN small_t b ON a.k = b.k";
                assertRows(sqlSlaveSmaller, refSlaveSmaller, compiler, context);

                final String planA = explain("EXPLAIN " + sqlSlaveSmaller, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(planA, "dynamic filter build:");
                TestUtils.assertContains(planA, "[conditional]");

                final String analyzeA = explain("EXPLAIN ANALYZE " + sqlSlaveSmaller, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyzeA, "dynamic filter build stats:");
                TestUtils.assertContains(analyzeA, "bypassed: smaller side");
                TestUtils.assertContains(analyzeA, "keys (");

                // Direction B: master (small_t: 80 rows) < slave (read_parquet large: 8,000 rows) -> master builds (rf#1b active, rf#1a bypassed)
                final String sqlMasterSmaller = "SELECT /*+ runtime_filter */ a.id, b.id bid FROM small_t a JOIN read_parquet('rf_smaller_large.parquet') b ON a.k = b.k";
                final String refMasterSmaller = "SELECT a.id, b.id bid FROM small_t a JOIN large_t b ON a.k = b.k";
                assertRows(sqlMasterSmaller, refMasterSmaller, compiler, context);

                final String analyzeB = explain("EXPLAIN ANALYZE " + sqlMasterSmaller, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyzeB, "dynamic filter build stats:");
                TestUtils.assertContains(analyzeB, "bypassed: smaller side");
                TestUtils.assertContains(analyzeB, "keys (");

                // Also verify EXPLAIN ANALYZE on single-thread SerialJoinSides (parallel(1)) both directions
                final String analyzeSerialA = explain("EXPLAIN ANALYZE SELECT /*+ parallel(1) runtime_filter */ a.id, b.id bid FROM large_t a JOIN read_parquet('rf_smaller_small.parquet') b ON a.k = b.k", QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyzeSerialA, "bypassed: smaller side");
                TestUtils.assertContains(analyzeSerialA, "keys (");

                final String analyzeSerialB = explain("EXPLAIN ANALYZE SELECT /*+ parallel(1) runtime_filter */ a.id, b.id bid FROM small_t a JOIN read_parquet('rf_smaller_large.parquet') b ON a.k = b.k", QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyzeSerialB, "bypassed: smaller side");
                TestUtils.assertContains(analyzeSerialB, "keys (");
            });
        } finally {
            inputRoot = savedInputRoot;
        }
    }

    private static void writeParquet(CairoEngine engine, String tableName, String fileName) {
        try (
                Path path = new Path();
                PartitionDescriptor pd = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            PartitionEncoder.populateFromTableReader(reader, pd, 0);
            PartitionEncoder.encode(pd, path);
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    @Test
    public void testCompositeKeysAndEmptyBuildShortCircuit() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE comp_fact AS (
                                SELECT
                                    x id,
                                    (x % 50)::INT k1,
                                    (x % 40)::INT k2,
                                    ('s' || (x % 30))::VARCHAR s
                                FROM long_sequence(4_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE comp_dim AS (
                                SELECT
                                    x did,
                                    (x % 50)::INT k1,
                                    ((x * 3) % 40)::INT k2,
                                    ('s' || (x % 30))::VARCHAR s
                                FROM long_sequence(15)
                            )""",
                    context
            );
            engine.execute("CREATE TABLE empty_dim (did LONG, k1 INT, k2 INT, s VARCHAR)", context);

            // Composite (INT, INT) where partial matches (matching k1 only or k2 only) must be rejected
            final String compIntSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM comp_fact f JOIN comp_dim d ON f.k1 = d.k1 AND f.k2 = d.k2";
            final List<String> compExpected = new ArrayList<>();
            for (int id = 1; id <= 4_000; id++) {
                final int k1 = id % 50;
                final int k2 = id % 40;
                for (int did = 1; did <= 15; did++) {
                    if (k1 == did % 50 && k2 == (did * 3) % 40) {
                        compExpected.add(id + "\t" + did);
                    }
                }
            }
            Collections.sort(compExpected);
            assertExpectedBatch(compIntSql, "id\tdid\n" + String.join("\n", compExpected), compiler, context);
            assertRows(compIntSql, stripRfHint(compIntSql), compiler, context);
            final String compPlan = explain("EXPLAIN " + compIntSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(compPlan, "rf#1+rf#2");

            // Composite (INT, VARCHAR)
            final String compMixedSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM comp_fact f JOIN comp_dim d ON f.k1 = d.k1 AND f.s = d.s";
            assertRows(compMixedSql, stripRfHint(compMixedSql), compiler, context);

            // Empty build short-circuit: empty table and disjoint filter
            for (String emptySql : new String[]{
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM comp_fact f JOIN empty_dim d ON f.k1 = d.k1",
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM comp_fact f JOIN (SELECT * FROM comp_dim WHERE did < 0) d ON f.k1 = d.k1",
            }) {
                assertExpectedBatch(emptySql, "id\tdid\n", compiler, context);
                assertRows(emptySql, stripRfHint(emptySql), compiler, context);
                final String analyze = explain("EXPLAIN ANALYZE " + emptySql, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyze, "empty");
            }
        });
    }

    @Test
    public void testDefaultOffZeroImpactAndLegacyParity() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            createFactDimTables(engine, context);

            final String baseSql = "SELECT /*+ leading(f d) */ f.id, d.did FROM fact f JOIN dim d ON f.k = d.k";
            final String rfSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM fact f JOIN dim d ON f.k = d.k";

            // Default OFF: EXPLAIN (TYPICAL, ALL, FORMAT JSON) and EXPLAIN ANALYZE have zero dynamic filter entries
            for (String prefix : new String[]{"EXPLAIN ", "EXPLAIN (FORMAT JSON) ", "EXPLAIN ANALYZE ", "EXPLAIN (ANALYZE, FORMAT JSON) "}) {
                final String plan = explain(prefix + baseSql, QueryEngine.BATCH, compiler, context);
                TestUtils.assertNotContains(plan, "dynamic filter");
                TestUtils.assertNotContains(plan, "Dynamic Filter");
            }

            // LEGACY ignores runtime_filter cleanly, and BATCH with/without runtime_filter matches exact expected rows
            final String legacyPlan = explain("EXPLAIN " + rfSql, QueryEngine.LEGACY, compiler, context);
            TestUtils.assertNotContains(legacyPlan, "dynamic filter build");
            final List<String> expectedFactDim = new ArrayList<>();
            for (int id = 1; id <= 2_400; id++) {
                final int k = id % 400;
                for (int did = 1; did <= 12; did++) {
                    if (k == (did * 13) % 400) {
                        expectedFactDim.add(id + "\t" + did);
                    }
                }
            }
            Collections.sort(expectedFactDim);
            assertExpectedBatch(rfSql, "id\tdid\n" + String.join("\n", expectedFactDim), compiler, context);
            assertRows(rfSql, baseSql, compiler, context);
        });
    }

    @Test
    public void testNullKeyMatchingSemantics() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE nf AS (SELECT x id, CASE WHEN x % 4 = 0 THEN NULL ELSE (x % 100)::INT END k FROM long_sequence(1_000))", context);
            engine.execute("CREATE TABLE nd AS (SELECT x did, CASE WHEN x <= 3 THEN NULL ELSE (x % 100)::INT END k FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE nd_only_null AS (SELECT x did, NULL::INT k FROM long_sequence(5))", context);

            // QuestDB join equality matches NULL = NULL
            final List<String> expectedNullJoin = new ArrayList<>();
            final List<String> expectedOnlyNullJoin = new ArrayList<>();
            for (int id = 1; id <= 1_000; id++) {
                final boolean isNullLeft = id % 4 == 0;
                final int k = id % 100;
                for (int did = 1; did <= 10; did++) {
                    final boolean isNullRight = did <= 3;
                    if (isNullLeft && isNullRight || !isNullLeft && !isNullRight && k == did % 100) {
                        expectedNullJoin.add(id + "\t" + did);
                    }
                }
                if (isNullLeft) {
                    for (int did = 1; did <= 5; did++) {
                        expectedOnlyNullJoin.add(id + "\t" + did);
                    }
                }
            }
            Collections.sort(expectedNullJoin);
            Collections.sort(expectedOnlyNullJoin);
            assertExpectedBatch(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM nf f JOIN nd d ON f.k = d.k",
                    "id\tdid\n" + String.join("\n", expectedNullJoin),
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM nf f JOIN nd d ON f.k = d.k",
                    "SELECT f.id, d.did FROM nf f JOIN nd d ON f.k = d.k",
                    compiler,
                    context
            );
            assertExpectedBatch(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM nf f JOIN nd_only_null d ON f.k = d.k",
                    "id\tdid\n" + String.join("\n", expectedOnlyNullJoin),
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM nf f JOIN nd_only_null d ON f.k = d.k",
                    "SELECT f.id, d.did FROM nf f JOIN nd_only_null d ON f.k = d.k",
                    compiler,
                    context
            );

            // Null-matching join via INTERSECT / EXCEPT / IS NOT DISTINCT FROM (when supported)
            assertExpectedBatch(
                    "SELECT /*+ runtime_filter */ k FROM nf INTERSECT SELECT k FROM nd",
                    "k\n10\n5\n6\n7\n9\nnull",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ runtime_filter */ k FROM nf INTERSECT SELECT k FROM nd",
                    "SELECT k FROM nf INTERSECT SELECT k FROM nd",
                    compiler,
                    context
            );
            assertExpectedBatch(
                    "SELECT /*+ runtime_filter */ k FROM nf INTERSECT SELECT k FROM nd_only_null",
                    "k\nnull",
                    compiler,
                    context
            );
            assertRows(
                    "SELECT /*+ runtime_filter */ k FROM nf INTERSECT SELECT k FROM nd_only_null",
                    "SELECT k FROM nf INTERSECT SELECT k FROM nd_only_null",
                    compiler,
                    context
            );
        });
    }

    @Test
    public void testStarAndSnowflakeMultiWayJoins() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sf_fact AS (
                                SELECT
                                    x id,
                                    (x % 200)::INT k1,
                                    (x % 150)::INT k2,
                                    x v
                                FROM long_sequence(4_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sf_d1 AS (
                                SELECT
                                    x::INT k1,
                                    (x % 40)::INT g,
                                    x w1
                                FROM long_sequence(200)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sf_d2 AS (
                                SELECT
                                    x::INT k2,
                                    (x * 3 % 40)::INT g,
                                    x w2
                                FROM long_sequence(10)
                            )""",
                    context
            );

            // Star join: fact JOIN d1 JOIN d2 -> both filters push down into sf_fact
            final String starSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, d1.w1, d2.w2"
                    + " FROM sf_fact f"
                    + " JOIN (SELECT * FROM sf_d1 WHERE k1 <= 20) d1 ON f.k1 = d1.k1"
                    + " JOIN sf_d2 d2 ON f.k2 = d2.k2";
            assertRows(starSql, stripRfHint(starSql), compiler, context);
            final String starPlan = explain("EXPLAIN " + starSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(starPlan, "rf#1");
            TestUtils.assertContains(starPlan, "rf#2");

            // Snowflake join: fact JOIN d1 ON f.k1 = d1.k1 JOIN d2 ON d1.g = d2.g
            // d2's build publishes rf into d1's scan BEFORE d1 builds and publishes rf into fact's scan!
            final String snowflakeSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, d1.w1, d2.w2"
                    + " FROM sf_fact f"
                    + " JOIN sf_d1 d1 ON f.k1 = d1.k1"
                    + " JOIN sf_d2 d2 ON d1.g = d2.g";
            assertRows(snowflakeSql, stripRfHint(snowflakeSql), compiler, context);
            final String snowAnalyze = explain("EXPLAIN ANALYZE " + snowflakeSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(snowAnalyze, "dynamic filter build stats:");
            TestUtils.assertContains(snowAnalyze, "dynamic filter stats:");

            // Transitive equality chain: f.k1 = d1.k1 AND d1.k1 = d2.k2
            final String transSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, d1.w1, d2.w2"
                    + " FROM sf_fact f"
                    + " JOIN sf_d1 d1 ON f.k1 = d1.k1"
                    + " JOIN sf_d2 d2 ON d1.k1 = d2.k2";
            assertRows(transSql, stripRfHint(transSql), compiler, context);
        });
    }

    @Test
    public void testLargeSnowflakeCascadeDoesNotBypassSelectiveIntermediateBuild() throws Exception {
        // Multi-hop snowflake (like TPC-H Q5/Q7/Q8/Q9 on SF>=10): intermediate dimension d1 has no static WHERE,
        // so it looks statically unfiltered, yet upstream d2's cascaded runtime filter cuts d1 from 200_000 rows
        // to 80_000 rows (> UNFILTERED_BUILD_BLOOM_LIMIT = 65_536). d1 must build and cascade its RF to f rather
        // than bypassing with BUILD_HINT_UNFILTERED; when d2 keeps >= 7/8 of d1 (non-selective), d1 still bypasses.
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE sf_lg_fact AS (
                                SELECT
                                    x id,
                                    (x % 200_000 + 1)::INT k1
                                FROM long_sequence(250_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sf_lg_d1 AS (
                                SELECT
                                    x::INT k1,
                                    (x % 20)::INT g
                                FROM long_sequence(200_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sf_lg_d2_sel AS (
                                SELECT x::INT g FROM long_sequence(8)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE sf_lg_d2_all AS (
                                SELECT (x - 1)::INT g FROM long_sequence(20)
                            )""",
                    context
            );

            // 1. Selective cascade: d2 keeps 8/20 = 40% of d1 (80_000 rows > 65_536). d1 must NOT bypass rf#1 for cost.
            final String selectiveSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ count(*) c"
                    + " FROM sf_lg_fact f"
                    + " JOIN sf_lg_d1 d1 ON f.k1 = d1.k1"
                    + " JOIN sf_lg_d2_sel d2 ON d1.g = d2.g";
            assertRows(selectiveSql, stripRfHint(selectiveSql), compiler, context);
            final String selectiveAnalyze = explain("EXPLAIN ANALYZE " + selectiveSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(selectiveAnalyze, "rf#1: kept ");
            Assert.assertFalse("selective cascaded build must not bypass rf#1 for cost:\n" + selectiveAnalyze,
                    selectiveAnalyze.contains("rf#1: bypassed: cost"));

            // 2. Non-selective cascade: d2 keeps 20/20 = 100% of d1 (200_000 rows). d1 must still bypass rf#1 for cost.
            final String nonSelectiveSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ count(*) c"
                    + " FROM sf_lg_fact f"
                    + " JOIN sf_lg_d1 d1 ON f.k1 = d1.k1"
                    + " JOIN sf_lg_d2_all d2 ON d1.g = d2.g";
            assertRows(nonSelectiveSql, stripRfHint(nonSelectiveSql), compiler, context);
            final String nonSelectiveAnalyze = explain("EXPLAIN ANALYZE " + nonSelectiveSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(nonSelectiveAnalyze, "rf#1: bypassed: cost");

            // 3. Re-execute selective query to verify per-driver pushedRows resets cleanly across executions.
            final String selectiveReuseAnalyze = explain("EXPLAIN ANALYZE " + selectiveSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(selectiveReuseAnalyze, "rf#1: kept ");
            Assert.assertFalse("reused selective cascade must not bypass rf#1 for cost:\n" + selectiveReuseAnalyze,
                    selectiveReuseAnalyze.contains("rf#1: bypassed: cost"));
        });
    }

    @Test
    public void testIndexScanAndLatestByWithLevel1RuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE idx_fact (
                                id LONG,
                                sym SYMBOL INDEX,
                                v LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO idx_fact
                            SELECT
                                x id,
                                ('s' || (x % 8))::SYMBOL sym,
                                x * 3 v,
                                timestamp_sequence('2024-01-01', 180_000_000L) ts
                            FROM long_sequence(2_880)""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE idx_dim AS (
                                SELECT
                                    x did,
                                    ('2024-01-03'::TIMESTAMP + (x * 180_000_000L))::TIMESTAMP ts
                                FROM long_sequence(12)
                            )""",
                    context
            );

            // 1. SYMBOL_INDEX + Level 1 designated-timestamp RF pruning (must prune partitions and match exact row).
            final String symIdxSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's1') f"
                    + " JOIN idx_dim d ON f.ts = d.ts";
            assertExpectedBatch(symIdxSql, "id\tsym\tdid\n969\ts1\t8", compiler, context);
            assertRows(symIdxSql, stripRfHint(symIdxSql), compiler, context);
            final String symIdxAnalyze = explain("EXPLAIN ANALYZE " + symIdxSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(symIdxAnalyze, "pruned partitions ");

            // 2. SORTED_SYMBOL_INDEX (ORDER BY sym) + Level 1 designated-timestamp RF pruning.
            final String sortedIdxSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym IN ('s1', 's2') ORDER BY sym) f"
                    + " JOIN idx_dim d ON f.ts = d.ts";
            assertRows(sortedIdxSql, stripRfHint(sortedIdxSql), compiler, context);

            // 3. LATEST_BY_ALL_INDEXED (LATEST ON ts PARTITION BY sym, ts) + RF on ts (must NOT hit assert !isLatest!).
            final String latestAllSql = "SELECT /*+ leading(l d) runtime_filter */ l.id, l.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact LATEST ON ts PARTITION BY sym, ts) l"
                    + " JOIN idx_dim d ON l.ts = d.ts";
            assertRows(latestAllSql, stripRfHint(latestAllSql), compiler, context);

            // 4. LATEST_BY_VALUE indexed (WHERE sym = 's1' LATEST ON ts PARTITION BY sym, ts) + RF on ts.
            final String latestValSql = "SELECT /*+ leading(l d) runtime_filter */ l.id, l.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's1' LATEST ON ts PARTITION BY sym, ts) l"
                    + " JOIN idx_dim d ON l.ts = d.ts";
            assertRows(latestValSql, stripRfHint(latestValSql), compiler, context);

            // 5. Empty build on non-latest IndexScan short-circuits cleanly before opening index partitions.
            engine.execute("CREATE TABLE idx_dim_empty (did LONG, ts TIMESTAMP)", context);
            final String emptyIdxSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's1') f"
                    + " JOIN idx_dim_empty d ON f.ts = d.ts";
            assertRows(emptyIdxSql, stripRfHint(emptyIdxSql), compiler, context);

            // 6. BuildSide.SMALLER joining two indexed scans on ts under both PARALLEL(4) and PARALLEL(1)
            //    (verifies deferred IndexScan never sees stale rowsLeft == 0 before or after openDeferredIndex).
            engine.execute(
                    """
                            CREATE TABLE idx_small (
                                id LONG,
                                sym SYMBOL INDEX,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO idx_small
                            SELECT
                                x id,
                                ('s' || (x % 8))::SYMBOL sym,
                                ('2024-01-03'::TIMESTAMP + ((x - 1) * 180_000_000L))::TIMESTAMP ts
                            FROM long_sequence(40)""",
                    context
            );
            final String smallerIdxSql = "SELECT /*+ runtime_filter */ f.id, s.id sid"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's1') f"
                    + " JOIN (SELECT id, sym, ts FROM idx_small WHERE sym = 's1') s ON f.ts = s.ts";
            assertExpectedBatch(
                    smallerIdxSql,
                    "id\tsid\n961\t1\n969\t9\n977\t17\n985\t25\n993\t33",
                    compiler,
                    context
            );
            assertRows(smallerIdxSql, stripRfHint(smallerIdxSql), compiler, context);

            // 7. Backward indexed scan + Level 1 RF under PARALLEL(1) and PARALLEL(4).
            final String bwdIdxSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's1' ORDER BY ts DESC) f"
                    + " JOIN idx_dim d ON f.ts = d.ts";
            assertExpectedBatch(bwdIdxSql, "id\tsym\tdid\n969\ts1\t8", compiler, context);
            assertRows(bwdIdxSql, stripRfHint(bwdIdxSql), compiler, context);

            // 8. Non-existent indexed symbol key (index.isEmpty() == true) + Level 1 RF under PARALLEL(1) and PARALLEL(4).
            final String missingKeyIdxSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.sym, d.did"
                    + " FROM (SELECT id, sym, ts FROM idx_fact WHERE sym = 's_missing') f"
                    + " JOIN idx_dim d ON f.ts = d.ts";
            assertExpectedBatch(missingKeyIdxSql, "id\tsym\tdid\n", compiler, context);
            assertRows(missingKeyIdxSql, stripRfHint(missingKeyIdxSql), compiler, context);
        });
    }

    @Test
    public void testSmallWorkerPoolTopologiesAndEarlyStop() throws Exception {
        for (int workers : new int[]{1, 2}) {
            final String isolatedRoot = temp.newFolder().getAbsolutePath();
            final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return isolatedRoot;
                }
            };
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("rf-small-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        engine.execute(
                                """
                                        CREATE TABLE sw_fact AS (
                                            SELECT x id, (x % 300)::INT k1, (x % 150)::INT k2, x v
                                            FROM long_sequence(3_000)
                                        )""",
                                context
                        );
                        engine.execute(
                                """
                                        CREATE TABLE sw_d1 AS (
                                            SELECT x::INT k1, (x % 50)::INT g, x w1
                                            FROM long_sequence(80)
                                        )""",
                                context
                        );
                        engine.execute(
                                """
                                        CREATE TABLE sw_d2 AS (
                                            SELECT x::INT g, x w2
                                            FROM long_sequence(12)
                                        )""",
                                context
                        );
                        engine.execute("CREATE TABLE sw_empty (k1 INT, w1 LONG)", context);

                        // 1. Snowflake (d2 -> d1 -> fact) on small worker pool.
                        final String snowSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, d1.w1, d2.w2"
                                + " FROM sw_fact f JOIN sw_d1 d1 ON f.k1 = d1.k1 JOIN sw_d2 d2 ON d1.g = d2.g";
                        assertRows(snowSql, stripRfHint(snowSql), compiler, context);

                        // 2. Multi-consumer UNION ALL sharing a CTE and consuming RFs.
                        final String unionSql = "WITH shared_dim AS (SELECT k1, g, w1 FROM sw_d1 WHERE w1 <= 40)"
                                + " SELECT /*+ runtime_filter */ f.id, d.w1 FROM sw_fact f JOIN shared_dim d ON f.k1 = d.k1"
                                + " UNION ALL"
                                + " SELECT /*+ runtime_filter */ f.id, d.w1 FROM sw_fact f JOIN shared_dim d ON f.k2 = d.k1";
                        assertRows(unionSql, stripRfHint(unionSql), compiler, context);

                        // 3. RIGHT JOIN and FULL JOIN with empty side (exercises early stop + M5 no dangling unbuilt).
                        final String rightEmptySql = "SELECT /*+ leading(e f) runtime_filter */ e.k1, f.id"
                                + " FROM sw_empty e RIGHT JOIN sw_fact f ON e.k1 = f.k1";
                        assertRows(rightEmptySql, stripRfHint(rightEmptySql), compiler, context);
                        final String rightAnalyze = explain("EXPLAIN ANALYZE " + rightEmptySql, QueryEngine.BATCH, compiler, context);
                        Assert.assertFalse("must never report dangling unbuilt RF:\n" + rightAnalyze, rightAnalyze.contains(": unbuilt"));

                        final String fullEmptySql = "SELECT /*+ leading(e f) runtime_filter */ e.k1, f.id"
                                + " FROM sw_empty e FULL JOIN sw_fact f ON e.k1 = f.k1";
                        assertRows(fullEmptySql, stripRfHint(fullEmptySql), compiler, context);

                        // 4. Empty left probe with non-empty right build -> JoinBuild.stop() marks RF bypassed cleanly.
                        final String emptyProbeSql = "SELECT /*+ leading(e d1) runtime_filter */ e.k1, d1.w1"
                                + " FROM sw_empty e JOIN sw_d1 d1 ON e.k1 = d1.k1";
                        assertRows(emptyProbeSql, stripRfHint(emptyProbeSql), compiler, context);
                        final String emptyProbeAnalyze = explain("EXPLAIN ANALYZE " + emptyProbeSql, QueryEngine.BATCH, compiler, context);
                        Assert.assertFalse("must never report dangling unbuilt RF:\n" + emptyProbeAnalyze, emptyProbeAnalyze.contains(": unbuilt"));
                    },
                    isolatedConfig,
                    LOG
            ));
        }
    }

    @Test
    public void testTimeJoinsAndSharedCteWithMultiMorselRuntimeFilter() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_024);
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE tj_left AS (
                                SELECT
                                    x id,
                                    (x % 200)::INT k,
                                    ('s' || (x % 16))::SYMBOL sym,
                                    x::DOUBLE price,
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(4_096)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE tj_right AS (
                                SELECT
                                    x rid,
                                    (x % 200)::INT k,
                                    ('s' || (x % 16))::SYMBOL sym,
                                    (x * 2)::DOUBLE bid,
                                    timestamp_sequence('2024-01-01', 2_000_000L) ts
                                FROM long_sequence(2_500)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE tj_dim AS (
                                SELECT
                                    x did,
                                    (x * 7 % 200)::INT k,
                                    ('s' || (x % 4))::SYMBOL sym
                                FROM long_sequence(2_050)
                            )""",
                    context
            );

            // 1. ASOF JOIN + hash join with runtime_filter (exercises BatchAsofSweep and TimeBuild propagation).
            final String asofSql = "SELECT /*+ runtime_filter */ l.id, r.bid, d.did"
                    + " FROM (SELECT id, k, sym, ts FROM tj_left) l"
                    + " ASOF JOIN (SELECT rid, k, sym, bid, ts FROM tj_right WHERE rid > 0) r ON (sym)"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 20) d ON l.k = d.k";
            assertRows(asofSql, stripRfHint(asofSql), compiler, context);

            // 2. LT JOIN + hash join with runtime_filter.
            final String ltSql = "SELECT /*+ runtime_filter */ l.id, r.bid, d.did"
                    + " FROM tj_left l"
                    + " LT JOIN (SELECT rid, sym, bid, ts FROM tj_right WHERE rid > 0) r ON (sym)"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 20) d ON l.k = d.k";
            assertRows(ltSql, stripRfHint(ltSql), compiler, context);

            // 3. SPLICE JOIN (both parallel SpliceInput and serial BatchSpliceJoin via parallel(1)) + runtime_filter.
            final String spliceSql = "SELECT /*+ runtime_filter */ l.id, r.rid, d.did"
                    + " FROM (SELECT id, k, sym, ts FROM tj_left) l"
                    + " SPLICE JOIN (SELECT rid, sym, ts FROM tj_right) r ON (sym)"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 20) d ON l.k = d.k";
            assertRows(spliceSql, stripRfHint(spliceSql), compiler, context);

            // 4. HORIZON JOIN + runtime_filter (compare hinted BATCH against unhinted BATCH across parallel(4) & parallel(1)).
            final String horizonSql = "SELECT /*+ runtime_filter */ h.k, h.avg_bid, d.did"
                    + " FROM ("
                    + "   SELECT l.k, avg(r.bid) avg_bid"
                    + "   FROM tj_left l"
                    + "   HORIZON JOIN tj_right r ON (sym) RANGE FROM -2s TO 2s STEP 2s AS h"
                    + "   GROUP BY l.k"
                    + " ) h"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 15) d ON h.k = d.k";
            final String horizonExpected = rows(stripRfHint(horizonSql), QueryEngine.BATCH, compiler, context);
            assertBatchMatchesWithToTop(horizonSql, horizonExpected, compiler, context);
            assertBatchMatchesWithToTop(horizonSql.replace("/*+ ", "/*+ parallel(1) "), horizonExpected, compiler, context);

            // 5. WINDOW JOIN + runtime_filter.
            final String windowJoinSql = "SELECT /*+ runtime_filter */ w.id, w.sum_bid, d.did"
                    + " FROM ("
                    + "   SELECT l.id, l.k, sum(r.bid) sum_bid"
                    + "   FROM tj_left l"
                    + "   WINDOW JOIN tj_right r ON l.sym = r.sym RANGE BETWEEN 2 SECONDS PRECEDING AND CURRENT ROW"
                    + " ) w"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 15) d ON w.k = d.k";
            final String windowJoinExpected = rows(stripRfHint(windowJoinSql), QueryEngine.BATCH, compiler, context);
            assertBatchMatchesWithToTop(windowJoinSql, windowJoinExpected, compiler, context);
            assertBatchMatchesWithToTop(windowJoinSql.replace("/*+ ", "/*+ parallel(1) "), windowJoinExpected, compiler, context);

            // 6. Shared CTE (SharedRows / HandedOutRows) joined twice with multi-morsel runtime_filter builds.
            final String sharedCteSql = "WITH c AS (SELECT id, k, sym FROM tj_left WHERE id <= 3_500)"
                    + " SELECT /*+ runtime_filter */ a.id, b.did"
                    + " FROM c a"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 2_000 AND k < 12) b ON a.k = b.k"
                    + " UNION ALL"
                    + " SELECT /*+ runtime_filter */ a.id, d.did"
                    + " FROM c a"
                    + " JOIN (SELECT did, k FROM tj_dim WHERE did <= 2_000 AND k BETWEEN 100 AND 110) d ON a.k = d.k";
            assertRows(sharedCteSql, stripRfHint(sharedCteSql), compiler, context);
        });
    }

    @Test
    public void testSharedReadWithRuntimeFilterFuzzRepros() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            for (int i : new int[]{0, 2}) {
                engine.execute("CREATE TABLE f" + i + " (id INT, k INT, j INT, y SYMBOL, v LONG, d DECIMAL(18, 2), s VARCHAR)", context);
                engine.execute(
                        "INSERT INTO f" + i + " SELECT x::INT, (x % 5)::INT, (x % 3)::INT, ('x' || (x % 4))::SYMBOL, (x % 100), (x % 100)::DECIMAL(18, 2), ('v' || (x % 9))::VARCHAR FROM long_sequence(20)",
                        context
                );
            }
            final String q1 = "SELECT /*+ leading((t1 t0)) place_group_by(t0) runtime_filter */"
                    + " sum(t0.v) FILTER (WHERE t0.id > 9) r0, max(q.m) m0, min(q.n) n0, min(p.m) m1, max(p.n) n1"
                    + " FROM f2 t0 JOIN f2 t1 ON t1.y = t0.y"
                    + " LEFT JOIN (SELECT /*+ qb_name(q) */ k, count(DISTINCT v) m, count(*) n FROM f2 WHERE id < 15 GROUP BY k) q ON q.k = t1.k"
                    + " LEFT JOIN (SELECT /*+ qb_name(p) */ k, sum(d) m, sum(d) n FROM f2 WHERE id < 15 GROUP BY k) p ON p.k = t1.k"
                    + " WHERE t1.id < 15 AND t1.id < 15";
            final String q2 = "SELECT /*+ leading((t0 t1)) runtime_filter */"
                    + " t0.id a0, t0.v b0, t1.id a1, t1.v b1, q.m m0, q.n n0, p.m m1, p.n n1"
                    + " FROM f2 t0 JOIN f0 t1 ON t1.j = coalesce(t0.k, t0.j, 1)"
                    + " JOIN (SELECT /*+ qb_name(q) */ k, max(s) m, min(j) n FROM f0 WHERE id < 15 GROUP BY k) q ON q.k = t1.k"
                    + " LEFT JOIN (SELECT /*+ qb_name(p) */ k, min(j) m, max(s) n FROM f0 WHERE id < 15 GROUP BY k HAVING max(v) > 40) p ON p.k = q.k"
                    + " WHERE t1.id < 15 AND t1.id < 15";
            assertRows(q1, stripRfHint(q1), compiler, context);
            assertRows(q2, stripRfHint(q2), compiler, context);
        });
    }

    private static void assertOnWorkers(JoinTest test) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("rf-pushdown", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    test.run(engine, compiler, context);
                },
                configuration,
                LOG
        ));
    }

    private static void assertExpectedBatch(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        assertBatchMatchesWithToTop(sql, expected, compiler, context);
        final String serial = sql.contains("/*+ ")
                ? sql.replace("/*+ ", "/*+ parallel(1) ")
                : sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
        assertBatchMatchesWithToTop(serial, expected, compiler, context);
    }

    private static void assertRows(String sql, String reference, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String expected = rows(reference, QueryEngine.BATCH, compiler, context);
        assertExpectedBatch(sql, expected, compiler, context);
    }

    private static void assertBatchMatchesWithToTop(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertEquals(sql + " (pass 1)", expected, sortedRows(cursor, factory));
                cursor.toTop();
                TestUtils.assertEquals(sql + " (toTop pass 2)", expected, sortedRows(cursor, factory));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void createFactDimTables(CairoEngine engine, SqlExecutionContext context) throws Exception {
        engine.execute(
                """
                        CREATE TABLE fact AS (
                            SELECT
                                x id,
                                (x % 400)::INT k,
                                (x % 20)::INT g,
                                x v,
                                ('s' || (x % 20))::SYMBOL sym,
                                timestamp_sequence('2024-01-01', 60_000_000) ts
                            FROM long_sequence(2_400)
                        ) TIMESTAMP(ts) PARTITION BY DAY""",
                context
        );
        engine.execute(
                """
                        CREATE TABLE dim AS (
                            SELECT
                                x did,
                                (x * 13 % 400)::INT k,
                                ('d' || x)::VARCHAR label
                            FROM long_sequence(12)
                        )""",
                context
        );
    }

    private static String explain(String sql, QueryEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return text(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rows(String sql, QueryEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                return sortedRows(cursor, factory);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String sortedRows(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink);
        final String[] lines = sink.toString().split("\n", 2);
        return lines[0] + "\n" + (lines.length > 1 ? lines[1].lines().sorted().collect(Collectors.joining("\n")) : "");
    }

    private static String stripRfHint(String sql) {
        return sql.replace(" runtime_filter", "").replace("runtime_filter ", "").replace("/*+ runtime_filter */ ", "");
    }

    private static String text(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface JoinTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
