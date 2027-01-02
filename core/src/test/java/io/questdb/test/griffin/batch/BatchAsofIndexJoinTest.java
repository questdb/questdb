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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.Assert;
import org.junit.Test;

/**
 * Exhaustive tests for indexed {@code ASOF JOIN} and {@code LT JOIN} ({@code ASOF_INDEX} hint)
 * in the batch engine across POSTING, covering POSTING, and BITMAP indexes, Native and Parquet
 * partitions, tolerance, mixed timestamp precision, NULL keys / column tops, residuals, computed
 * right projections, parallel and serial execution, reuse, cancellation, and memory limits.
 */
public class BatchAsofIndexJoinTest extends AbstractBatchEngineTest {

    @Test
    public void testAllColumnTypesProjectionNativeParquetAndCovering() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m (
                        id INT,
                        k SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE r (
                        k SYMBOL INDEX TYPE POSTING INCLUDE (
                            b_col, by_col, sh_col, ch_col, i_col, l_col,
                            f_col, d_col, dt_col, s2_col, ip_col, u_col,
                            l256_col, dec12_col, dec30_col, str_col, vc_col,
                            bin_col, arr_col, ts
                        ),
                        b_col BOOLEAN,
                        by_col BYTE,
                        sh_col SHORT,
                        ch_col CHAR,
                        i_col INT,
                        l_col LONG,
                        f_col FLOAT,
                        d_col DOUBLE,
                        dt_col DATE,
                        s2_col SYMBOL,
                        ip_col IPv4,
                        u_col UUID,
                        l256_col LONG256,
                        dec12_col DECIMAL(12, 2),
                        dec30_col DECIMAL(30, 4),
                        str_col STRING,
                        vc_col VARCHAR,
                        bin_col BINARY,
                        arr_col DOUBLE[],
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            execute("""
                    INSERT INTO r
                    SELECT
                        CASE WHEN x = 1 THEN 'A' WHEN x = 2 THEN 'B' ELSE 'A' END::SYMBOL,
                        x = 1,
                        CASE WHEN x = 1 THEN 1::BYTE WHEN x = 2 THEN (-2)::BYTE ELSE 0::BYTE END,
                        CASE WHEN x = 1 THEN 10::SHORT WHEN x = 2 THEN (-20)::SHORT ELSE 0::SHORT END,
                        CASE WHEN x = 1 THEN 'x'::CHAR WHEN x = 2 THEN 'y'::CHAR ELSE NULL::CHAR END,
                        CASE WHEN x = 1 THEN 100 WHEN x = 2 THEN -200 ELSE NULL END,
                        CASE WHEN x = 1 THEN 1000L WHEN x = 2 THEN -2000L ELSE NULL END,
                        CASE WHEN x = 1 THEN 1.25f WHEN x = 2 THEN -3.5f ELSE NULL::FLOAT END,
                        CASE WHEN x = 1 THEN 2.5 WHEN x = 2 THEN -4.75 ELSE NULL::DOUBLE END,
                        CASE WHEN x = 1 THEN '2024-01-01'::DATE WHEN x = 2 THEN '2024-01-02'::DATE ELSE NULL::DATE END,
                        CASE WHEN x = 1 THEN 's1'::SYMBOL WHEN x = 2 THEN 's2'::SYMBOL ELSE NULL::SYMBOL END,
                        CASE WHEN x = 1 THEN '10.0.0.1'::IPv4 WHEN x = 2 THEN '192.168.1.5'::IPv4 ELSE NULL::IPv4 END,
                        CASE WHEN x = 1 THEN '00000000-0000-0000-0000-000000000001'::UUID WHEN x = 2 THEN 'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID ELSE NULL::UUID END,
                        CASE WHEN x = 1 THEN 0x01::LONG256 WHEN x = 2 THEN 0xff::LONG256 ELSE NULL::LONG256 END,
                        CASE WHEN x = 1 THEN 12.34m WHEN x = 2 THEN -99.95m ELSE NULL::DECIMAL(12, 2) END,
                        CASE WHEN x = 1 THEN 12345678901234567890.1234m WHEN x = 2 THEN -99999999999999999.9999m ELSE NULL::DECIMAL(30, 4) END,
                        CASE WHEN x = 1 THEN 'hello' WHEN x = 2 THEN 'é€😀' ELSE NULL END,
                        CASE WHEN x = 1 THEN 'vc_short'::VARCHAR WHEN x = 2 THEN 'long_varchar_payload_exceeding_inline_prefix_é€😀'::VARCHAR ELSE NULL::VARCHAR END,
                        CASE WHEN x = 3 THEN NULL::BINARY ELSE rnd_bin(4, 16, 0) END,
                        CASE WHEN x = 1 THEN ARRAY[1.0, 2.5] WHEN x = 2 THEN ARRAY[-1.0, 0.0, 3.25] ELSE NULL::DOUBLE[] END,
                        CASE WHEN x = 1 THEN '2024-01-01T01:00:00.000000Z'::TIMESTAMP WHEN x = 2 THEN '2024-01-02T01:00:00.000000Z'::TIMESTAMP ELSE '2024-01-03T01:00:00.000000Z'::TIMESTAMP END
                    FROM long_sequence(3)
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', '2024-01-01T00:30:00.000000Z'),
                    (2, 'A', '2024-01-01T02:00:00.000000Z'),
                    (3, 'B', '2024-01-02T02:00:00.000000Z'),
                    (4, 'A', '2024-01-03T02:00:00.000000Z'),
                    (5, 'Z', '2024-01-03T03:00:00.000000Z')
                    """);

            final String cols = "m.id, r.k, r.b_col, r.by_col, r.sh_col, r.ch_col, r.i_col, r.l_col, "
                    + "r.f_col, r.d_col, r.dt_col, r.s2_col, r.ip_col, r.u_col, r.l256_col, "
                    + "r.dec12_col, r.dec30_col, r.str_col, r.vc_col, r.bin_col, r.arr_col, r.ts";

            // 1. Native covering + non-covering (no_covering)
            assertIndexedMatchesUnhinted(
                    "SELECT " + cols + " FROM m ASOF JOIN r ON (k)",
                    "SELECT /*+ asof_index(m r) */ " + cols + " FROM m ASOF JOIN r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT " + cols + " FROM m LT JOIN r ON (k)",
                    "SELECT /*+ asof_index(m r) no_covering(r) */ " + cols + " FROM m LT JOIN r ON (k)",
                    "Lt Join Frame Lookup (Indexed)"
            );

            // 2. Mixed Native + Parquet (convert Day 1 and Day 2 to Parquet, keep Day 3 Native)
            execute("ALTER TABLE r CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertIndexedMatchesUnhinted(
                    "SELECT " + cols + " FROM m ASOF JOIN r ON (k)",
                    "SELECT /*+ asof_index(m r) */ " + cols + " FROM m ASOF JOIN r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT " + cols + " FROM m ASOF JOIN r ON (k)",
                    "SELECT /*+ asof_index(m r) no_covering(r) */ " + cols + " FROM m ASOF JOIN r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT " + cols + " FROM m LT JOIN r ON (k)",
                    "SELECT /*+ asof_index(m r) no_covering(r) */ " + cols + " FROM m LT JOIN r ON (k)",
                    "Lt Join Frame Lookup (Indexed)"
            );
        });
    }

    @Test
    public void testAsofAndLtBasicExactValuesAllIndexTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'A', '2024-01-01T00:00:05.000000Z'),
                    (3, 'A', '2024-01-01T00:00:10.000000Z'),
                    (4, 'B', '2024-01-01T00:00:10.000000Z'),
                    (5, 'B', '2024-01-02T00:00:05.000000Z'),
                    (6, 'UNKNOWN', '2024-01-02T00:00:10.000000Z'),
                    (7, NULL, '2024-01-02T00:00:20.000000Z')
                    """);

            final String[] indexDefs = {
                    "k SYMBOL INDEX TYPE POSTING",
                    "k SYMBOL INDEX TYPE POSTING_DELTA",
                    "k SYMBOL INDEX TYPE POSTING_EF",
                    "k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts)",
                    "k SYMBOL INDEX CAPACITY 64"
            };

            final String expectedAsof = """
                    id\tk\tv\tts
                    1\tA\tnull\t2024-01-01T00:00:00.000000Z
                    2\tA\t10\t2024-01-01T00:00:05.000000Z
                    3\tA\t30\t2024-01-01T00:00:10.000000Z
                    4\tB\t100\t2024-01-01T00:00:10.000000Z
                    5\tB\t200\t2024-01-02T00:00:05.000000Z
                    6\tUNKNOWN\tnull\t2024-01-02T00:00:10.000000Z
                    7\t\t999\t2024-01-02T00:00:20.000000Z
                    """;

            final String expectedLt = """
                    id\tk\tv\tts
                    1\tA\tnull\t2024-01-01T00:00:00.000000Z
                    2\tA\tnull\t2024-01-01T00:00:05.000000Z
                    3\tA\t10\t2024-01-01T00:00:10.000000Z
                    4\tB\t100\t2024-01-01T00:00:10.000000Z
                    5\tB\t100\t2024-01-02T00:00:05.000000Z
                    6\tUNKNOWN\tnull\t2024-01-02T00:00:10.000000Z
                    7\t\t999\t2024-01-02T00:00:20.000000Z
                    """;

            for (int i = 0; i < indexDefs.length; i++) {
                final String tbl = "s_" + i;
                execute("CREATE TABLE " + tbl + " (" + indexDefs[i] + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                // Includes duplicate timestamps on A at 00:00:10 (v=20 then v=30 -> must pick newest v=30)
                execute("INSERT INTO " + tbl + " VALUES "
                        + "('A', 10,  '2024-01-01T00:00:05.000000Z'),"
                        + "('B', 100, '2024-01-01T00:00:07.000000Z'),"
                        + "('A', 20,  '2024-01-01T00:00:10.000000Z'),"
                        + "('A', 30,  '2024-01-01T00:00:10.000000Z'),"
                        + "(NULL, 999, '2024-01-02T00:00:01.000000Z'),"
                        + "('B', 200, '2024-01-02T00:00:05.000000Z')");

                final String asofSql = "SELECT /*+ asof_index(m " + tbl + ") */ m.id, m.k, " + tbl + ".v, m.ts FROM m ASOF JOIN " + tbl + " ON (k)";
                final String ltSql = "SELECT /*+ asof_index(m " + tbl + ") */ m.id, m.k, " + tbl + ".v, m.ts FROM m LT JOIN " + tbl + " ON (k)";
                withQueryEngine(QueryEngine.BATCH, () -> {
                    TestUtils.assertContains(explain(asofSql), "Asof Join Frame Lookup (Indexed)");
                    TestUtils.assertContains(explain(ltSql), "Lt Join Frame Lookup (Indexed)");
                });
                assertBatch(asofSql, expectedAsof, "ts");
                assertBatch(ltSql, expectedLt, "ts");
            }
        });
    }

    @Test
    public void testDuplicateLeftKeyCheckAndEmptyEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k1 SYMBOL, k2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE empty_m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE empty_s (k SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO s VALUES
                    ('A', 10, '2024-01-01T00:00:01.000000Z'),
                    (NULL, 50, '2024-01-01T00:00:02.000000Z'),
                    ('B', 20, '2024-01-01T00:00:03.000000Z')
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', 'A', '2024-01-01T00:00:05.000000Z'),
                    (2, 'A', 'B', '2024-01-01T00:00:06.000000Z'),
                    (3, NULL, NULL, '2024-01-01T00:00:07.000000Z'),
                    (4, NULL, 'A', '2024-01-01T00:00:08.000000Z'),
                    (5, 'B', 'B', '2024-01-01T00:00:09.000000Z')
                    """);

            final String dupKeyAsof = "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON m.k1 = s.k AND m.k2 = s.k";
            final String dupKeyLt = "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON m.k1 = s.k AND m.k2 = s.k";
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, s.v, m.ts FROM m ASOF JOIN s ON m.k1 = s.k AND m.k2 = s.k",
                    dupKeyAsof,
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, s.v, m.ts FROM m LT JOIN s ON m.k1 = s.k AND m.k2 = s.k",
                    dupKeyLt,
                    "Lt Join Frame Lookup (Indexed)"
            );

            // Empty master and empty slave
            assertBatch("SELECT /*+ asof_index(empty_m s) */ empty_m.id, s.v, empty_m.ts FROM empty_m ASOF JOIN s ON (k)", "id\tv\tts\n", "ts");
            assertBatch(
                    "SELECT /*+ asof_index(m empty_s) */ m.id, empty_s.v, m.ts FROM m ASOF JOIN empty_s ON m.k1 = empty_s.k",
                    """
                            id\tv\tts
                            1\tnull\t2024-01-01T00:00:05.000000Z
                            2\tnull\t2024-01-01T00:00:06.000000Z
                            3\tnull\t2024-01-01T00:00:07.000000Z
                            4\tnull\t2024-01-01T00:00:08.000000Z
                            5\tnull\t2024-01-01T00:00:09.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT /*+ asof_index(m empty_s) */ m.id, empty_s.k, m.ts FROM m ASOF JOIN empty_s ON m.k1 = empty_s.k",
                    """
                            id\tk\tts
                            1\t\t2024-01-01T00:00:05.000000Z
                            2\t\t2024-01-01T00:00:06.000000Z
                            3\t\t2024-01-01T00:00:07.000000Z
                            4\t\t2024-01-01T00:00:08.000000Z
                            5\t\t2024-01-01T00:00:09.000000Z
                            """,
                    "ts"
            );

            // Right projection with zero right columns (COUNT(*)) and key-only projection
            withQueryEngine(QueryEngine.BATCH, () ->
                    assertQuery("SELECT /*+ asof_index(m s) */ count() c FROM m ASOF JOIN s ON m.k1 = s.k")
                            .noRandomAccess()
                            .sizeMayVary()
                            .returns("c\n5\n")
            );
            assertBatch(
                    "SELECT /*+ asof_index(m s) */ m.id, s.k, m.ts FROM m ASOF JOIN s ON m.k1 = s.k",
                    """
                            id\tk\tts
                            1\tA\t2024-01-01T00:00:05.000000Z
                            2\tA\t2024-01-01T00:00:06.000000Z
                            3\t\t2024-01-01T00:00:07.000000Z
                            4\t\t2024-01-01T00:00:08.000000Z
                            5\tB\t2024-01-01T00:00:09.000000Z
                            """,
                    "ts"
            );
        });
    }

    @Test
    public void testExplainIndexedCoveringAndHintPrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, k2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_post (k SYMBOL INDEX TYPE POSTING, k2 SYMBOL INDEX TYPE POSTING, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_cov (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, extra INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_bmp (k SYMBOL INDEX CAPACITY 32, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_plain (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            withQueryEngine(QueryEngine.BATCH, () -> {
                // Non-covering posting: ASOF & LT
                TestUtils.assertContains(
                        explain("SELECT /*+ asof_index(m s_post) */ m.id, s_post.v FROM m ASOF JOIN s_post ON (k)"),
                        "Asof Join Frame Lookup (Indexed)"
                );
                TestUtils.assertContains(
                        explain("SELECT /*+ asof_index(m s_post) */ m.id, s_post.v FROM m LT JOIN s_post ON (k)"),
                        "Lt Join Frame Lookup (Indexed)"
                );

                // Covering posting: shows covering index detail when all projected columns are covered
                final String covPlan = explain("SELECT /*+ asof_index(m s_cov) */ m.id, s_cov.v FROM m ASOF JOIN s_cov ON (k)");
                TestUtils.assertContains(covPlan, "Asof Join Frame Lookup (Indexed)");
                TestUtils.assertContains(covPlan, "covering index: k");

                // Uncovered extra column or no_covering hint disables covering detail while keeping indexed lookup
                final String uncoveredPlan = explain("SELECT /*+ asof_index(m s_cov) */ m.id, s_cov.extra FROM m ASOF JOIN s_cov ON (k)");
                TestUtils.assertContains(uncoveredPlan, "Asof Join Frame Lookup (Indexed)");
                Assert.assertFalse(uncoveredPlan, uncoveredPlan.contains("covering index:"));

                final String noCovPlan = explain("SELECT /*+ asof_index(m s_cov) no_covering(s_cov) */ m.id, s_cov.v FROM m ASOF JOIN s_cov ON (k)");
                TestUtils.assertContains(noCovPlan, "Asof Join Frame Lookup (Indexed)");
                Assert.assertFalse(noCovPlan, noCovPlan.contains("covering index:"));

                // Bitmap index: ASOF & LT
                TestUtils.assertContains(
                        explain("SELECT /*+ asof_index(m s_bmp) */ m.id, s_bmp.v FROM m ASOF JOIN s_bmp ON (k)"),
                        "Asof Join Frame Lookup (Indexed)"
                );
                TestUtils.assertContains(
                        explain("SELECT /*+ asof_index(m s_bmp) */ m.id, s_bmp.v FROM m LT JOIN s_bmp ON (k)"),
                        "Lt Join Frame Lookup (Indexed)"
                );

                // Unindexed right column stays on non-indexed Frame Lookup
                final String plainPlan = explain("SELECT /*+ asof_index(m s_plain) */ m.id, s_plain.v FROM m ASOF JOIN s_plain ON (k)");
                TestUtils.assertContains(plainPlan, "Asof Join Frame Lookup");
                Assert.assertFalse(plainPlan, plainPlan.contains("(Indexed)"));

                // Hint precedence: asof_linear and asof_dense override asof_index
                final String linearPlan = explain("SELECT /*+ asof_linear(m s_post) asof_index(m s_post) */ m.id, s_post.v FROM m ASOF JOIN s_post ON (k)");
                Assert.assertFalse(linearPlan, linearPlan.contains("(Indexed)"));
                final String densePlan = explain("SELECT /*+ asof_dense(m s_post) asof_index(m s_post) */ m.id, s_post.v FROM m ASOF JOIN s_post ON (k)");
                Assert.assertFalse(densePlan, densePlan.contains("(Indexed)"));

                // Multi-key and unkeyed fall back to non-indexed Frame Lookup
                final String multiKeyPlan = explain("SELECT /*+ asof_index(m s_post) */ m.id, s_post.v FROM m ASOF JOIN s_post ON (k, k2)");
                Assert.assertFalse(multiKeyPlan, multiKeyPlan.contains("(Indexed)"));
                final String unkeyedPlan = explain("SELECT /*+ asof_index(m s_post) */ m.id, s_post.v FROM m ASOF JOIN s_post");
                Assert.assertFalse(unkeyedPlan, unkeyedPlan.contains("(Indexed)"));
            });
        });
    }

    @Test
    public void testLeftKeyTypesSymbolStringVarcharCharAndUtf8() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m (
                        id INT,
                        k_sym SYMBOL,
                        k_str STRING,
                        k_vc VARCHAR,
                        k_ch CHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO s VALUES
                    ('alpha', 1, '2024-01-01T00:00:01.000000Z'),
                    ('',      2, '2024-01-01T00:00:02.000000Z'),
                    (NULL,    3, '2024-01-01T00:00:03.000000Z'),
                    ('é€😀',  4, '2024-01-01T00:00:04.000000Z'),
                    ('z',     5, '2024-01-01T00:00:05.000000Z')
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'alpha', 'alpha', 'alpha', 'z',  '2024-01-01T00:00:10.000000Z'),
                    (2, '',      '',      '',      NULL, '2024-01-01T00:00:11.000000Z'),
                    (3, NULL,    NULL,    NULL,    'x',  '2024-01-01T00:00:12.000000Z'),
                    (4, 'é€😀',  'é€😀',  'é€😀',  'z',  '2024-01-01T00:00:13.000000Z'),
                    (5, 'miss',  'miss',  'miss',  NULL, '2024-01-01T00:00:14.000000Z')
                    """);

            final String[] joinOns = {
                    "m.k_sym = s.k",
                    "m.k_str = s.k",
                    "m.k_vc = s.k"
            };
            for (String on : joinOns) {
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, s.v, m.ts FROM m ASOF JOIN s ON " + on,
                        "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON " + on,
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, s.v, m.ts FROM m LT JOIN s ON " + on,
                        "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON " + on,
                        "Lt Join Frame Lookup (Indexed)"
                );
            }

            // Cast CHAR and STRING keys through a left projection subquery (exercises dynamic SymbolTable)
            final String[] leftKeyExprs = {
                    "k_ch::SYMBOL",
                    "k_ch::VARCHAR",
                    "k_ch::STRING",
                    "k_str::SYMBOL"
            };
            for (String keyExpr : leftKeyExprs) {
                assertIndexedMatchesUnhinted(
                        "SELECT x.id, s.v, x.ts FROM (SELECT id, " + keyExpr + " AS k, ts FROM m) x ASOF JOIN s ON x.k = s.k",
                        "SELECT /*+ asof_index(x s) */ x.id, s.v, x.ts FROM (SELECT id, " + keyExpr + " AS k, ts FROM m) x ASOF JOIN s ON x.k = s.k",
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT x.id, s.v, x.ts FROM (SELECT id, " + keyExpr + " AS k, ts FROM m) x LT JOIN s ON x.k = s.k",
                        "SELECT /*+ asof_index(x s) */ x.id, s.v, x.ts FROM (SELECT id, " + keyExpr + " AS k, ts FROM m) x LT JOIN s ON x.k = s.k",
                        "Lt Join Frame Lookup (Indexed)"
                );
            }

            // Direct CHAR = SYMBOL join without cast is rejected on both engines
            assertSupportErrorOnBothEngines(
                    "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON m.k_ch = s.k",
                    77,
                    "join column type mismatch"
            );
        });
    }

    @Test
    public void testMixedTimestampMicroAndNanoPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m_ns (id INT, k SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_us (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m_us (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_ns (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");

            // Slave in us: row at 1000us (1_000_000ns) and row at 2000us (2_000_000ns)
            execute("""
                    INSERT INTO s_us VALUES
                    ('A', 10, '2024-01-01T00:00:00.001000Z'),
                    ('A', 20, '2024-01-01T00:00:00.002000Z')
                    """);
            // Master in ns probing sub-microsecond boundaries around 1000us and 2000us
            execute("""
                    INSERT INTO m_ns VALUES
                    (1, 'A', '2024-01-01T00:00:00.000999999Z'),
                    (2, 'A', '2024-01-01T00:00:00.001000000Z'),
                    (3, 'A', '2024-01-01T00:00:00.001000001Z'),
                    (4, 'A', '2024-01-01T00:00:00.001000500Z'),
                    (5, 'A', '2024-01-01T00:00:00.002000000Z'),
                    (6, 'A', '2024-01-01T00:00:00.002000500Z')
                    """);

            // Master ns x Slave us: ASOF, LT, and sub-microsecond tolerances
            assertBatch(
                    "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v, m_ns.ts FROM m_ns ASOF JOIN s_us ON (k)",
                    """
                            id\tv\tts
                            1\tnull\t2024-01-01T00:00:00.000999999Z
                            2\t10\t2024-01-01T00:00:00.001000000Z
                            3\t10\t2024-01-01T00:00:00.001000001Z
                            4\t10\t2024-01-01T00:00:00.001000500Z
                            5\t20\t2024-01-01T00:00:00.002000000Z
                            6\t20\t2024-01-01T00:00:00.002000500Z
                            """,
                    "ts"
            );
            // LT: 1000.000us (id=2) does NOT match 1000us, while 1000.001us (id=3) and 1000.500us (id=4) DO match 1000us!
            assertBatch(
                    "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v, m_ns.ts FROM m_ns LT JOIN s_us ON (k)",
                    """
                            id\tv\tts
                            1\tnull\t2024-01-01T00:00:00.000999999Z
                            2\tnull\t2024-01-01T00:00:00.001000000Z
                            3\t10\t2024-01-01T00:00:00.001000001Z
                            4\t10\t2024-01-01T00:00:00.001000500Z
                            5\t10\t2024-01-01T00:00:00.002000000Z
                            6\t20\t2024-01-01T00:00:00.002000500Z
                            """,
                    "ts"
            );
            for (String tol : new String[]{"1n", "499n", "500n", "501n", "1U"}) {
                assertIndexedMatchesUnhinted(
                        "SELECT m_ns.id, s_us.v, m_ns.ts FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE " + tol,
                        "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v, m_ns.ts FROM m_ns ASOF JOIN s_us ON (k) TOLERANCE " + tol,
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT m_ns.id, s_us.v, m_ns.ts FROM m_ns LT JOIN s_us ON (k) TOLERANCE " + tol,
                        "SELECT /*+ asof_index(m_ns s_us) */ m_ns.id, s_us.v, m_ns.ts FROM m_ns LT JOIN s_us ON (k) TOLERANCE " + tol,
                        "Lt Join Frame Lookup (Indexed)"
                );
            }

            // Master us x Slave ns: sub-microsecond slave timestamps
            execute("""
                    INSERT INTO s_ns VALUES
                    ('A', 100, '2024-01-01T00:00:00.000999500Z'),
                    ('A', 200, '2024-01-01T00:00:00.001000000Z'),
                    ('A', 300, '2024-01-01T00:00:00.001000500Z')
                    """);
            execute("""
                    INSERT INTO m_us VALUES
                    (1, 'A', '2024-01-01T00:00:00.001000Z'),
                    (2, 'A', '2024-01-01T00:00:00.002000Z')
                    """);
            for (String tol : new String[]{"", " TOLERANCE 1n", " TOLERANCE 499n", " TOLERANCE 500n", " TOLERANCE 1U"}) {
                assertIndexedMatchesUnhinted(
                        "SELECT m_us.id, s_ns.v, m_us.ts FROM m_us ASOF JOIN s_ns ON (k)" + tol,
                        "SELECT /*+ asof_index(m_us s_ns) */ m_us.id, s_ns.v, m_us.ts FROM m_us ASOF JOIN s_ns ON (k)" + tol,
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT m_us.id, s_ns.v, m_us.ts FROM m_us LT JOIN s_ns ON (k)" + tol,
                        "SELECT /*+ asof_index(m_us s_ns) */ m_us.id, s_ns.v, m_us.ts FROM m_us LT JOIN s_ns ON (k)" + tol,
                        "Lt Join Frame Lookup (Indexed)"
                );
            }
        });
    }

    @Test
    public void testNullKeysColumnTopAndAllNullPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, NULL, '2024-01-01T12:00:00.000000Z'),
                    (2, 'A',  '2024-01-01T12:00:00.000000Z'),
                    (3, NULL, '2024-01-02T01:30:00.000000Z'),
                    (4, NULL, '2024-01-02T03:30:00.000000Z'),
                    (5, 'A',  '2024-01-02T04:00:00.000000Z'),
                    (6, NULL, '2024-01-03T02:00:00.000000Z')
                    """);

            final String[][] addColSqls = {
                    {"ALTER TABLE %s ADD COLUMN k SYMBOL INDEX TYPE POSTING"},
                    {"ALTER TABLE %s ADD COLUMN k SYMBOL", "ALTER TABLE %s ALTER COLUMN k ADD INDEX TYPE POSTING INCLUDE (v, ts)"},
                    {"ALTER TABLE %s ADD COLUMN k SYMBOL INDEX CAPACITY 32"}
            };

            for (int i = 0; i < addColSqls.length; i++) {
                final String tbl = "s_top_" + i;
                execute("CREATE TABLE " + tbl + " (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                // Partition 1 (Day 1): ALL rows exist before k is added -> IndexBwdNullReader partition!
                // Partition 2 (Day 2): first 2 rows exist before k is added -> columnTop = 2!
                execute("INSERT INTO " + tbl + " VALUES "
                        + "(10, '2024-01-01T01:00:00.000000Z'),"
                        + "(20, '2024-01-01T02:00:00.000000Z'),"
                        + "(30, '2024-01-02T01:00:00.000000Z'),"
                        + "(40, '2024-01-02T01:15:00.000000Z')");
                for (String ddl : addColSqls[i]) {
                    execute(String.format(ddl, tbl));
                }
                // Append after columnTop in Day 2 (explicit NULL + 'A') and Day 3 (normal partition)
                execute("INSERT INTO " + tbl + " VALUES "
                        + "(50, '2024-01-02T02:00:00.000000Z', 'A'),"
                        + "(60, '2024-01-02T03:00:00.000000Z', NULL),"
                        + "(70, '2024-01-03T01:00:00.000000Z', 'A')");

                final String expected = """
                        id\tk\tv\tts
                        1\t\t20\t2024-01-01T12:00:00.000000Z
                        2\tA\tnull\t2024-01-01T12:00:00.000000Z
                        3\t\t40\t2024-01-02T01:30:00.000000Z
                        4\t\t60\t2024-01-02T03:30:00.000000Z
                        5\tA\t50\t2024-01-02T04:00:00.000000Z
                        6\t\t60\t2024-01-03T02:00:00.000000Z
                        """;
                final String asofSql = "SELECT /*+ asof_index(m " + tbl + ") */ m.id, m.k, " + tbl + ".v, m.ts FROM m ASOF JOIN " + tbl + " ON (k)";
                final String ltSql = "SELECT /*+ asof_index(m " + tbl + ") */ m.id, m.k, " + tbl + ".v, m.ts FROM m LT JOIN " + tbl + " ON (k)";
                assertBatch(asofSql, expected, "ts");
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, m.k, " + tbl + ".v, m.ts FROM m ASOF JOIN " + tbl + " ON (k)",
                        asofSql,
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, m.k, " + tbl + ".v, m.ts FROM m LT JOIN " + tbl + " ON (k)",
                        ltSql,
                        "Lt Join Frame Lookup (Indexed)"
                );
            }
        });
    }

    @Test
    public void testParallelMultiWorkerAndSerialEquivalenceWithSparseGens() throws Exception {
        // 1. WAL + O3 sparse gens with covering posting index (verifies pre-freeze sparse-gen priming under -ea!)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m_wal (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE s_wal (k SYMBOL INDEX TYPE POSTING INCLUDE (v, lbl, ts), v LONG, lbl VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            execute("""
                    INSERT INTO s_wal
                    SELECT
                        concat('K', (x % 32)::INT)::SYMBOL,
                        x * 10,
                        concat('val_', x),
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L * 60)
                    FROM long_sequence(5_000)
                    """);
            drainWalQueue();
            // O3 commits into existing partitions to produce sparse posting generations!
            execute("""
                    INSERT INTO s_wal
                    SELECT
                        concat('K', (x % 16)::INT)::SYMBOL,
                        x * 100 + 7,
                        concat('o3_', x),
                        timestamp_sequence('2024-01-01T00:00:30.000000Z', 1_000_000L * 120)
                    FROM long_sequence(1_000)
                    """);
            drainWalQueue();
            execute("""
                    INSERT INTO m_wal
                    SELECT
                        x::INT,
                        CASE WHEN x % 37 = 0 THEN NULL WHEN x % 35 = 0 THEN 'NO_MATCH' ELSE concat('K', (x % 32)::INT) END::SYMBOL,
                        timestamp_sequence('2024-01-01T00:00:15.000000Z', 1_000_000L * 45)
                    FROM long_sequence(6_000)
                    """);
            drainWalQueue();

            assertIndexedMatchesUnhinted(
                    "SELECT m_wal.id, s_wal.v, s_wal.lbl, m_wal.ts FROM m_wal ASOF JOIN s_wal ON (k) TOLERANCE 1h",
                    "SELECT /*+ asof_index(m_wal s_wal) */ m_wal.id, s_wal.v, s_wal.lbl, m_wal.ts FROM m_wal ASOF JOIN s_wal ON (k) TOLERANCE 1h",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT m_wal.id, s_wal.v, s_wal.lbl, m_wal.ts FROM m_wal LT JOIN s_wal ON (k) TOLERANCE 1h",
                    "SELECT /*+ asof_index(m_wal s_wal) */ m_wal.id, s_wal.v, s_wal.lbl, m_wal.ts FROM m_wal LT JOIN s_wal ON (k) TOLERANCE 1h",
                    "Lt Join Frame Lookup (Indexed)"
            );
        });

        // 2. Multi-worker parallel (4 workers) and single-thread (1 worker) equivalence across Native + Parquet + Covering + Bitmap
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE mp (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE sp_cov (k SYMBOL INDEX TYPE POSTING INCLUDE (v, lbl, ts), v LONG, lbl VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE sp_bmp (k SYMBOL INDEX CAPACITY 128, v LONG, lbl VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);

            engine.execute("""
                    INSERT INTO sp_cov
                    SELECT
                        concat('S', (x % 40)::INT)::SYMBOL,
                        x * 3,
                        concat('p_', x),
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L * 30)
                    FROM long_sequence(12_000)
                    """, context);
            // O3 insert into sp_cov to create sparse gens read concurrently by 4 workers
            engine.execute("""
                    INSERT INTO sp_cov
                    SELECT
                        concat('S', (x % 20)::INT)::SYMBOL,
                        x * 11,
                        concat('o3_', x),
                        timestamp_sequence('2024-01-01T00:00:15.000000Z', 1_000_000L * 90)
                    FROM long_sequence(2_000)
                    """, context);
            engine.execute("INSERT INTO sp_bmp SELECT k, v, lbl, ts FROM sp_cov", context);
            // Mix Parquet (Day 1 & Day 2) and Native (Day 3+) partitions
            engine.execute("ALTER TABLE sp_cov CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", context);
            engine.execute("ALTER TABLE sp_bmp CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", context);

            engine.execute("""
                    INSERT INTO mp
                    SELECT
                        x::INT,
                        CASE WHEN x % 41 = 0 THEN 'MISS' ELSE concat('S', (x % 40)::INT) END::SYMBOL,
                        timestamp_sequence('2024-01-01T00:00:10.000000Z', 1_000_000L * 25)
                    FROM long_sequence(15_000)
                    """, context);

            final String[][] pairs = {
                    {
                            "SELECT mp.id, sp_cov.v, sp_cov.lbl FROM mp ASOF JOIN sp_cov ON (k) TOLERANCE 2h",
                            "SELECT /*+ asof_index(mp sp_cov) */ mp.id, sp_cov.v, sp_cov.lbl FROM mp ASOF JOIN sp_cov ON (k) TOLERANCE 2h"
                    },
                    {
                            "SELECT mp.id, sp_cov.v, sp_cov.lbl FROM mp LT JOIN sp_cov ON (k) TOLERANCE 2h",
                            "SELECT /*+ asof_index(mp sp_cov) no_covering(sp_cov) */ mp.id, sp_cov.v, sp_cov.lbl FROM mp LT JOIN sp_cov ON (k) TOLERANCE 2h"
                    },
                    {
                            "SELECT mp.id, sp_bmp.v, sp_bmp.lbl FROM mp ASOF JOIN sp_bmp ON (k)",
                            "SELECT /*+ asof_index(mp sp_bmp) */ mp.id, sp_bmp.v, sp_bmp.lbl FROM mp ASOF JOIN sp_bmp ON (k)"
                    },
                    {
                            "SELECT mp.id, sp_bmp.v, sp_bmp.lbl FROM mp LT JOIN sp_bmp ON (k) TOLERANCE 30m",
                            "SELECT /*+ asof_index(mp sp_bmp) */ mp.id, sp_bmp.v, sp_bmp.lbl FROM mp LT JOIN sp_bmp ON (k) TOLERANCE 30m"
                    }
            };

            final StringSink refSink = new StringSink();
            final StringSink idxSink = new StringSink();
            final StringSink planSink = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                for (String[] pair : pairs) {
                    planSink.clear();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + pair[1], planSink);
                    TestUtils.assertContains(planSink, "Frame Lookup (Indexed)");

                    refSink.clear();
                    idxSink.clear();
                    TestUtils.printSql(compiler, context, pair[0], refSink);
                    TestUtils.printSql(compiler, context, pair[1], idxSink);
                    TestUtils.assertEquals(refSink, idxSink);
                }
            });
        });

        // 3. Single-thread (serial) execution with 0 worker helpers
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE ms (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE ss (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO ss
                    SELECT concat('K', (x % 10)::INT)::SYMBOL, x, timestamp_sequence('2024-01-01', 1_000_000L * 60)
                    FROM long_sequence(1_000)
                    """, context);
            engine.execute("""
                    INSERT INTO ms
                    SELECT x::INT, concat('K', (x % 10)::INT)::SYMBOL, timestamp_sequence('2024-01-01T00:00:30.000000Z', 1_000_000L * 60)
                    FROM long_sequence(500)
                    """, context);
            final StringSink refSink = new StringSink();
            final StringSink idxSink = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                TestUtils.printSql(compiler, context, "SELECT ms.id, ss.v FROM ms ASOF JOIN ss ON (k)", refSink);
                TestUtils.printSql(compiler, context, "SELECT /*+ asof_index(ms ss) */ ms.id, ss.v FROM ms ASOF JOIN ss ON (k)", idxSink);
                TestUtils.assertEquals(refSink, idxSink);
            });
        });
    }

    @Test
    public void testParquetSelectiveRowGroupDecodeAndCoveringZeroDecode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_post (k SYMBOL INDEX TYPE POSTING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s_cov (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            // Create 20 daily partitions (20 Parquet row groups) where 'RARE_A' only appears in Day 2
            // and 'RARE_B' only appears in Day 15.
            for (int day = 1; day <= 20; day++) {
                final String dayStr = String.format("2024-01-%02d", day);
                execute("INSERT INTO s_post SELECT 'COMMON', x + " + (day * 10_000L)
                        + ", timestamp_sequence('" + dayStr + "T00:00:00.000000Z', 1_000_000L) FROM long_sequence(500)");
                if (day == 2) {
                    execute("INSERT INTO s_post VALUES ('RARE_A', 2222L, '2024-01-02T12:00:00.000000Z')");
                }
                if (day == 15) {
                    execute("INSERT INTO s_post VALUES ('RARE_B', 1515L, '2024-01-15T12:00:00.000000Z')");
                }
            }
            execute("INSERT INTO s_cov SELECT k, v, ts FROM s_post");

            // Convert all 20 partitions to Parquet
            final StringBuilder partList = new StringBuilder();
            for (int day = 1; day <= 20; day++) {
                if (day > 1) {
                    partList.append(", ");
                }
                partList.append(String.format("'2024-01-%02d'", day));
            }
            execute("ALTER TABLE s_post CONVERT PARTITION TO PARQUET LIST " + partList);
            execute("ALTER TABLE s_cov CONVERT PARTITION TO PARQUET LIST " + partList);

            // Probe near Day 18 (middle of Day 18 row group -> boundary RG) and Day 20!
            // Row 4 ('COMMON' at Day 18 00:03:00.500Z) hits directly inside the boundary RG (x = 181 -> 180_181).
            execute("""
                    INSERT INTO m VALUES
                    (1, 'RARE_A', '2024-01-18T00:03:00.000000Z'),
                    (2, 'COMMON', '2024-01-18T00:03:00.500000Z'),
                    (3, 'RARE_B', '2024-01-20T00:03:00.000000Z'),
                    (4, 'NEVER',  '2024-01-20T00:05:00.000000Z')
                    """);

            final String expected = """
                    id\tk\tv\tts
                    1\tRARE_A\t2222\t2024-01-18T00:03:00.000000Z
                    2\tCOMMON\t180181\t2024-01-18T00:03:00.500000Z
                    3\tRARE_B\t1515\t2024-01-20T00:03:00.000000Z
                    4\tNEVER\tnull\t2024-01-20T00:05:00.000000Z
                    """;

            // 1. Non-covering POSTING on Parquet: skips intermediate empty-key row groups (far fewer decodes than 20 RGs!)
            final String postSql = "SELECT /*+ asof_index(m s_post) */ m.id, m.k, s_post.v, m.ts FROM m ASOF JOIN s_post ON (k)";
            assertBatch(postSql, expected, "ts");
            withQueryEngine(QueryEngine.BATCH, () -> {
                final long decodes = measureFrameDecodes(postSql);
                Assert.assertTrue("expected selective Parquet decodes << 20, got " + decodes, decodes > 0 && decodes <= 8);
            });

            // 2. Covering POSTING INCLUDE (v, ts) on Parquet: ZERO Parquet decodes for BOTH ASOF and LT!
            final String covAsofSql = "SELECT /*+ asof_index(m s_cov) */ m.id, m.k, s_cov.v, m.ts FROM m ASOF JOIN s_cov ON (k)";
            final String covLtSql = "SELECT /*+ asof_index(m s_cov) */ m.id, m.k, s_cov.v, m.ts FROM m LT JOIN s_cov ON (k)";
            assertBatch(covAsofSql, expected, "ts");
            assertBatch(covLtSql, expected, "ts");
            withQueryEngine(QueryEngine.BATCH, () -> {
                final long asofDecodes = measureFrameDecodes(covAsofSql);
                final long ltDecodes = measureFrameDecodes(covLtSql);
                Assert.assertEquals("covering ASOF on Parquet must decode 0 row groups", 0L, asofDecodes);
                Assert.assertEquals("covering LT on Parquet must decode 0 row groups", 0L, ltDecodes);
            });
        });
    }

    @Test
    public void testQueryReuseBindVariablesCancellationMemoryLimitAndSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                    ('A', 10, '2024-01-01T00:00:01.000000Z'),
                    ('B', 20, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', '2024-01-01T00:00:05.000000Z'),
                    (2, 'B', '2024-01-01T00:00:06.000000Z')
                    """);

            // 1. Factory reuse across INSERT, TRUNCATE, and bind variable updates
            final String bindSql = "SELECT /*+ asof_index(m s) */ m.id, s.v FROM m ASOF JOIN s ON (k) WHERE m.id >= $1";
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select(bindSql)) {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);
                    assertFactory("id\tv\n1\t10\n2\t20\n", factory);

                    bindVariableService.clear();
                    bindVariableService.setInt(0, 2);
                    assertFactory("id\tv\n2\t20\n", factory);

                    execute("INSERT INTO s VALUES ('B', 25, '2024-01-01T00:00:05.000000Z')");
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);
                    assertFactory("id\tv\n1\t10\n2\t25\n", factory);

                    execute("TRUNCATE TABLE s");
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 1);
                    assertFactory("id\tv\n1\tnull\n2\tnull\n", factory);
                }
            });

            // Re-populate for SQL contexts, cancellation, and memory limit tests
            execute("""
                    INSERT INTO s
                    SELECT concat('K', (x % 16)::INT)::SYMBOL, x::INT, timestamp_sequence('2024-01-01', 1_000_000L * 10)
                    FROM long_sequence(2_000)
                    """);
            execute("TRUNCATE TABLE m");
            execute("""
                    INSERT INTO m
                    SELECT x::INT, concat('K', (x % 16)::INT)::SYMBOL, timestamp_sequence('2024-01-01T00:00:05.000000Z', 1_000_000L * 10)
                    FROM long_sequence(2_000)
                    """);

            // 2. SQL contexts: CTE, subquery, GROUP BY, ORDER BY, positive & negative LIMIT, UNION ALL, SAMPLE BY
            final String[][] contextPairs = {
                    {
                            "WITH j AS (SELECT m.k, s.v, m.ts FROM m ASOF JOIN s ON (k)) SELECT k, sum(v) total FROM j GROUP BY k ORDER BY k",
                            "WITH j AS (SELECT /*+ asof_index(m s) */ m.k, s.v, m.ts FROM m ASOF JOIN s ON (k)) SELECT k, sum(v) total FROM j GROUP BY k ORDER BY k",
                            "Asof Join Frame Lookup (Indexed)"
                    },
                    {
                            "SELECT * FROM (SELECT m.id, s.v, m.ts FROM m LT JOIN s ON (k)) ORDER BY id DESC LIMIT 10",
                            "SELECT * FROM (SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON (k)) ORDER BY id DESC LIMIT 10",
                            "Lt Join Frame Lookup (Indexed)"
                    },
                    {
                            "SELECT m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) LIMIT -5",
                            "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) LIMIT -5",
                            "Asof Join Frame Lookup (Indexed)"
                    },
                    {
                            "SELECT m.ts, sum(s.v) sv FROM m ASOF JOIN s ON (k) SAMPLE BY 5m",
                            "SELECT /*+ asof_index(m s) */ m.ts, sum(s.v) sv FROM m ASOF JOIN s ON (k) SAMPLE BY 5m",
                            "Asof Join Frame Lookup (Indexed)"
                    },
                    {
                            "SELECT m.id, s.v FROM m ASOF JOIN s ON (k) WHERE m.id <= 5 UNION ALL SELECT m.id, s.v FROM m LT JOIN s ON (k) WHERE m.id <= 5",
                            "SELECT /*+ asof_index(m s) */ m.id, s.v FROM m ASOF JOIN s ON (k) WHERE m.id <= 5 UNION ALL SELECT /*+ asof_index(m s) */ m.id, s.v FROM m LT JOIN s ON (k) WHERE m.id <= 5",
                            "Asof Join Frame Lookup (Indexed)"
                    }
            };
            for (String[] pair : contextPairs) {
                assertIndexedMatchesUnhinted(pair[0], pair[1], pair[2]);
            }
            assertBatch(
                    contextPairs[4][1],
                    """
                            id\tv
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            5\t5
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            5\t5
                            """,
                    null
            );

            // 3. Circuit breaker cancellation mid-execution + clean subsequent run
            final String cancelSql = "SELECT /*+ asof_index(m s) */ count() c FROM m ASOF JOIN s ON (k)";
            final SqlExecutionContextImpl ctx = (SqlExecutionContextImpl) sqlExecutionContext;
            final SqlExecutionCircuitBreaker originalBreaker = ctx.getCircuitBreaker();
            final TripAtCheckCircuitBreaker tripping = new TripAtCheckCircuitBreaker(originalBreaker, 1);
            withQueryEngine(QueryEngine.BATCH, () -> {
                try (RecordCursorFactory factory = select(cancelSql)) {
                    boolean interrupted = false;
                    tripping.arm(1);
                    ctx.with(tripping);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        interrupted = true;
                    } finally {
                        ctx.with(originalBreaker);
                    }
                    Assert.assertTrue("expected circuit breaker interruption", interrupted);
                    // Factory and table remain usable after cancellation
                    assertFactory("c\n2000\n", factory);
                }
            });

            // 4. Memory limit enforcement on Parquet non-covering indexed ASOF (OOM leaves zero leaks)
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final String oomSql = "SELECT /*+ asof_index(m s) no_covering(s) */ m.id, s.v FROM m ASOF JOIN s ON (k)";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128);
            try {
                withQueryEngine(QueryEngine.BATCH, () -> {
                    boolean failedOom = false;
                    try (RecordCursorFactory factory = select(oomSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM error, got: " + e.getMessage(), e.isOutOfMemory());
                        failedOom = true;
                    }
                    Assert.assertTrue("expected OOM failure under 128-byte limit", failedOom);
                });
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            // Connection & table still work cleanly after OOM
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, s.v FROM m ASOF JOIN s ON (k)",
                    oomSql,
                    "Asof Join Frame Lookup (Indexed)"
            );
        });
    }

    @Test
    public void testSlaveResidualFilterAndProjectedRightExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING, v INT, lbl VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO s VALUES
                    ('A', 5,   'low',  '2024-01-01T00:00:01.000000Z'),
                    ('A', 20,  'good', '2024-01-01T00:00:02.000000Z'),
                    ('A', 3,   'skip', '2024-01-01T00:00:03.000000Z'),
                    ('B', 100, 'ok',   '2024-01-01T00:00:04.000000Z'),
                    ('B', 2,   'bad',  '2024-01-02T00:00:01.000000Z'),
                    ('A', 40,  'top',  '2024-01-02T00:00:05.000000Z')
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', '2024-01-01T00:00:04.000000Z'),
                    (2, 'B', '2024-01-02T00:00:02.000000Z'),
                    (3, 'A', '2024-01-02T00:00:05.000000Z'),
                    (4, 'A', '2024-01-02T00:00:06.000000Z')
                    """);

            // 1. Slave residual WHERE filter on Native
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v, r.lbl, m.ts FROM m ASOF JOIN (SELECT * FROM s WHERE v > 10) r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v, r.lbl, m.ts FROM m ASOF JOIN (SELECT * FROM s WHERE v > 10) r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v, r.lbl, m.ts FROM m LT JOIN (SELECT * FROM s WHERE v > 10) r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v, r.lbl, m.ts FROM m LT JOIN (SELECT * FROM s WHERE v > 10) r ON (k)",
                    "Lt Join Frame Lookup (Indexed)"
            );

            // 2. Computed right projections (projectedTable) + slave residual filter
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v2, r.lbl2, m.ts FROM m ASOF JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v2, r.lbl2, m.ts FROM m ASOF JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v2, r.lbl2, m.ts FROM m LT JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v2, r.lbl2, m.ts FROM m LT JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "Lt Join Frame Lookup (Indexed)"
            );

            // 3. Same queries over Parquet partitions (verifying dictionary filter + residual evaluation)
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v, r.lbl, m.ts FROM m ASOF JOIN (SELECT * FROM s WHERE lbl = 'good' OR lbl = 'ok') r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v, r.lbl, m.ts FROM m ASOF JOIN (SELECT * FROM s WHERE lbl = 'good' OR lbl = 'ok') r ON (k)",
                    "Asof Join Frame Lookup (Indexed)"
            );
            assertIndexedMatchesUnhinted(
                    "SELECT m.id, r.v2, r.lbl2, m.ts FROM m LT JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "SELECT /*+ asof_index(m r) */ m.id, r.v2, r.lbl2, m.ts FROM m LT JOIN (SELECT ts, k, v * 2 + 1 AS v2, concat(lbl, '_p') AS lbl2 FROM s WHERE v >= 10) r ON (k)",
                    "Lt Join Frame Lookup (Indexed)"
            );
        });
    }

    @Test
    public void testToleranceBoundariesAndUnderflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO s VALUES
                    ('A', 1, '1970-01-01T00:00:00.000001Z'),
                    ('A', 2, '2024-01-01T00:00:00.000000Z'),
                    ('A', 3, '2024-01-01T00:00:05.000000Z'),
                    ('A', 4, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO m VALUES
                    (1, 'A', '1970-01-01T00:00:00.000002Z'),
                    (2, 'A', '2024-01-01T00:00:00.000000Z'),
                    (3, 'A', '2024-01-01T00:00:00.000001Z'),
                    (4, 'A', '2024-01-01T00:00:00.000002Z'),
                    (5, 'A', '2024-01-01T00:00:05.000000Z'),
                    (6, 'A', '2024-01-01T00:00:10.000000Z'),
                    (7, 'A', '2024-01-01T00:00:10.000001Z'),
                    (8, 'A', '2024-01-03T00:00:00.000000Z')
                    """);

            // Zero tolerance is rejected on both engines
            assertSupportErrorOnBothEngines(
                    "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) TOLERANCE 0U",
                    82,
                    "zero is not a valid tolerance value"
            );
            assertSupportErrorOnBothEngines(
                    "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON (k) TOLERANCE 0U",
                    80,
                    "zero is not a valid tolerance value"
            );

            // Smallest valid microsecond tolerance (1U): boundary inclusion (diff == 1U) vs exclusion (diff == 2U)
            assertBatch(
                    "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) TOLERANCE 1U",
                    """
                            id\tv\tts
                            1\t1\t1970-01-01T00:00:00.000002Z
                            2\t2\t2024-01-01T00:00:00.000000Z
                            3\t2\t2024-01-01T00:00:00.000001Z
                            4\tnull\t2024-01-01T00:00:00.000002Z
                            5\t3\t2024-01-01T00:00:05.000000Z
                            6\tnull\t2024-01-01T00:00:10.000000Z
                            7\tnull\t2024-01-01T00:00:10.000001Z
                            8\tnull\t2024-01-03T00:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON (k) TOLERANCE 1U",
                    """
                            id\tv\tts
                            1\t1\t1970-01-01T00:00:00.000002Z
                            2\tnull\t2024-01-01T00:00:00.000000Z
                            3\t2\t2024-01-01T00:00:00.000001Z
                            4\tnull\t2024-01-01T00:00:00.000002Z
                            5\tnull\t2024-01-01T00:00:05.000000Z
                            6\tnull\t2024-01-01T00:00:10.000000Z
                            7\tnull\t2024-01-01T00:00:10.000001Z
                            8\tnull\t2024-01-03T00:00:00.000000Z
                            """,
                    "ts"
            );

            // Tolerance 1U, 5s, 1d, and huge tolerance that would underflow Long.MIN_VALUE if unguarded
            for (String tol : new String[]{"1U", "5s", "1d", "100000000d"}) {
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) TOLERANCE " + tol,
                        "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m ASOF JOIN s ON (k) TOLERANCE " + tol,
                        "Asof Join Frame Lookup (Indexed)"
                );
                assertIndexedMatchesUnhinted(
                        "SELECT m.id, s.v, m.ts FROM m LT JOIN s ON (k) TOLERANCE " + tol,
                        "SELECT /*+ asof_index(m s) */ m.id, s.v, m.ts FROM m LT JOIN s ON (k) TOLERANCE " + tol,
                        "Lt Join Frame Lookup (Indexed)"
                );
            }
        });
    }

    @Test
    public void testSelfJoinAndDualAsofIndexMultiWorker() throws Exception {
        // 1. Exact hand-verified self-join and dual ASOF_INDEX join against the same indexed table
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s_small (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v INT, extra VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m_small (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s_small VALUES
                    ('A', 10, 'e1', '2024-01-01T00:00:01.000000Z'),
                    ('B', 20, 'e2', '2024-01-01T00:00:02.000000Z'),
                    ('A', 30, 'e3', '2024-01-02T00:00:01.000000Z'),
                    ('B', 40, 'e4', '2024-01-02T00:00:02.000000Z')
                    """);
            execute("""
                    INSERT INTO m_small VALUES
                    (1, 'A', '2024-01-02T00:00:01.000000Z'),
                    (2, 'B', '2024-01-02T00:00:03.000000Z')
                    """);

            assertBatch(
                    "SELECT /*+ asof_index(l r) */ l.k, l.v lv, r.v rv, r.extra FROM s_small l LT JOIN s_small r ON (k)",
                    """
                            k\tlv\trv\textra
                            A\t10\tnull\t
                            B\t20\tnull\t
                            A\t30\t10\te1
                            B\t40\t20\te2
                            """,
                    null
            );
            assertBatch(
                    "SELECT /*+ asof_index(m_small r1 r2) */ m_small.id, r1.v v1, r2.v v2 FROM m_small ASOF JOIN s_small r1 ON (k) LT JOIN s_small r2 ON (k)",
                    """
                            id\tv1\tv2
                            1\t30\t10
                            2\t40\t40
                            """,
                    null
            );
        });

        // 2. Multi-worker (4 workers) self-joins and dual ASOF_INDEX joins across Native and Parquet,
        //    covering and non-covering: verifies dedicated private TableReader isolation with zero freeze/warm races.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING INCLUDE (v, ts), v LONG, extra VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);

            engine.execute("""
                    INSERT INTO s
                    SELECT
                        concat('K', (x % 32)::INT)::SYMBOL,
                        x * 5,
                        concat('ex_', x),
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L * 60)
                    FROM long_sequence(8_000)
                    """, context);
            // O3 insert into s so multiple posting generations exist across partitions
            engine.execute("""
                    INSERT INTO s
                    SELECT
                        concat('K', (x % 16)::INT)::SYMBOL,
                        x * 13,
                        concat('o3_', x),
                        timestamp_sequence('2024-01-01T00:00:30.000000Z', 1_000_000L * 180)
                    FROM long_sequence(1_500)
                    """, context);
            engine.execute("""
                    INSERT INTO m
                    SELECT
                        x::INT,
                        CASE WHEN x % 33 = 0 THEN 'MISS' ELSE concat('K', (x % 32)::INT) END::SYMBOL,
                        timestamp_sequence('2024-01-01T00:00:20.000000Z', 1_000_000L * 60)
                    FROM long_sequence(8_000)
                    """, context);

            final String[][] queries = {
                    {
                            "SELECT l.k, l.v lv, r.v rv FROM s l ASOF JOIN s r ON (k)",
                            "SELECT /*+ asof_index(l r) */ l.k, l.v lv, r.v rv FROM s l ASOF JOIN s r ON (k)",
                            "1"
                    },
                    {
                            "SELECT l.k, l.v lv, r.v rv FROM s l LT JOIN s r ON (k)",
                            "SELECT /*+ asof_index(l r) */ l.k, l.v lv, r.v rv FROM s l LT JOIN s r ON (k)",
                            "1"
                    },
                    {
                            "SELECT l.k, l.v lv, r.extra FROM s l ASOF JOIN s r ON (k)",
                            "SELECT /*+ asof_index(l r) */ l.k, l.v lv, r.extra FROM s l ASOF JOIN s r ON (k)",
                            "1"
                    },
                    {
                            "SELECT l.k, l.v lv, r.v rv FROM s l LT JOIN s r ON (k) TOLERANCE 1h",
                            "SELECT /*+ asof_index(l r) no_covering(r) */ l.k, l.v lv, r.v rv FROM s l LT JOIN s r ON (k) TOLERANCE 1h",
                            "1"
                    },
                    {
                            "SELECT m.id, r1.v v1, r2.extra e2 FROM m ASOF JOIN s r1 ON (k) TOLERANCE 2h ASOF JOIN s r2 ON (k)",
                            "SELECT /*+ asof_index(m r1 r2) */ m.id, r1.v v1, r2.extra e2 FROM m ASOF JOIN s r1 ON (k) TOLERANCE 2h ASOF JOIN s r2 ON (k)",
                            "2"
                    },
                    {
                            "SELECT m.id, r1.v v1, r2.v v2 FROM m ASOF JOIN s r1 ON (k) LT JOIN s r2 ON (k) TOLERANCE 30m",
                            "SELECT /*+ asof_index(m r1 r2) */ m.id, r1.v v1, r2.v v2 FROM m ASOF JOIN s r1 ON (k) LT JOIN s r2 ON (k) TOLERANCE 30m",
                            "2"
                    }
            };

            final StringSink planSink = new StringSink();
            final StringSink refSink = new StringSink();
            final StringSink idxSink = new StringSink();
            for (int phase = 0; phase < 2; phase++) {
                if (phase == 1) {
                    engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'", context);
                }
                withQueryEngine(QueryEngine.BATCH, context, () -> {
                    for (String[] q : queries) {
                        planSink.clear();
                        TestUtils.printSql(compiler, context, "EXPLAIN " + q[1], planSink);
                        final String plan = planSink.toString();
                        final int expectedCount = Integer.parseInt(q[2]);
                        int foundCount = 0;
                        int pos = 0;
                        while ((pos = plan.indexOf("Frame Lookup (Indexed)", pos)) >= 0) {
                            foundCount++;
                            pos += "Frame Lookup (Indexed)".length();
                        }
                        Assert.assertTrue("expected >= " + expectedCount + " indexed frame lookups in plan:\n" + plan, foundCount >= expectedCount);

                        refSink.clear();
                        idxSink.clear();
                        TestUtils.printSql(compiler, context, q[0], refSink);
                        TestUtils.printSql(compiler, context, q[1], idxSink);
                        TestUtils.assertEquals(refSink, idxSink);
                    }
                });
            }
        });
    }

    @Test
    public void testDeferredLeftRowErrorAndPhaseBSuspension() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // 5 daily Parquet partitions on s so a single master batch gathers across multiple frames/partitions in Phase B
            engine.execute("CREATE TABLE s (k SYMBOL INDEX TYPE POSTING, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR", context);

            for (int day = 1; day <= 5; day++) {
                final String dayStr = String.format("2024-01-%02d", day);
                engine.execute("INSERT INTO s SELECT concat('K', (x % 10)::INT)::SYMBOL, x + " + (day * 10_000L)
                        + ", timestamp_sequence('" + dayStr + "T00:00:00.000000Z', 1_000_000L * 60) FROM long_sequence(500)", context);
            }
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05'", context);

            // Single-partition m with 200 rows spanning all 5 daily partitions of s (every 40 rows crosses a partition boundary)
            engine.execute("""
                    INSERT INTO m
                    SELECT
                        x::INT,
                        concat('K', (x % 10)::INT)::SYMBOL,
                        timestamp_sequence('2024-01-01T00:30:00.000000Z', 1_000_000L * 60 * 35)
                    FROM long_sequence(200)
                    """, context);

            final String expectedError = "inconvertible value: 1000 [INT -> DECIMAL(2,0)]";
            final String[] joinTypes = {"ASOF", "LT"};
            final StringSink planSink = new StringSink();
            final StringSink refSink = new StringSink();
            final StringSink idxSink = new StringSink();

            withQueryEngine(QueryEngine.BATCH, context, () -> {
                for (String joinType : joinTypes) {
                    final String template = "SELECT /*+ asof_index(x s) */ x.id, s.v FROM ("
                            + "SELECT id, CASE WHEN (CASE WHEN id = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 THEN k ELSE 'NEVER'::SYMBOL END AS k, ts FROM m"
                            + ") x " + joinType + " JOIN s ON x.k = s.k LIMIT 10";
                    final String cleanRef = "SELECT x.id, s.v FROM (SELECT id, k, ts FROM m) x " + joinType + " JOIN s ON x.k = s.k LIMIT 10";

                    // Verify indexed frame lookup plan is selected
                    planSink.clear();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + String.format(template, 50), planSink);
                    TestUtils.assertContains(planSink, "Frame Lookup (Indexed)");

                    // Case A: error on row 50 (after LIMIT 10) must NOT be thrown during Phase B; valid prefix rows 1..10 succeed
                    refSink.clear();
                    idxSink.clear();
                    TestUtils.printSql(compiler, context, cleanRef, refSink);
                    TestUtils.printSql(compiler, context, String.format(template, 50), idxSink);
                    TestUtils.assertEquals(refSink, idxSink);

                    // Case B: error on row 5 (before LIMIT 10) must throw the deferred error with any emitted prefix matching reference
                    boolean failedMid = false;
                    try {
                        idxSink.clear();
                        TestUtils.printSql(compiler, context, String.format(template, 5), idxSink);
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                        Assert.assertTrue("partial prefix must match reference:\n" + idxSink, refSink.toString().startsWith(idxSink.toString()));
                        failedMid = true;
                    }
                    Assert.assertTrue("expected deferred error on row 5 for " + joinType, failedMid);

                    // Case C: error on row 1 (index 0) throws immediately with no rows emitted
                    boolean failedFirst = false;
                    try {
                        idxSink.clear();
                        TestUtils.printSql(compiler, context, String.format(template, 1), idxSink);
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                        TestUtils.assertEquals("id\tv\n", idxSink);
                        failedFirst = true;
                    }
                    Assert.assertTrue("expected immediate error on row 1 for " + joinType, failedFirst);
                }
            });
        });
    }

    private void assertIndexedMatchesUnhinted(String unhintedSql, String indexedSql, String expectedPlanFragment) throws Exception {
        final StringSink unhintedOut = new StringSink();
        final StringSink indexedOut = new StringSink();
        withQueryEngine(QueryEngine.BATCH, () -> {
            TestUtils.assertContains(explain(indexedSql), expectedPlanFragment);
            printSql(unhintedSql, unhintedOut);
            printSql(indexedSql, indexedOut);
            TestUtils.assertEquals(unhintedOut, indexedOut);
        });
    }

    private long measureFrameDecodes(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql);
             BatchMetrics metrics = BatchMetrics.open();
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getInt(0);
            }
            return metrics.metrics().getMetric(PlanAnalysis.Metric.FRAME_DECODES);
        }
    }
}
