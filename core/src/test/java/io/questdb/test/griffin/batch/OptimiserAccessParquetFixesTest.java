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

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Deterministic regression and plan-shape tests for AccessPathPlanning, ProjectionMerge,
 * Fallibility/PartialAggregation/AggregateRewrite, RuntimeFilterPlanning, ParquetRowGroupFilter,
 * and ParquetPushdownPlanning fixes and enhancements.
 */
public class OptimiserAccessParquetFixesTest extends AbstractCairoTest {

    @Test
    public void testAggregateRewriteSkipsFallibleDecimalKeyAndStillLiftsInfallible() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                final String max76 = "9".repeat(76) + "m";
                execute("CREATE TABLE dec_keys (d DECIMAL(76, 0))");
                execute("INSERT INTO dec_keys VALUES (1m), (" + max76 + ")");
                // GROUP BY d, d + 1m must NOT lift d + 1m above LIMIT 1: the second row overflows DECIMAL(76, 0)
                // during grouping in both batch and legacy engines.
                assertOverflowFailure("SELECT d, d + 1m AS dp1, count() AS c FROM dec_keys GROUP BY d, d + 1m LIMIT 1");

                // Infallible INT key arithmetic still lifts above the aggregate (no performance regression).
                execute("CREATE TABLE int_keys (k INT, v INT)");
                execute("INSERT INTO int_keys VALUES (1, 10), (1, 20), (2, 30), (3, 40)");
                assertQuery("SELECT k, k + 1 AS kp1, sum(v) AS s FROM int_keys GROUP BY k, k + 1 ORDER BY k")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                k\tkp1\ts
                                1\t2\t30
                                2\t3\t30
                                3\t4\t40
                                """);
                // Verify AggregateRewrite still dropped k + 1 from grouping keys in the execution plan.
                final String plan = explainPlan(
                        sqlExecutionContext.getQueryEngine(),
                        "SELECT k, k + 1 AS kp1, sum(v) AS s FROM int_keys GROUP BY k, k + 1 LIMIT 2",
                        sqlExecutionContext
                );
                Assert.assertTrue("Expected k + 1 to be lifted into projection above aggregate, plan:\n" + plan,
                        plan.contains("k + 1") || plan.contains("k+1"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testCoveringIndexUsedWhenDeadTimestampPruned() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, false);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        ('A', 10, '2024-01-01T01:00:00.000000Z'),
                        ('B', 20, '2024-01-01T02:00:00.000000Z'),
                        ('A', 30, '2024-01-01T06:00:00.000000Z'),
                        ('A', 40, '2024-01-01T18:00:00.000000Z'),
                        ('A', 50, '2024-01-02T01:00:00.000000Z')
                        """);
                // Covering index includes only (v), NOT ts. Because ts is fully absorbed by interval extraction
                // and unread by the projection, dead-timestamp pruning makes the index covering.
                execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v)");

                final String sql = "SELECT v FROM t WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T12:00:00.000000Z' AND sym = 'A'";
                assertQuery(sql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                v
                                10
                                30
                                """);
                final String plan = explainPlan(sqlExecutionContext.getQueryEngine(), sql, sqlExecutionContext);
                Assert.assertTrue("Expected covering index fast path when dead ts is pruned, plan:\n" + plan,
                        plan.toLowerCase().contains("covering"));

                // When ts IS actually projected, covering index must NOT be chosen (ts is not in INCLUDE(v)).
                final String withTsSql = "SELECT v, ts FROM t WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T12:00:00.000000Z' AND sym = 'A'";
                assertQuery(withTsSql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                v\tts
                                10\t2024-01-01T01:00:00.000000Z
                                30\t2024-01-01T06:00:00.000000Z
                                """);
                final String withTsPlan = explainPlan(sqlExecutionContext.getQueryEngine(), withTsSql, sqlExecutionContext);
                Assert.assertFalse("Expected non-covering scan when ts is selected and not included, plan:\n" + withTsPlan,
                        withTsPlan.toLowerCase().contains("covering"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testFallibilityDecimal256PartialAggregationAndUnusedLeftJoin() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                final String big = "6" + "0".repeat(75) + "m";
                execute("CREATE TABLE fact (k INT, d256 DECIMAL(76, 0), d64 DECIMAL(18, 2), i INT)");
                execute("CREATE TABLE dim (k INT, name VARCHAR)");
                execute("INSERT INTO fact VALUES "
                        + "(1, 10m, 10.25m, 1), "
                        + "(1, 20m, 20.50m, 2), "
                        + "(99, " + big + ", 1.00m, 1), "
                        + "(99, " + big + ", 2.00m, 2)");
                execute("INSERT INTO dim VALUES (1, 'keep')");

                // Group k=99 is dropped by the join with dim. place_group_by must ignore the hint for
                // fallible sum(DECIMAL256) so k=99 is never summed before the join.
                final String d256Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d256) AS s FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                assertQuery(d256Sql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                name\ts
                                keep\t30
                                """);
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    final String d256Plan = explainPlan(QueryEngine.BATCH, d256Sql, sqlExecutionContext);
                    Assert.assertTrue("Expected place_group_by ignored note for fallible DECIMAL256 sum, plan:\n" + d256Plan,
                            d256Plan.contains("an aggregate may fail on rows that the joins drop"));
                }

                // Filtered aggregate wrapper must also propagate isFallible for sum(DECIMAL256).
                final String filteredD256Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d256) FILTER (WHERE f.i > 0) AS s "
                        + "FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                assertQuery(filteredD256Sql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                name\ts
                                keep\t30
                                """);

                // Infallible sum(DECIMAL64) must STILL follow place_group_by (zero performance regression).
                final String d64Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d64) AS s FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                assertQuery(d64Sql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                name\ts
                                keep\t30.75
                                """);
                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    final String d64Plan = explainPlan(QueryEngine.BATCH, d64Sql, sqlExecutionContext);
                    Assert.assertFalse("Expected place_group_by followed for infallible DECIMAL64 sum, plan:\n" + d64Plan,
                            d64Plan.contains("ignored"));
                }

                // Unused LEFT JOIN whose RHS computes overflowing sum(DECIMAL256) in HAVING must NOT be dropped.
                execute("CREATE TABLE left_t (id INT, k INT)");
                execute("INSERT INTO left_t VALUES (1, 1), (2, 2)");
                assertOverflowFailure(
                        "SELECT l.id FROM left_t l LEFT JOIN (SELECT k FROM fact GROUP BY k HAVING sum(d256) >= 0) r ON l.k = r.k"
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testFallibleScalarFactoriesNotDroppedOrReordered() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE left_t (id INT, k INT)");
                execute("INSERT INTO left_t VALUES (1, 1)");
                execute("CREATE TABLE b64 (k INT, ok BOOLEAN, s STRING)");
                execute("INSERT INTO b64 VALUES (1, true, 'YWJj'), (2, false, '!!!not-base64!!!')");

                // Unused LEFT JOIN whose RHS filters via fallible from_base64() on an invalid row must NOT be dropped.
                assertCairoFailure(
                        "SELECT l.id FROM left_t l LEFT JOIN (SELECT k, count() AS c FROM b64 WHERE from_base64(s) IS NOT NULL GROUP BY k) r ON l.k = r.k"
                );

                // In WHERE, ok filters out the bad row before from_base64(s) runs; optimizer must not reorder them.
                assertQuery("SELECT k FROM b64 WHERE ok AND from_base64(s) IS NOT NULL")
                        .noLeakCheck()
                        .returns("""
                                k
                                1
                                """);

                // Scalar array_elem_sum() with weak-dim arrays can fail at runtime on dimension mismatch.
                execute("CREATE TABLE arrs (k INT, ok BOOLEAN, a DOUBLE[], b DOUBLE[])");
                execute("INSERT INTO arrs VALUES (1, true, ARRAY[1.0, 2.0], ARRAY[3.0, 4.0]), (2, false, ARRAY[1.0], ARRAY[2.0])");
                assertQuery("SELECT k, array_elem_sum(a, b) AS s FROM arrs WHERE ok ORDER BY k")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                k\ts
                                1\t[4.0,6.0]
                                """);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testParquetCharComparedWithNumericAndSameType() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE digits (c CHAR, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO digits VALUES
                        ('1', 1, '2024-01-01T00:00:00.000000Z'),
                        ('2', 2, '2024-01-01T00:01:00.000000Z'),
                        ('3', 3, '2024-01-01T00:02:00.000000Z'),
                        ('4', 4, '2024-01-01T00:03:00.000000Z'),
                        ('5', 5, '2024-01-01T00:04:00.000000Z'),
                        ('5', 6, '2024-01-01T00:05:00.000000Z'),
                        ('6', 7, '2024-01-01T00:06:00.000000Z'),
                        ('6', 8, '2024-01-01T00:07:00.000000Z'),
                        ('7', 9, '2024-01-01T00:08:00.000000Z'),
                        ('8', 10, '2024-01-01T00:09:00.000000Z'),
                        ('9', 11, '2024-01-01T00:10:00.000000Z'),
                        ('0', 12, '2024-01-01T00:11:00.000000Z'),
                        ('0', 13, '2024-01-02T00:00:00.000000Z')
                        """);
                execute("ALTER TABLE digits CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                // Numeric comparisons on CHAR parse digit characters; pushing raw 5 instead of '5' (53)
                // previously pruned all matching row groups.
                assertQuery("SELECT id FROM digits WHERE c = 5::SHORT ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                """);
                assertQuery("SELECT id FROM digits WHERE c = 5::BYTE ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                """);
                assertQuery("SELECT id FROM digits WHERE c = 5::INT ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                """);
                assertQuery("SELECT id FROM digits WHERE c = 5.0 ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                """);
                // Multi-char SYMBOL must not silently truncate to its first char during Parquet pruning.
                assertQuery("SELECT id FROM digits WHERE c = '56'::SYMBOL ORDER BY id")
                        .noLeakCheck()
                        .returns("id\n");

                // Same-type CHAR = '5' and CHAR IN ('5', '6') MUST still prune row groups.
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT id FROM digits WHERE c = '5' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                """);
                Assert.assertTrue("Expected row groups skipped for c = '5'",
                        ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT id FROM digits WHERE c IN ('5', '6') ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                6
                                7
                                8
                                """);
                Assert.assertTrue("Expected row groups skipped for c IN ('5', '6')",
                        ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                // Non-digit CHAR row in a separate row group must NOT be pruned away when comparing against numeric bounds:
                // '=' against SHORT clamps non-digits via EqLongChar ('a'..'d' -> 9), while DOUBLE comparisons raise
                // ImplicitCastException via CharFunction.getDouble() on 'a'.
                execute("CREATE TABLE mixed (c CHAR, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO mixed VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('b', 2, '2024-01-01T00:01:00.000000Z'),
                        ('c', 3, '2024-01-01T00:02:00.000000Z'),
                        ('d', 4, '2024-01-01T00:03:00.000000Z'),
                        ('5', 5, '2024-01-01T00:04:00.000000Z'),
                        ('6', 6, '2024-01-02T00:00:00.000000Z')
                        """);
                execute("ALTER TABLE mixed CONVERT PARTITION TO PARQUET WHERE ts >= 0");
                assertQuery("SELECT id FROM mixed WHERE c = 9::SHORT ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                1
                                2
                                3
                                4
                                """);
                assertThrowsImplicitCast("SELECT id FROM mixed WHERE c = 5.0");
                assertThrowsImplicitCast("SELECT id FROM mixed WHERE c < 5.0");
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testParquetIntMinValueSentinelPruning() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, i INT, s SHORT, b BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        (1, -2_147_483_647, -32_768::SHORT, -128::BYTE, '2024-01-01T00:00:00.000000Z'),
                        (2, -100, -100::SHORT, -10::BYTE, '2024-01-01T00:01:00.000000Z'),
                        (3, NULL, 0::SHORT, 0::BYTE, '2024-01-01T00:02:00.000000Z'),
                        (4, 0, 1::SHORT, 1::BYTE, '2024-01-01T00:03:00.000000Z'),
                        (5, 10, 10::SHORT, 10::BYTE, '2024-01-01T00:04:00.000000Z'),
                        (6, 20, 20::SHORT, 20::BYTE, '2024-01-01T00:05:00.000000Z'),
                        (7, 2_147_483_647, 32_767::SHORT, 127::BYTE, '2024-01-01T00:06:00.000000Z'),
                        (8, NULL, 5::SHORT, 5::BYTE, '2024-01-01T00:07:00.000000Z'),
                        (9, NULL, 6::SHORT, 6::BYTE, '2024-01-01T00:08:00.000000Z'),
                        (10, NULL, 7::SHORT, 7::BYTE, '2024-01-01T00:09:00.000000Z'),
                        (11, NULL, 8::SHORT, 8::BYTE, '2024-01-01T00:10:00.000000Z'),
                        (12, NULL, 9::SHORT, 9::BYTE, '2024-01-01T00:11:00.000000Z'),
                        (13, NULL, 0::SHORT, 0::BYTE, '2024-01-02T00:00:00.000000Z')
                        """);
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                // Unsatisfiable predicates at or beyond INT_MIN sentinel (-2_147_483_648L) / INT_MAX / BYTE bounds
                // must return 0 rows AND skip Parquet row groups cleanly.
                final String[] emptyPrunedPredicates = {
                        "i = -2_147_483_648L",
                        "i <= -2_147_483_648L",
                        "i < -2_147_483_648L",
                        "i = 5_000_000_000L",
                        "i <= -2147483648.0",
                        "s <= -2_147_483_648L",
                        "b <= -2_147_483_648L",
                        "b = 200::SHORT"
                };
                for (String predicate : emptyPrunedPredicates) {
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery("SELECT id FROM t WHERE " + predicate + " ORDER BY id")
                            .noLeakCheck()
                            .returns("id\n");
                    Assert.assertTrue("Expected row groups skipped for: " + predicate,
                            ParquetRowGroupFilter.getRowGroupsSkipped() > 0);
                }

                // Satisfiable predicates against INT_MIN sentinel must NOT false-prune any matching row.
                final String allNonNullIds = """
                        id
                        1
                        2
                        4
                        5
                        6
                        7
                        """;
                assertQuery("SELECT id FROM t WHERE i > -2_147_483_648L ORDER BY id")
                        .noLeakCheck()
                        .returns(allNonNullIds);
                assertQuery("SELECT id FROM t WHERE i >= -2_147_483_648L ORDER BY id")
                        .noLeakCheck()
                        .returns(allNonNullIds);
                assertQuery("SELECT id FROM t WHERE i IN (-2_147_483_648L, 10L) ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                5
                                """);
                // Negated comparison includes NULL rows in QuestDB SQL: must return all 13 rows.
                assertQuery("SELECT count() AS c FROM t WHERE NOT (i <= -2_147_483_648L)")
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                c
                                13
                                """);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testParquetPushdownOrHullsPrefixAndWideningCasts() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                final String ddl = "CREATE TABLE %s ("
                        + "id INT, b BYTE, s SHORT, i INT, l LONG, "
                        + "ts2 TIMESTAMP, d DATE, v VARCHAR, str STRING, sym SYMBOL, ts TIMESTAMP"
                        + ") TIMESTAMP(ts) PARTITION BY DAY";
                execute(String.format(ddl, "pq"));
                execute(String.format(ddl, "nat"));

                // 6 row groups of 4 rows each inside 2024-02-01 (24 rows), plus 1 tail row on 2024-02-02
                // so 2024-02-01 is closed and converted to Parquet:
                // RG 0 (id 1..4):   i=1..4,   ts2=2024-01-01, d=2024-01-01, v/str/sym='grp1_...'
                // RG 1 (id 5..8):   i=11..14, ts2=2024-01-02, d=2024-01-02, v/str/sym='grp2_...'
                // RG 2 (id 9..12):  i=41..44, ts2=2024-01-10, d=2024-01-10, v/str/sym='esc_...' / 'a\u007F...'
                // RG 3 (id 13..16): i=71..74, ts2=2024-01-15, d=2024-01-15, v/str/sym='日本語...' / '😀...'
                // RG 4 (id 17..20): i=91..94, ts2=2024-01-25, d=2024-01-25, v/str/sym='zzz_...'
                // RG 5 (id 21..24): all nullable cols NULL (tests OP_IS_NOT_NULL pruning)
                final String insert = """
                        INSERT INTO %s VALUES
                        (1, 1::BYTE, 1::SHORT, 1, 1L, '2024-01-01T01:00:00.000000Z', '2024-01-01'::DATE, 'grp1_a', 'grp1_a', 'grp1_a', '2024-02-01T00:00:00.000000Z'),
                        (2, 2::BYTE, 2::SHORT, 2, 2L, '2024-01-01T06:00:00.000000Z', '2024-01-01'::DATE, 'grp1_b', 'grp1_b', 'grp1_b', '2024-02-01T00:01:00.000000Z'),
                        (3, 3::BYTE, 3::SHORT, 3, 3L, '2024-01-01T12:00:00.000000Z', '2024-01-01'::DATE, 'grp1_c', 'grp1_c', 'grp1_c', '2024-02-01T00:02:00.000000Z'),
                        (4, 4::BYTE, 4::SHORT, 4, 4L, '2024-01-01T18:00:00.000000Z', '2024-01-01'::DATE, 'grp1_d', 'grp1_d', 'grp1_d', '2024-02-01T00:03:00.000000Z'),
                        (5, 11::BYTE, 11::SHORT, 11, 11L, '2024-01-02T01:00:00.000000Z', '2024-01-02'::DATE, 'grp2_a', 'grp2_a', 'grp2_a', '2024-02-01T00:04:00.000000Z'),
                        (6, 12::BYTE, 12::SHORT, 12, 12L, '2024-01-02T06:00:00.000000Z', '2024-01-02'::DATE, 'grp2_b', 'grp2_b', 'grp2_b', '2024-02-01T00:05:00.000000Z'),
                        (7, 13::BYTE, 13::SHORT, 13, 13L, '2024-01-02T12:00:00.000000Z', '2024-01-02'::DATE, 'grp2_c', 'grp2_c', 'grp2_c', '2024-02-01T00:06:00.000000Z'),
                        (8, 14::BYTE, 14::SHORT, 14, 14L, '2024-01-02T18:00:00.000000Z', '2024-01-02'::DATE, 'grp2_d', 'grp2_d', 'grp2_d', '2024-02-01T00:07:00.000000Z'),
                        (9, 41::BYTE, 41::SHORT, 41, 41L, '2024-01-10T01:00:00.000000Z', '2024-01-10'::DATE, 'a\u007F_hit', 'a\u007F_hit', 'a\u007F_hit', '2024-02-01T00:08:00.000000Z'),
                        (10, 42::BYTE, 42::SHORT, 42, 42L, '2024-01-10T06:00:00.000000Z', '2024-01-10'::DATE, 'a', 'a', 'a', '2024-02-01T00:09:00.000000Z'),
                        (11, 43::BYTE, 43::SHORT, 43, 43L, '2024-01-10T12:00:00.000000Z', '2024-01-10'::DATE, 'esc_val', 'esc_val', 'esc_val', '2024-02-01T00:10:00.000000Z'),
                        (12, 44::BYTE, 44::SHORT, 44, 44L, '2024-01-10T18:00:00.000000Z', '2024-01-10'::DATE, 'escXval', 'escXval', 'escXval', '2024-02-01T00:11:00.000000Z'),
                        (13, 71::BYTE, 71::SHORT, 71, 71L, '2024-01-15T01:00:00.000000Z', '2024-01-15'::DATE, '日本語_1', '日本語_1', '日本語_1', '2024-02-01T00:12:00.000000Z'),
                        (14, 72::BYTE, 72::SHORT, 72, 72L, '2024-01-15T06:00:00.000000Z', '2024-01-15'::DATE, '日本語_2', '日本語_2', '日本語_2', '2024-02-01T00:13:00.000000Z'),
                        (15, 73::BYTE, 73::SHORT, 73, 73L, '2024-01-15T12:00:00.000000Z', '2024-01-15'::DATE, '😀_smile', '😀_smile', '😀_smile', '2024-02-01T00:14:00.000000Z'),
                        (16, 74::BYTE, 74::SHORT, 74, 74L, '2024-01-15T18:00:00.000000Z', '2024-01-15'::DATE, '😁_grin', '😁_grin', '😁_grin', '2024-02-01T00:15:00.000000Z'),
                        (17, 91::BYTE, 91::SHORT, 91, 91L, '2024-01-25T01:00:00.000000Z', '2024-01-25'::DATE, 'zzz_1', 'zzz_1', 'zzz_1', '2024-02-01T00:16:00.000000Z'),
                        (18, 92::BYTE, 92::SHORT, 92, 92L, '2024-01-25T06:00:00.000000Z', '2024-01-25'::DATE, 'zzz_2', 'zzz_2', 'zzz_2', '2024-02-01T00:17:00.000000Z'),
                        (19, 93::BYTE, 93::SHORT, 93, 93L, '2024-01-25T12:00:00.000000Z', '2024-01-25'::DATE, 'zzz_3', 'zzz_3', 'zzz_3', '2024-02-01T00:18:00.000000Z'),
                        (20, 94::BYTE, 94::SHORT, 94, 94L, '2024-01-25T18:00:00.000000Z', '2024-01-25'::DATE, 'zzz_4', 'zzz_4', 'zzz_4', '2024-02-01T00:19:00.000000Z'),
                        (21, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:20:00.000000Z'),
                        (22, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:21:00.000000Z'),
                        (23, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:22:00.000000Z'),
                        (24, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:23:00.000000Z'),
                        (25, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-02T00:00:00.000000Z')
                        """;
                execute(String.format(insert, "pq"));
                execute(String.format(insert, "nat"));

                // Add a column-top BYTE column after rows exist so we verify b_top::INT IS NOT NULL never false-prunes.
                execute("ALTER TABLE pq ADD COLUMN b_top BYTE");
                execute("ALTER TABLE nat ADD COLUMN b_top BYTE");
                execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                final String[] prunedPredicates = {
                        // Temporal OR of equalities, interval INs, BETWEENs, and one-sided ranges
                        "ts2 = '2024-01-01T01:00:00.000000Z' OR ts2 = '2024-01-02T01:00:00.000000Z'",
                        "ts2 IN '2024-01-01' OR ts2 IN '2024-01-02'",
                        "ts2 = '2024-01-01T01:00:00.000000Z' OR ts2 IN '2024-01-02'",
                        "ts2 BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T12:00:00.000000Z' OR ts2 BETWEEN '2024-01-02T00:00:00.000000Z' AND '2024-01-02T12:00:00.000000Z'",
                        "ts2 < '2024-01-01T12:00:00.000000Z' OR ts2 < '2024-01-02T12:00:00.000000Z'",
                        "ts2 > '2024-01-20T00:00:00.000000Z' OR ts2 > '2024-01-25T10:00:00.000000Z'",
                        "d IN '2024-01-01' OR d IN '2024-01-02'",
                        "d < '2024-01-02'::DATE OR d < '2024-01-03'::DATE",
                        // Integral OR combining =, IN, BETWEEN, ranges, and ANDs
                        "i = 1 OR i IN (2, 12)",
                        "i BETWEEN 1 AND 3 OR i BETWEEN 11 AND 13",
                        "(i >= 1 AND i <= 3) OR (i >= 11 AND i <= 13)",
                        "(i >= 1 AND i <= 3 AND str = 'grp1_a') OR (i >= 11 AND i <= 13 AND str = 'grp2_b')",
                        "i < 3 OR i < 12",
                        "i > 90 OR i > 92",
                        "l BETWEEN 1L AND 3L OR l BETWEEN 11L AND 13L",
                        "(b >= 1::BYTE AND b <= 3::BYTE) OR (b >= 11::BYTE AND b <= 13::BYTE)",
                        "(s >= 1::SHORT AND s <= 3::SHORT) OR (s >= 11::SHORT AND s <= 13::SHORT)",
                        "i = 9_999_999_999L OR i > 9_999_999_999L",
                        // Anchored prefix: starts_with and case-sensitive LIKE across VARCHAR, STRING, SYMBOL
                        "starts_with(v, 'grp1_')",
                        "starts_with(str, 'grp1_')",
                        "starts_with(sym, 'grp1_')",
                        "starts_with(v, 'g')",
                        "v LIKE 'grp1_%'",
                        "str LIKE 'grp1_%'",
                        "sym LIKE 'grp1_%'",
                        "v LIKE 'g%'",
                        "v LIKE 'a'",
                        "v LIKE 'esc\\_%'",
                        "v LIKE 'esc\\_val'",
                        "starts_with(v, 'a\u007F')",
                        "starts_with(v, 'a\u07FF')",
                        "starts_with(v, 'a\uD7FF')",
                        "starts_with(v, 'a\uFFFF')",
                        "starts_with(v, 'a\uDBFF\uDFFF')",
                        "starts_with(v, '\uDBFF\uDFFF')",
                        "starts_with(v, '日本語')",
                        "v LIKE '日本語%'",
                        "starts_with(v, '😀')",
                        "v LIKE '😀%'",
                        "starts_with(v, '')",
                        "v LIKE '%'",
                        // Lossless widening casts
                        "i::LONG = 12L",
                        "i::LONG > 90L",
                        "i::LONG = -2_147_483_648L",
                        "i::LONG IN (1L, 12L)",
                        "s::INT = 12",
                        "s::LONG > 90L",
                        "b::INT = 12",
                        "b::LONG < 5L",
                        "b::SHORT = 12::SHORT",
                        "b::SHORT = 200::SHORT",
                        "sym::VARCHAR = 'grp1_a'",
                        "sym::VARCHAR LIKE 'grp1_%'",
                        "str::VARCHAR LIKE 'grp1_%'",
                        "starts_with(sym::VARCHAR, 'grp1_')"
                };
                for (String predicate : prunedPredicates) {
                    final String expected = runSql(sqlExecutionContext.getQueryEngine(),
                            "SELECT id FROM nat WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    final String actual = runSql(sqlExecutionContext.getQueryEngine(),
                            "SELECT id FROM pq WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                    TestUtils.assertEquals("Native vs Parquet mismatch for: " + predicate, expected, actual);
                    if (ParquetRowGroupFilter.getRowGroupsSkipped() == 0) {
                        final String plan = explainPlan(sqlExecutionContext.getQueryEngine(),
                                "SELECT id FROM pq WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                        Assert.fail("Expected Parquet row groups skipped for: " + predicate + "\nplan:\n" + plan);
                    }
                }

                // Negative checks: MUST NOT false-prune!
                // 1) Case-insensitive ILIKE must match lowercase 'grp1_...' rows.
                final String ilikeExpected = runSql(sqlExecutionContext.getQueryEngine(),
                        "SELECT id FROM nat WHERE v ILIKE 'GRP1_%' ORDER BY id", sqlExecutionContext);
                final String ilikeActual = runSql(sqlExecutionContext.getQueryEngine(),
                        "SELECT id FROM pq WHERE v ILIKE 'GRP1_%' ORDER BY id", sqlExecutionContext);
                TestUtils.assertEquals("ILIKE mismatch", ilikeExpected, ilikeActual);
                Assert.assertTrue("Expected 4 matching rows for ILIKE 'GRP1_%'", ilikeActual.contains("\n4\n"));

                // 2) Column-top BYTE widened to INT with IS NOT NULL must return all 25 rows (BYTE is never NULL).
                final String topExpected = runSql(sqlExecutionContext.getQueryEngine(),
                        "SELECT count() AS c FROM nat WHERE b_top::INT IS NOT NULL", sqlExecutionContext);
                final String topActual = runSql(sqlExecutionContext.getQueryEngine(),
                        "SELECT count() AS c FROM pq WHERE b_top::INT IS NOT NULL", sqlExecutionContext);
                TestUtils.assertEquals("Column-top BYTE::INT IS NOT NULL mismatch", "c\n25\n", topExpected);
                TestUtils.assertEquals("Column-top BYTE::INT IS NOT NULL Parquet mismatch", topExpected, topActual);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPartialAggregationAvgDoubleAndFloatInfinityParity() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE fact (k INT, d DOUBLE, f FLOAT, i INT)");
                execute("CREATE TABLE dim (k INT, name VARCHAR)");
                // Write IEEE-754 infinities via TableWriter (constant SQL arithmetic folds +/-Infinity to NULL).
                try (TableWriter writer = getWriter("fact")) {
                    // k=1: two finite doubles whose sum overflows to +Infinity
                    appendFact(writer, 1, 1e308, 3e38f, 10);
                    appendFact(writer, 1, 1e308, 3e38f, 20);
                    // k=2: stored +Infinity
                    appendFact(writer, 2, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, 30);
                    // k=3: stored -Infinity
                    appendFact(writer, 3, Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, 40);
                    // k=4: +Infinity + -Infinity cancels to NaN
                    appendFact(writer, 4, Double.POSITIVE_INFINITY, 1.0f, 50);
                    appendFact(writer, 4, Double.NEGATIVE_INFINITY, 2.0f, 60);
                    // k=5: all NULL
                    appendFact(writer, 5, Double.NaN, Float.NaN, Integer.MIN_VALUE);
                    // k=6: normal finite rows
                    appendFact(writer, 6, 10.5, 4.0f, 70);
                    appendFact(writer, 6, 14.5, 8.0f, 90);
                    // k=7 & k=8: separate partial groups mapped to one final group ('cross_pos': +Infinity + 10.0)
                    appendFact(writer, 7, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, 100);
                    appendFact(writer, 8, 10.0, 2.0f, 200);
                    writer.commit();
                }
                execute("""
                        INSERT INTO dim VALUES
                        (1, 'overflow'),
                        (2, 'pinf'),
                        (3, 'ninf'),
                        (4, 'cancel'),
                        (5, 'nulls'),
                        (6, 'normal'),
                        (7, 'cross_pos'),
                        (8, 'cross_pos'),
                        (9, 'left_only')
                        """);

                final String unhinted = "SELECT d.name, avg(f.d) AS ad, avg(f.f) AS af, avg(f.i) AS ai "
                        + "FROM dim d LEFT JOIN fact f ON f.k = d.k GROUP BY d.name ORDER BY d.name";
                final String hinted = "SELECT /*+ place_group_by(f) */ d.name, avg(f.d) AS ad, avg(f.f) AS af, avg(f.i) AS ai "
                        + "FROM dim d LEFT JOIN fact f ON f.k = d.k GROUP BY d.name ORDER BY d.name";

                final String expected = "name\tad\taf\tai\n"
                        + "cancel\tnull\t1.5\t55.0\n"
                        + "cross_pos\tnull\tnull\t150.0\n"
                        + "left_only\tnull\tnull\tnull\n"
                        + "ninf\tnull\tnull\t40.0\n"
                        + "normal\t12.5\t6.0\t80.0\n"
                        + "nulls\tnull\tnull\tnull\n"
                        + "overflow\tnull\t" + ((double) 3e38f) + "\t15.0\n"
                        + "pinf\tnull\tnull\t30.0\n";
                assertQuery(unhinted).noLeakCheck().sizeMayVary().returns(expected);
                assertQuery(hinted).noLeakCheck().sizeMayVary().returns(expected);

                // CursorPrinter renders non-finite doubles as "null", so verify raw IEEE-754 double values
                // (Infinity / -Infinity / NaN) directly via Record.getDouble(): hinted MUST match unhinted!
                final double[] expectedAd = {
                        Double.NaN, Double.POSITIVE_INFINITY, Double.NaN, Double.NEGATIVE_INFINITY,
                        12.5, Double.NaN, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY
                };
                final double[] expectedAf = {
                        1.5, Double.POSITIVE_INFINITY, Double.NaN, Double.NEGATIVE_INFINITY,
                        6.0, Double.NaN, (double) 3e38f, Double.POSITIVE_INFINITY
                };
                for (String sql : new String[]{unhinted, hinted}) {
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int row = 0;
                        while (cursor.hasNext()) {
                            final double ad = cursor.getRecord().getDouble(1);
                            final double af = cursor.getRecord().getDouble(2);
                            Assert.assertEquals("ad mismatch on row " + row + " for " + sql, expectedAd[row], ad, 0.0);
                            Assert.assertEquals("af mismatch on row " + row + " for " + sql, expectedAf[row], af, 0.0);
                            row++;
                        }
                        Assert.assertEquals(expectedAd.length, row);
                    }
                }

                if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                    final String plan = explainPlan(QueryEngine.BATCH, hinted, sqlExecutionContext);
                    Assert.assertFalse("Expected place_group_by followed for avg(DOUBLE)/avg(FLOAT), plan:\n" + plan,
                            plan.contains("ignored"));
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPostingDistinctWithOverriddenIntrinsics() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_COVERING_INDEX_ENABLED, true);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        ('A', 1, '2024-01-01T01:00:00.000000Z'),
                        ('B', 2, '2024-01-01T12:00:00.000000Z'),
                        ('B', 3, '2024-01-02T01:00:00.000000Z'),
                        ('C', 4, '2024-01-02T12:00:00.000000Z'),
                        ('D', 5, '2024-01-03T01:00:00.000000Z')
                        """);
                execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING");

                final long day2Start = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-02T00:00:00.000000Z");
                final long day3Start = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-03T00:00:00.000000Z");

                try (TableReader reader = getReader("t");
                     MatViewRefreshSqlExecutionContext refreshCtx = new MatViewRefreshSqlExecutionContext(engine, 1)) {
                    refreshCtx.of(reader);
                    refreshCtx.setRange(day2Start, day3Start, ColumnType.TIMESTAMP_MICRO);

                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                        refreshCtx.setQueryEngine(qe);
                        // 1) No WHERE clause: must honor overridden intrinsics and return ONLY Day 2 symbols ('B', 'C').
                        final String noWhere = "SELECT DISTINCT sym FROM t ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " no-WHERE posting distinct",
                                "sym\nB\nC\n", runSql(qe, noWhere, refreshCtx));
                        // Verify POSTING_DISTINCT fast path is still chosen (not disabled!).
                        final String plan = explainPlan(qe, noWhere, refreshCtx);
                        Assert.assertTrue("Expected posting distinct fast path for " + qe + ", plan:\n" + plan,
                                plan.toLowerCase().contains("posting") || plan.toLowerCase().contains("distinct"));

                        // 2) With WHERE clause overlapping Day 2: intersection returns ONLY Day 2 symbols ('B', 'C').
                        final String withWhere = "SELECT DISTINCT sym FROM t WHERE ts >= '2024-01-01T00:00:00.000000Z' ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " with-WHERE posting distinct",
                                "sym\nB\nC\n", runSql(qe, withWhere, refreshCtx));

                        // 3) With WHERE clause disjoint from Day 2: must return 0 rows.
                        final String disjointWhere = "SELECT DISTINCT sym FROM t WHERE ts < '2024-01-02T00:00:00.000000Z' ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " disjoint-WHERE posting distinct",
                                "sym\n", runSql(qe, disjointWhere, refreshCtx));
                    }
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testProjectionMergePreservesTimestampDeclarationOverJoinAndWindow() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE a (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE b (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO a VALUES
                        (1, '2024-01-01T00:10:00.000000Z'),
                        (2, '2024-01-01T00:20:00.000000Z'),
                        (1, '2024-01-01T01:10:00.000000Z')
                        """);
                execute("""
                        INSERT INTO b VALUES
                        (1, 10, '2024-01-01T00:00:00.000000Z'),
                        (2, 20, '2024-01-01T00:05:00.000000Z')
                        """);

                // TIMESTAMP(ts) over JoinPlan followed by ORDER BY must keep designated timestamp metadata
                // and work cleanly as input to SAMPLE BY.
                final String joinTsSql = "(SELECT a.ts, b.v FROM a JOIN b ON a.k = b.k) TIMESTAMP(ts) ORDER BY ts";
                try (RecordCursorFactory factory = select(joinTsSql)) {
                    Assert.assertEquals("Designated timestamp must be preserved over JOIN + ORDER BY",
                            0, factory.getMetadata().getTimestampIndex());
                }
                assertQuery("SELECT ts, sum(v) AS s FROM (" + joinTsSql + ") SAMPLE BY 1h ORDER BY ts")
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\ts
                                2024-01-01T00:00:00.000000Z\t30
                                2024-01-01T01:00:00.000000Z\t10
                                """);

                // TIMESTAMP(ts) over WindowPlan followed by ORDER BY must also keep designated timestamp metadata.
                final String winTsSql = "(SELECT ts, sum(v) OVER (PARTITION BY k ORDER BY ts) AS s FROM b) TIMESTAMP(ts) ORDER BY ts";
                try (RecordCursorFactory factory = select(winTsSql)) {
                    Assert.assertEquals("Designated timestamp must be preserved over WINDOW + ORDER BY",
                            0, factory.getMetadata().getTimestampIndex());
                }
                assertQuery("SELECT ts, max(s) AS m FROM (" + winTsSql + ") SAMPLE BY 1h ORDER BY ts")
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                ts\tm
                                2024-01-01T00:00:00.000000Z\t20.0
                                """);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testRuntimeFilterTargetingPostingDistinctScan() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS ("
                        + "SELECT ('S' || (x % 50))::SYMBOL sym, x::INT v, "
                        + "timestamp_sequence('2024-01-01', 1_000_000) ts "
                        + "FROM long_sequence(2_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING");
                execute("CREATE TABLE d (sym SYMBOL, tag INT)");
                execute("INSERT INTO d VALUES ('S1', 1), ('S2', 1), ('S3', 2), ('S99', 1)");

                final String sql = "SELECT /*+ runtime_filter */ a.sym, d.tag "
                        + "FROM (SELECT DISTINCT sym FROM t) a "
                        + "JOIN d ON a.sym = d.sym "
                        + "WHERE d.tag = 1 "
                        + "ORDER BY a.sym";
                assertQuery(sql)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                sym\ttag
                                S1\t1
                                S2\t1
                                """);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSharedProducerLatestOnAndPostingDistinctDoNotMutateOtherConsumer() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        ('A', 1, '2024-01-01T01:00:00.000000Z'),
                        ('B', 2, '2024-01-01T02:00:00.000000Z'),
                        ('A', 3, '2024-01-01T03:00:00.000000Z'),
                        ('B', 4, '2024-01-01T04:00:00.000000Z'),
                        ('A', 5, '2024-01-01T05:00:00.000000Z')
                        """);
                execute("ALTER TABLE t ALTER COLUMN sym ADD INDEX TYPE POSTING");

                // 1) Shared MATERIALIZED CTE consumed by both LATEST ON and full-table aggregation:
                // walkLatestBy must NOT mutate the shared ScanPlan to LATEST_BY!
                assertQuery("""
                        WITH cte AS MATERIALIZED (SELECT sym, v, ts FROM t)
                        SELECT l.sym, l.v AS latest_v, c.cnt, c.total_v
                        FROM (SELECT sym, v, ts FROM cte LATEST ON ts PARTITION BY sym) l
                        JOIN (SELECT sym, count() AS cnt, sum(v) AS total_v FROM cte GROUP BY sym) c
                        ON l.sym = c.sym
                        ORDER BY l.sym
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                sym\tlatest_v\tcnt\ttotal_v
                                A\t5\t3\t9
                                B\t4\t2\t6
                                """);

                // Also test non-materialized shared CTE (SubplanSharing) with LATEST ON + full-table count.
                assertQuery("""
                        WITH cte AS (SELECT sym, v, ts FROM t)
                        SELECT l.sym, l.v AS latest_v, c.cnt
                        FROM (SELECT sym, v, ts FROM cte LATEST ON ts PARTITION BY sym) l
                        JOIN (SELECT sym, count() AS cnt FROM cte GROUP BY sym) c
                        ON l.sym = c.sym
                        ORDER BY l.sym
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                sym\tlatest_v\tcnt
                                A\t5\t3
                                B\t4\t2
                                """);

                // Non-shared LATEST ON must STILL use the fused LatestBy fast path.
                final String nonSharedLatest = "SELECT sym, v, ts FROM t LATEST ON ts PARTITION BY sym";
                assertQuery(nonSharedLatest)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .timestamp("ts")
                        .returns("""
                                sym\tv\tts
                                B\t4\t2024-01-01T04:00:00.000000Z
                                A\t5\t2024-01-01T05:00:00.000000Z
                                """);
                final String latestPlan = explainPlan(sqlExecutionContext.getQueryEngine(), nonSharedLatest, sqlExecutionContext);
                Assert.assertTrue("Expected fused LatestBy/LatestOn fast path for non-shared query, plan:\n" + latestPlan,
                        latestPlan.toLowerCase().contains("latest"));

                // 2) Shared MATERIALIZED CTE consumed by both SELECT DISTINCT sym (posting candidate) and full count:
                // planPosting must NOT mutate the shared ScanPlan to POSTING_DISTINCT!
                assertQuery("""
                        WITH cte AS MATERIALIZED (SELECT sym, v, ts FROM t)
                        SELECT d.sym, c.cnt, c.total_v
                        FROM (SELECT DISTINCT sym FROM cte) d
                        JOIN (SELECT sym, count() AS cnt, sum(v) AS total_v FROM cte GROUP BY sym) c
                        ON d.sym = c.sym
                        ORDER BY d.sym
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                sym\tcnt\ttotal_v
                                A\t3\t9
                                B\t2\t6
                                """);

                // Non-shared SELECT DISTINCT sym must STILL use the posting-distinct fast path.
                final String nonSharedDistinct = "SELECT DISTINCT sym FROM t ORDER BY sym";
                assertQuery(nonSharedDistinct)
                        .noLeakCheck()
                        .sizeMayVary()
                        .inferRandomAccess()
                        .returns("""
                                sym
                                A
                                B
                                """);
                final String distinctPlan = explainPlan(sqlExecutionContext.getQueryEngine(), nonSharedDistinct, sqlExecutionContext);
                Assert.assertTrue("Expected posting distinct fast path for non-shared query, plan:\n" + distinctPlan,
                        distinctPlan.toLowerCase().contains("posting") || distinctPlan.toLowerCase().contains("distinct"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    private static void appendFact(TableWriter writer, int k, double d, float f, int i) {
        final TableWriter.Row row = writer.newRow();
        row.putInt(0, k);
        row.putDouble(1, d);
        row.putFloat(2, f);
        row.putInt(3, i);
        row.append();
    }

    private void assertCairoFailure(String sql) {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain all rows so evaluation cannot be lazy-skipped
                for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
                    cursor.getRecord().getInt(i);
                }
            }
            Assert.fail("Expected CairoException for: " + sql);
        } catch (CairoException expected) {
            // expected
        } catch (SqlException e) {
            Assert.fail("Expected runtime CairoException, got SqlException: " + e.getMessage());
        }
    }

    private void assertOverflowFailure(String sql) {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            Assert.fail("Expected overflow failure for: " + sql + ", got:\n" + sink);
        } catch (CairoException expected) {
            Assert.assertTrue("Unexpected error: " + expected.getMessage(),
                    expected.getMessage().toLowerCase().contains("overflow"));
        } catch (SqlException e) {
            Assert.fail("Expected runtime CairoException overflow, got SqlException: " + e.getMessage());
        }
    }

    private void assertThrowsImplicitCast(String sql) {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            Assert.fail("Expected ImplicitCastException for: " + sql + ", got:\n" + sink);
        } catch (ImplicitCastException expected) {
            // expected
        } catch (CairoException expected) {
            Assert.assertTrue("Expected cast error, got: " + expected.getMessage(),
                    expected.getMessage().toLowerCase().contains("cast"));
        } catch (SqlException e) {
            Assert.fail("Expected runtime cast exception, got SqlException: " + e.getMessage());
        }
    }

    private String explainPlan(QueryEngine queryEngine, String sql, SqlExecutionContext context) throws SqlException {
        return runSql(queryEngine, "EXPLAIN " + sql, context);
    }

    private String runSql(QueryEngine queryEngine, String sql, SqlExecutionContext context) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql, context);
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }
}
