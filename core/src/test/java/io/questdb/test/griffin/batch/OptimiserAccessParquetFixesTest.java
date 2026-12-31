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
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.api.MemoryA;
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
 * and ParquetPushdownPlanning fixes and enhancements. Every test executes explicitly on both
 * {@link QueryEngine#BATCH} and {@link QueryEngine#LEGACY}.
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
                execute("CREATE TABLE int_keys (k INT, v INT)");
                execute("INSERT INTO int_keys VALUES (1, 10), (1, 20), (2, 30), (3, 40)");

                forBothEngines(qe -> {
                    // GROUP BY d, d + 1m must NOT lift d + 1m above LIMIT 1: the second row overflows DECIMAL(76, 0)
                    // during grouping in both batch and legacy engines.
                    assertOverflowFailure("SELECT d, d + 1m AS dp1, count() AS c FROM dec_keys GROUP BY d, d + 1m LIMIT 1");

                    // Infallible INT key arithmetic still lifts above the aggregate (no performance regression).
                    assertQuery("SELECT k, k + 1 AS kp1, sum(v) AS s FROM int_keys GROUP BY k, k + 1 ORDER BY k")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    k\tkp1\ts
                                    1\t2\t30
                                    2\t3\t30
                                    3\t4\t40
                                    """);
                    // Verify AggregateRewrite lifted k + 1 out of GroupBy keys into the outer projection.
                    final String plan = explainPlan(
                            qe,
                            "SELECT k, k + 1 AS kp1, sum(v) AS s FROM int_keys GROUP BY k, k + 1 LIMIT 2",
                            sqlExecutionContext
                    );
                    assertGroupingKeysExclude(qe, plan, "k + 1");
                });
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

                forBothEngines(qe -> {
                    final String coveringToken = qe == QueryEngine.BATCH ? "covering index" : "CoveringIndex";

                    // 1) planIndexed: equality lookup on sym with dead ts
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
                    final String plan = explainPlan(qe, sql, sqlExecutionContext);
                    Assert.assertTrue("Expected covering index fast path on " + qe + " when dead ts is pruned, plan:\n" + plan,
                            plan.contains(coveringToken));

                    // When ts IS projected, covering index must NOT be chosen (ts is not in INCLUDE(v)).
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
                    final String withTsPlan = explainPlan(qe, withTsSql, sqlExecutionContext);
                    Assert.assertFalse("Expected non-covering scan on " + qe + " when ts is projected, plan:\n" + withTsPlan,
                            withTsPlan.contains(coveringToken));

                    // 2) planPattern: regex pattern lookup on sym with dead ts
                    final String patternSql = "SELECT v FROM t WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T12:00:00.000000Z' AND sym ~ 'A.*'";
                    assertQuery(patternSql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    v
                                    10
                                    30
                                    """);
                    final String patternPlan = explainPlan(qe, patternSql, sqlExecutionContext);
                    Assert.assertTrue("Expected covering index fast path on " + qe + " for pattern scan with dead ts, plan:\n" + patternPlan,
                            patternPlan.contains(coveringToken));

                    final String patternWithTsSql = "SELECT v, ts FROM t WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T12:00:00.000000Z' AND sym ~ 'A.*'";
                    assertQuery(patternWithTsSql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    v\tts
                                    10\t2024-01-01T01:00:00.000000Z
                                    30\t2024-01-01T06:00:00.000000Z
                                    """);
                    final String patternWithTsPlan = explainPlan(qe, patternWithTsSql, sqlExecutionContext);
                    Assert.assertFalse("Expected non-covering pattern scan on " + qe + " when ts is projected, plan:\n" + patternWithTsPlan,
                            patternWithTsPlan.contains(coveringToken));
                });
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
                execute("CREATE TABLE left_t (id INT, k INT)");
                execute("INSERT INTO left_t VALUES (1, 1), (2, 2)");

                forBothEngines(qe -> {
                    // Group k=99 is dropped by the join with dim. place_group_by must ignore the hint for
                    // fallible sum(DECIMAL256) so k=99 is never summed before the join.
                    final String d256Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d256) AS s FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                    assertQuery(d256Sql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    name\ts
                                    keep\t30
                                    """);
                    if (qe == QueryEngine.BATCH) {
                        final String d256Plan = explainPlan(qe, d256Sql, sqlExecutionContext);
                        Assert.assertTrue("Expected place_group_by ignored note for fallible DECIMAL256 sum, plan:\n" + d256Plan,
                                d256Plan.contains("an aggregate may fail on rows that the joins drop"));
                    }

                    // Filtered aggregate wrapper must also propagate isFallible for sum(DECIMAL256).
                    final String filteredD256Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d256) FILTER (WHERE f.i > 0) AS s "
                            + "FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                    assertQuery(filteredD256Sql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    name\ts
                                    keep\t30
                                    """);
                    if (qe == QueryEngine.BATCH) {
                        final String filteredPlan = explainPlan(qe, filteredD256Sql, sqlExecutionContext);
                        Assert.assertTrue("Expected place_group_by ignored note for filtered DECIMAL256 sum, plan:\n" + filteredPlan,
                                filteredPlan.contains("an aggregate may fail on rows that the joins drop"));
                    }

                    // Infallible sum(DECIMAL64) must STILL follow place_group_by (zero performance regression).
                    final String d64Sql = "SELECT /*+ place_group_by(f) */ d.name, sum(f.d64) AS s FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name";
                    assertQuery(d64Sql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    name\ts
                                    keep\t30.75
                                    """);
                    if (qe == QueryEngine.BATCH) {
                        final String d64Plan = explainPlan(qe, d64Sql, sqlExecutionContext);
                        Assert.assertFalse("Expected place_group_by followed for infallible DECIMAL64 sum, plan:\n" + d64Plan,
                                d64Plan.contains("ignored"));
                        Assert.assertTrue("Expected two Group By operators (partial below join + final above), plan:\n" + d64Plan,
                                countOccurrences(d64Plan, "Group By") >= 2);
                    }

                    // Unused LEFT JOIN whose RHS computes overflowing sum(DECIMAL256) in HAVING must NOT be dropped.
                    assertOverflowFailure(
                            "SELECT l.id FROM left_t l LEFT JOIN (SELECT k FROM fact GROUP BY k HAVING sum(d256) >= 0) r ON l.k = r.k"
                    );
                });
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
                execute("CREATE TABLE arrs (k INT, ok BOOLEAN, a DOUBLE[], b DOUBLE[])");
                execute("INSERT INTO arrs VALUES (1, true, ARRAY[1.0, 2.0], ARRAY[3.0, 4.0]), (2, false, ARRAY[1.0], ARRAY[2.0])");

                forBothEngines(qe -> {
                    // Unused LEFT JOIN whose RHS filters via fallible from_base64() on an invalid row must NOT be dropped.
                    assertCairoFailure(
                            "SELECT l.id FROM left_t l LEFT JOIN (SELECT k, count() AS c FROM b64 WHERE from_base64(s) IS NOT NULL GROUP BY k) r ON l.k = r.k",
                            null
                    );

                    // In WHERE, ok filters out the bad row before from_base64(s) runs; optimizer must not reorder them.
                    assertQuery("SELECT k FROM b64 WHERE ok AND from_base64(s) IS NOT NULL")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    k
                                    1
                                    """);

                    // Scalar array_elem_sum() can fail at runtime on mismatched lengths.
                    assertQuery("SELECT k, array_elem_sum(a, b) AS s FROM arrs WHERE ok ORDER BY k")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    k\ts
                                    1\t[4.0,6.0]
                                    """);

                    // Fallible array insertion_point (2-arg and 3-arg) and array_position reading a column (k::DOUBLE)
                    // with a bound 2D array must NOT be dropped when inside an unused LEFT JOIN RHS.
                    final String[] arrayPredicates = {
                            "insertion_point($1, k::DOUBLE) >= 0",
                            "insertion_point($1, k::DOUBLE, true) >= 0",
                            "array_position($1, k::DOUBLE) >= 0"
                    };
                    for (String pred : arrayPredicates) {
                        final String sql = "SELECT l.id FROM left_t l LEFT JOIN (SELECT k, count() AS c FROM b64 WHERE "
                                + pred + " GROUP BY k) r ON l.k = r.k";
                        bindVariableService.clear();
                        bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true), 0);
                        try (
                                RecordCursorFactory factory = select(sql);
                                DirectArray array2d = newDoubleArray2d()
                        ) {
                            bindVariableService.setArray(0, array2d);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getInt(0);
                                }
                                Assert.fail(qe + " expected 'array is not one-dimensional' failure for: " + sql);
                            } catch (CairoException | SqlException expected) {
                                Assert.assertTrue(qe + " expected 'array is not one-dimensional', got: " + expected.getMessage(),
                                        expected.getMessage().contains("array is not one-dimensional"));
                            }
                        } finally {
                            bindVariableService.clear();
                        }
                    }
                });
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
                final String ddl = "CREATE TABLE %s (c CHAR, id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
                execute(String.format(ddl, "digits"));
                execute(String.format(ddl, "chars_null"));
                execute(String.format(ddl, "chars_null_nat"));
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

                final String charsNullInsert = """
                        INSERT INTO %s VALUES
                        ('1', 1, '2024-01-01T00:00:00.000000Z'),
                        ('2', 2, '2024-01-01T00:01:00.000000Z'),
                        ('5', 3, '2024-01-01T00:02:00.000000Z'),
                        ('6', 4, '2024-01-01T00:03:00.000000Z'),
                        (NULL, 5, '2024-01-01T00:04:00.000000Z'),
                        (NULL, 6, '2024-01-01T00:05:00.000000Z'),
                        (NULL, 7, '2024-01-01T00:06:00.000000Z'),
                        (NULL, 8, '2024-01-01T00:07:00.000000Z'),
                        ('0', 9, '2024-01-02T00:00:00.000000Z')
                        """;
                execute(String.format(charsNullInsert, "chars_null"));
                execute(String.format(charsNullInsert, "chars_null_nat"));
                execute("ALTER TABLE chars_null CONVERT PARTITION TO PARQUET WHERE ts >= 0");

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

                forBothEngines(qe -> {
                    // Numeric comparisons on CHAR parse digit characters; pushing raw 5 instead of '5' (53)
                    // previously pruned all matching row groups.
                    final String[] digitEqPredicates = {
                            "c = 5::SHORT",
                            "c = 5::BYTE",
                            "c = 5::INT",
                            "c = 5.0"
                    };
                    for (String pred : digitEqPredicates) {
                        assertQuery("SELECT id FROM digits WHERE " + pred + " ORDER BY id")
                                .noLeakCheck()
                                .sizeMayVary()
                                .inferRandomAccess()
                                .returns("""
                                        id
                                        5
                                        6
                                        """);
                    }

                    // Multi-char SYMBOL, empty string '', and NULL must match native exactly without truncation or false pruning.
                    final String[] edgePredicates = {
                            "c = '56'::SYMBOL",
                            "c = ''",
                            "c = NULL",
                            "c IS NULL",
                            "c IS NOT NULL"
                    };
                    for (String pred : edgePredicates) {
                        final String expected = runSql(qe, "SELECT id FROM chars_null_nat WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        final String actual = runSql(qe, "SELECT id FROM chars_null WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        TestUtils.assertEquals(qe + " CHAR parity mismatch for: " + pred, expected, actual);
                    }

                    // Same-type CHAR = '5' and CHAR IN ('5', '6') MUST still prune row groups.
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery("SELECT id FROM digits WHERE c = '5' ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    id
                                    5
                                    6
                                    """);
                    Assert.assertTrue("Expected row groups skipped on " + qe + " for c = '5'",
                            ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery("SELECT id FROM digits WHERE c IN ('5', '6') ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    id
                                    5
                                    6
                                    7
                                    8
                                    """);
                    Assert.assertTrue("Expected row groups skipped on " + qe + " for c IN ('5', '6')",
                            ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                    // Non-digit CHAR row in a separate row group must NOT be pruned away when comparing against numeric bounds:
                    // '=' against SHORT clamps non-digits via EqLongChar ('a'..'d' -> 9), while DOUBLE comparisons raise
                    // ImplicitCastException via CharFunction.getDouble() on 'a'.
                    assertQuery("SELECT id FROM mixed WHERE c = 9::SHORT ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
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

                forBothEngines(qe -> {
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
                                .sizeMayVary()
                                .inferRandomAccess()
                                .returns("id\n");
                        Assert.assertTrue("Expected row groups skipped on " + qe + " for: " + predicate,
                                ParquetRowGroupFilter.getRowGroupsSkipped() > 0);
                    }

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
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns(allNonNullIds);
                    assertQuery("SELECT id FROM t WHERE i >= -2_147_483_648L ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns(allNonNullIds);
                    assertQuery("SELECT id FROM t WHERE i IN (-2_147_483_648L, 10L) ORDER BY id")
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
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
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testParquetOrHullNullOrderingLargeDateAndTimestampNsBounds() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                final String ddl = "CREATE TABLE %s (id INT, i INT, l LONG, ts2 TIMESTAMP, d DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
                execute(String.format(ddl, "pq"));
                execute(String.format(ddl, "nat"));
                final String insert = """
                        INSERT INTO %s VALUES
                        (1, 1, 1L, '2024-01-01T01:00:00.000000Z', '2024-01-01'::DATE, '2024-02-01T00:00:00.000000Z'),
                        (2, 2, 2L, '2024-01-01T06:00:00.000000Z', '2024-01-01'::DATE, '2024-02-01T00:01:00.000000Z'),
                        (3, 3, 3L, '2024-01-02T01:00:00.000000Z', '2024-01-02'::DATE, '2024-02-01T00:02:00.000000Z'),
                        (4, 4, 4L, '2024-01-02T06:00:00.000000Z', '2024-01-02'::DATE, '2024-02-01T00:03:00.000000Z'),
                        (5, 50, 50L, '2024-01-15T01:00:00.000000Z', '2024-01-15'::DATE, '2024-02-01T00:04:00.000000Z'),
                        (6, 51, 51L, '2024-01-15T06:00:00.000000Z', '2024-01-15'::DATE, '2024-02-01T00:05:00.000000Z'),
                        (7, 52, 52L, '2024-01-16T01:00:00.000000Z', '2024-01-16'::DATE, '2024-02-01T00:06:00.000000Z'),
                        (8, 53, 53L, '2024-01-16T06:00:00.000000Z', '2024-01-16'::DATE, '2024-02-01T00:07:00.000000Z'),
                        (9, NULL, NULL, NULL, NULL, '2024-02-01T00:08:00.000000Z'),
                        (10, NULL, NULL, NULL, NULL, '2024-02-01T00:09:00.000000Z'),
                        (11, NULL, NULL, NULL, NULL, '2024-02-01T00:10:00.000000Z'),
                        (12, NULL, NULL, NULL, NULL, '2024-02-01T00:11:00.000000Z'),
                        (13, 99, 99L, '2024-01-25T01:00:00.000000Z', '2024-01-25'::DATE, '2024-02-02T00:00:00.000000Z')
                        """;
                execute(String.format(insert, "pq"));
                execute(String.format(insert, "nat"));
                execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                final String nsDdl = "CREATE TABLE %s (id INT, ts_ns TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
                execute(String.format(nsDdl, "pq_ns"));
                execute(String.format(nsDdl, "nat_ns"));
                final String nsInsert = """
                        INSERT INTO %s VALUES
                        (1, '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:00:00.000000Z'),
                        (2, '2024-01-02T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:01:00.000000Z'),
                        (3, '2024-01-03T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:02:00.000000Z'),
                        (4, '2024-01-04T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:03:00.000000Z'),
                        (5, '2024-01-20T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:04:00.000000Z'),
                        (6, '2024-01-21T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:05:00.000000Z'),
                        (7, '2024-01-22T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-01T00:06:00.000000Z'),
                        (8, NULL, '2024-02-01T00:07:00.000000Z'),
                        (9, '2024-01-25T00:00:00.000000000Z'::TIMESTAMP_NS, '2024-02-02T00:00:00.000000Z')
                        """;
                execute(String.format(nsInsert, "pq_ns"));
                execute(String.format(nsInsert, "nat_ns"));
                execute("ALTER TABLE pq_ns CONVERT PARTITION TO PARQUET WHERE ts >= 0");

                forBothEngines(qe -> {
                    // 1) QuestDB SQL >= NULL and <= NULL match NULL rows; OR range hulls MUST NOT prune NULL row groups.
                    final String[] nullOrderingPredicates = {
                            "i = 1 OR i >= NULL::INT",
                            "i = 1 OR i <= NULL::INT",
                            "(i IS NULL AND i >= NULL::INT) OR i = 1",
                            "l = 1L OR l >= NULL::LONG",
                            "l = 1L OR l <= NULL::LONG",
                            "ts2 = '2024-01-01T01:00:00.000000Z' OR ts2 >= NULL::TIMESTAMP",
                            "d = '2024-01-01'::DATE OR d <= NULL::DATE"
                    };
                    for (String pred : nullOrderingPredicates) {
                        final String expected = runSql(qe, "SELECT id FROM nat WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        final String actual = runSql(qe, "SELECT id FROM pq WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        TestUtils.assertEquals(qe + " NULL-ordering OR parity mismatch for: " + pred, expected, actual);
                        Assert.assertTrue(qe + " expected NULL row 9 in result for: " + pred + "\n" + actual,
                                actual.contains("\n9\n"));
                    }

                    // Pure NULL-matching OR hull (i >= NULL OR i <= NULL) emits OP_IS_NULL and skips non-null row groups.
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    final String nullOnlyExpected = runSql(qe, "SELECT id FROM nat WHERE i >= NULL::INT OR i <= NULL::INT ORDER BY id", sqlExecutionContext);
                    final String nullOnlyActual = runSql(qe, "SELECT id FROM pq WHERE i >= NULL::INT OR i <= NULL::INT ORDER BY id", sqlExecutionContext);
                    TestUtils.assertEquals(qe + " pure NULL-ordering OR mismatch", nullOnlyExpected, nullOnlyActual);
                    Assert.assertTrue(qe + " expected row groups skipped for i >= NULL::INT OR i <= NULL::INT",
                            ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                    // 2) Large DATE values exceeding Long.MAX_VALUE / 1000 must NOT wrap silently when scaled to micros.
                    final String[] largeDatePredicates = {
                            "d = 9_223_372_036_854_776L::DATE OR d = '2024-01-01'::DATE",
                            "d = -9_223_372_036_854_776L::DATE OR d = '2024-01-01'::DATE",
                            "d <= 9_223_372_036_854_776L::DATE OR d <= '2024-01-01'::DATE",
                            "d >= -9_223_372_036_854_776L::DATE OR d >= '2024-01-01'::DATE",
                            "d IN ('2024-01-01', 9_223_372_036_854_776L::DATE)"
                    };
                    for (String pred : largeDatePredicates) {
                        final String expected = runSql(qe, "SELECT id FROM nat WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        final String actual = runSql(qe, "SELECT id FROM pq WHERE " + pred + " ORDER BY id", sqlExecutionContext);
                        TestUtils.assertEquals(qe + " large DATE OR/IN parity mismatch for: " + pred, expected, actual);
                    }

                    // 3) Out-of-nanos-range TIMESTAMP/DATE constants propagated via CTE into TIMESTAMP_NS OR/BETWEEN/IN
                    // reach ParquetPushdownPlanning after TemporalLiteralBinder and must NOT crash EXPLAIN or compile
                    // with unhandled ImplicitCastException, and must match native execution.
                    final String[] outOfRangeNsQueries = {
                            "WITH c AS (SELECT '2500-01-01T00:00:00.000000Z'::TIMESTAMP AS far_ts) "
                                    + "SELECT id FROM %s CROSS JOIN c "
                                    + "WHERE ts_ns = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS OR ts_ns < c.far_ts ORDER BY id",
                            "WITH c AS (SELECT '1500-01-01T00:00:00.000000Z'::TIMESTAMP AS early_ts) "
                                    + "SELECT id FROM %s CROSS JOIN c "
                                    + "WHERE ts_ns = '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS OR ts_ns > c.early_ts ORDER BY id",
                            "WITH c AS (SELECT '2500-01-01'::DATE AS far_d) "
                                    + "SELECT id FROM %s CROSS JOIN c "
                                    + "WHERE ts_ns BETWEEN '2024-01-01'::DATE AND c.far_d "
                                    + "OR ts_ns = '2024-01-02T00:00:00.000000000Z'::TIMESTAMP_NS ORDER BY id",
                            "WITH c AS (SELECT '2500-01-01T00:00:00.000000Z'::TIMESTAMP AS far_ts) "
                                    + "SELECT id FROM %s CROSS JOIN c "
                                    + "WHERE ts_ns IN ('2024-01-01', c.far_ts) ORDER BY id"
                    };
                    for (String template : outOfRangeNsQueries) {
                        final String pqSql = String.format(template, "pq_ns");
                        final String natSql = String.format(template, "nat_ns");
                        final String plan = explainPlan(qe, pqSql, sqlExecutionContext);
                        Assert.assertFalse(qe + " expected non-empty EXPLAIN for: " + pqSql, plan.isEmpty());
                        final String expected = runSqlOrError(qe, natSql, sqlExecutionContext);
                        final String actual = runSqlOrError(qe, pqSql, sqlExecutionContext);
                        TestUtils.assertEquals(qe + " TIMESTAMP_NS out-of-range parity mismatch for: " + pqSql, expected, actual);
                    }
                });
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

                // 8 row groups of 4 rows each inside 2024-02-01 (32 rows), plus 1 tail row on 2024-02-02:
                // RG 0 (id 1..4):   i=1..4,   v/str/sym='grp1_...'
                // RG 1 (id 5..8):   i=11..14, v/str/sym='grp2_...'
                // RG 2 (id 9..12):  i=41..44, v/str/sym='a\u007F_hit', 'a', 'esc_val', 'escXval'
                // RG 3 (id 13..16): i=51..54, Unicode boundary hits & immediate successors:
                //                   'a\u07FF_hit', 'a\u0800_next', 'a\uD7FF_hit', 'a\uE000_next'
                // RG 4 (id 17..20): i=61..64, Unicode boundary hits & immediate successors:
                //                   'a\uFFFF_hit', 'a\uD800\uDC00_next', 'a\uDBFF\uDFFF_hit', 'b_next'
                // RG 5 (id 21..24): i=71..74, '日本語_1', '日本語_2', '😀_smile', '\uDBFF\uDFFF_max'
                // RG 6 (id 25..28): i=91..94, '' (empty string!), 'zzz_2', 'zzz_3', 'zzz_4'
                // RG 7 (id 29..32): all nullable cols NULL (tests OP_IS_NOT_NULL & OP_IS_NULL pruning)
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
                        (13, 51::BYTE, 51::SHORT, 51, 51L, '2024-01-12T01:00:00.000000Z', '2024-01-12'::DATE, 'a\u07FF_hit', 'a\u07FF_hit', 'a\u07FF_hit', '2024-02-01T00:12:00.000000Z'),
                        (14, 52::BYTE, 52::SHORT, 52, 52L, '2024-01-12T06:00:00.000000Z', '2024-01-12'::DATE, 'a\u0800_next', 'a\u0800_next', 'a\u0800_next', '2024-02-01T00:13:00.000000Z'),
                        (15, 53::BYTE, 53::SHORT, 53, 53L, '2024-01-12T12:00:00.000000Z', '2024-01-12'::DATE, 'a\uD7FF_hit', 'a\uD7FF_hit', 'a\uD7FF_hit', '2024-02-01T00:14:00.000000Z'),
                        (16, 54::BYTE, 54::SHORT, 54, 54L, '2024-01-12T18:00:00.000000Z', '2024-01-12'::DATE, 'a\uE000_next', 'a\uE000_next', 'a\uE000_next', '2024-02-01T00:15:00.000000Z'),
                        (17, 61::BYTE, 61::SHORT, 61, 61L, '2024-01-14T01:00:00.000000Z', '2024-01-14'::DATE, 'a\uFFFF_hit', 'a\uFFFF_hit', 'a\uFFFF_hit', '2024-02-01T00:16:00.000000Z'),
                        (18, 62::BYTE, 62::SHORT, 62, 62L, '2024-01-14T06:00:00.000000Z', '2024-01-14'::DATE, 'a\uD800\uDC00_next', 'a\uD800\uDC00_next', 'a\uD800\uDC00_next', '2024-02-01T00:17:00.000000Z'),
                        (19, 63::BYTE, 63::SHORT, 63, 63L, '2024-01-14T12:00:00.000000Z', '2024-01-14'::DATE, 'a\uDBFF\uDFFF_hit', 'a\uDBFF\uDFFF_hit', 'a\uDBFF\uDFFF_hit', '2024-02-01T00:18:00.000000Z'),
                        (20, 64::BYTE, 64::SHORT, 64, 64L, '2024-01-14T18:00:00.000000Z', '2024-01-14'::DATE, 'b_next', 'b_next', 'b_next', '2024-02-01T00:19:00.000000Z'),
                        (21, 71::BYTE, 71::SHORT, 71, 71L, '2024-01-15T01:00:00.000000Z', '2024-01-15'::DATE, '日本語_1', '日本語_1', '日本語_1', '2024-02-01T00:20:00.000000Z'),
                        (22, 72::BYTE, 72::SHORT, 72, 72L, '2024-01-15T06:00:00.000000Z', '2024-01-15'::DATE, '日本語_2', '日本語_2', '日本語_2', '2024-02-01T00:21:00.000000Z'),
                        (23, 73::BYTE, 73::SHORT, 73, 73L, '2024-01-15T12:00:00.000000Z', '2024-01-15'::DATE, '😀_smile', '😀_smile', '😀_smile', '2024-02-01T00:22:00.000000Z'),
                        (24, 74::BYTE, 74::SHORT, 74, 74L, '2024-01-15T18:00:00.000000Z', '2024-01-15'::DATE, '\uDBFF\uDFFF_max', '\uDBFF\uDFFF_max', '\uDBFF\uDFFF_max', '2024-02-01T00:23:00.000000Z'),
                        (25, 91::BYTE, 91::SHORT, 91, 91L, '2024-01-25T01:00:00.000000Z', '2024-01-25'::DATE, '', '', '', '2024-02-01T00:24:00.000000Z'),
                        (26, 92::BYTE, 92::SHORT, 92, 92L, '2024-01-25T06:00:00.000000Z', '2024-01-25'::DATE, 'zzz_2', 'zzz_2', 'zzz_2', '2024-02-01T00:25:00.000000Z'),
                        (27, 93::BYTE, 93::SHORT, 93, 93L, '2024-01-25T12:00:00.000000Z', '2024-01-25'::DATE, 'zzz_3', 'zzz_3', 'zzz_3', '2024-02-01T00:26:00.000000Z'),
                        (28, 94::BYTE, 94::SHORT, 94, 94L, '2024-01-25T18:00:00.000000Z', '2024-01-25'::DATE, 'zzz_4', 'zzz_4', 'zzz_4', '2024-02-01T00:27:00.000000Z'),
                        (29, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:28:00.000000Z'),
                        (30, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:29:00.000000Z'),
                        (31, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:30:00.000000Z'),
                        (32, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-01T00:31:00.000000Z'),
                        (33, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-02-02T00:00:00.000000Z')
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
                        // Unicode encoding-length boundaries with real matching rows + immediate successor rows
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
                        // Empty string '' vs NULL row group pruning (OP_IS_NOT_NULL)
                        "starts_with(v, '')",
                        "v LIKE '%'",
                        "v LIKE '_'",
                        // Lossless widening casts
                        "i::LONG = 12L",
                        "i::LONG > 90L",
                        "i::LONG = -2_147_483_648L",
                        "i::LONG IN (1L, 12L)",
                        "i::LONG IS NULL",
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

                final String[] parityOnlyPredicates = {
                        // Case-insensitive ILIKE and empty LIKE pattern
                        "v ILIKE 'GRP1_%'",
                        "v LIKE ''",
                        // OR / NULL / multi-column / constant soundness checks (must never false-prune)
                        "i = 1 OR i IS NULL",
                        "i = 1 OR i IN (2, NULL)",
                        "i < 5 OR i > 10",
                        "i = 1 OR l = 2",
                        "i = 1 OR FALSE",
                        // BYTE/SHORT widened casts with NULL predicates (BYTE is never NULL, even on column top)
                        // and multi-value INT IN containing INT_NULL sentinel (declines pruning to avoid false NULL match)
                        "i::LONG IN (-2_147_483_648L, 12L)",
                        "b::INT IS NULL",
                        "b_top::INT IS NOT NULL"
                };

                forBothEngines(qe -> {
                    for (String predicate : prunedPredicates) {
                        final String expected = runSql(qe,
                                "SELECT id FROM nat WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        final String actual = runSql(qe,
                                "SELECT id FROM pq WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                        TestUtils.assertEquals(qe + " native vs Parquet mismatch for: " + predicate, expected, actual);
                        if (ParquetRowGroupFilter.getRowGroupsSkipped() == 0) {
                            final String plan = explainPlan(qe,
                                    "SELECT id FROM pq WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                            Assert.fail(qe + " expected Parquet row groups skipped for: " + predicate + "\nplan:\n" + plan);
                        }
                    }

                    // Pin exact hits on Unicode boundary prefixes (hit row kept, immediate successor excluded).
                    TestUtils.assertEquals("id\n13\n", runSql(qe, "SELECT id FROM pq WHERE starts_with(v, 'a\u07FF') ORDER BY id", sqlExecutionContext));
                    TestUtils.assertEquals("id\n15\n", runSql(qe, "SELECT id FROM pq WHERE starts_with(v, 'a\uD7FF') ORDER BY id", sqlExecutionContext));
                    TestUtils.assertEquals("id\n17\n", runSql(qe, "SELECT id FROM pq WHERE starts_with(v, 'a\uFFFF') ORDER BY id", sqlExecutionContext));
                    TestUtils.assertEquals("id\n19\n", runSql(qe, "SELECT id FROM pq WHERE starts_with(v, 'a\uDBFF\uDFFF') ORDER BY id", sqlExecutionContext));
                    TestUtils.assertEquals("id\n24\n", runSql(qe, "SELECT id FROM pq WHERE starts_with(v, '\uDBFF\uDFFF') ORDER BY id", sqlExecutionContext));

                    // Verify empty string row 25 is kept by starts_with(v, '') / LIKE '%' and excluded by LIKE '_'.
                    final String emptyStartsWith = runSql(qe, "SELECT id FROM pq WHERE starts_with(v, '') ORDER BY id", sqlExecutionContext);
                    Assert.assertTrue(qe + " expected empty-string row 25 in starts_with(v, '')", emptyStartsWith.contains("\n25\n"));
                    Assert.assertFalse(qe + " expected NULL row 29 excluded from starts_with(v, '')", emptyStartsWith.contains("\n29\n"));
                    final String likeUnderscore = runSql(qe, "SELECT id FROM pq WHERE v LIKE '_' ORDER BY id", sqlExecutionContext);
                    Assert.assertFalse(qe + " expected empty-string row 25 excluded from v LIKE '_'", likeUnderscore.contains("\n25\n"));
                    Assert.assertTrue(qe + " expected single-char row 10 in v LIKE '_'", likeUnderscore.contains("\n10\n"));

                    for (String predicate : parityOnlyPredicates) {
                        final String expected = runSql(qe,
                                "SELECT id FROM nat WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                        final String actual = runSql(qe,
                                "SELECT id FROM pq WHERE " + predicate + " ORDER BY id", sqlExecutionContext);
                        TestUtils.assertEquals(qe + " soundness parity mismatch for: " + predicate, expected, actual);
                    }

                    // Pin column-top BYTE::INT IS NOT NULL returns all 33 rows.
                    TestUtils.assertEquals("c\n33\n", runSql(qe, "SELECT count() AS c FROM pq WHERE b_top::INT IS NOT NULL", sqlExecutionContext));
                });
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
                    appendFact(writer, 1, 1e308, 3e38f, 10);
                    appendFact(writer, 1, 1e308, 3e38f, 20);
                    appendFact(writer, 2, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, 30);
                    appendFact(writer, 3, Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, 40);
                    appendFact(writer, 4, Double.POSITIVE_INFINITY, 1.0f, 50);
                    appendFact(writer, 4, Double.NEGATIVE_INFINITY, 2.0f, 60);
                    appendFact(writer, 5, Double.NaN, Float.NaN, Integer.MIN_VALUE);
                    appendFact(writer, 6, 10.5, 4.0f, 70);
                    appendFact(writer, 6, 14.5, 8.0f, 90);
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

                final double[] expectedAd = {
                        Double.NaN, Double.POSITIVE_INFINITY, Double.NaN, Double.NEGATIVE_INFINITY,
                        12.5, Double.NaN, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY
                };
                final double[] expectedAf = {
                        1.5, Double.POSITIVE_INFINITY, Double.NaN, Double.NEGATIVE_INFINITY,
                        6.0, Double.NaN, (double) 3e38f, Double.POSITIVE_INFINITY
                };

                forBothEngines(qe -> {
                    assertQuery(unhinted).noLeakCheck().sizeMayVary().inferRandomAccess().returns(expected);
                    assertQuery(hinted).noLeakCheck().sizeMayVary().inferRandomAccess().returns(expected);

                    // CursorPrinter renders non-finite doubles as "null", so verify raw IEEE-754 double values
                    // directly via Record.getDouble(): hinted MUST match unhinted on both engines.
                    for (String sql : new String[]{unhinted, hinted}) {
                        try (RecordCursorFactory factory = select(sql);
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int row = 0;
                            while (cursor.hasNext()) {
                                final double ad = cursor.getRecord().getDouble(1);
                                final double af = cursor.getRecord().getDouble(2);
                                Assert.assertEquals(qe + " ad mismatch on row " + row + " for " + sql, expectedAd[row], ad, 0.0);
                                Assert.assertEquals(qe + " af mismatch on row " + row + " for " + sql, expectedAf[row], af, 0.0);
                                row++;
                            }
                            Assert.assertEquals(expectedAd.length, row);
                        }
                    }

                    if (qe == QueryEngine.BATCH) {
                        final String plan = explainPlan(qe, hinted, sqlExecutionContext);
                        Assert.assertFalse("Expected place_group_by followed for avg(DOUBLE)/avg(FLOAT), plan:\n" + plan,
                                plan.contains("ignored"));
                        Assert.assertTrue("Expected two Group By operators (partial below join + final above), plan:\n" + plan,
                                countOccurrences(plan, "Group By") >= 2);
                    }
                });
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
                final long emptyStart = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-10T00:00:00.000000Z");
                final long emptyEnd = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-11T00:00:00.000000Z");

                try (TableReader reader = getReader("t");
                     MatViewRefreshSqlExecutionContext refreshCtx = new MatViewRefreshSqlExecutionContext(engine, 1)) {
                    refreshCtx.of(reader);

                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                        refreshCtx.setQueryEngine(qe);
                        refreshCtx.setRange(day2Start, day3Start, ColumnType.TIMESTAMP_MICRO);

                        // 1) No WHERE clause: must honor overridden intrinsics and keep POSTING_DISTINCT fast path.
                        final String noWhere = "SELECT DISTINCT sym FROM t ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " no-WHERE posting distinct",
                                "sym\nB\nC\n", runSql(qe, noWhere, refreshCtx));
                        assertPostingDistinctPlan(qe, explainPlan(qe, noWhere, refreshCtx));

                        // 2) Static WHERE clause overlapping Day 2: intersection returns ONLY Day 2 symbols ('B', 'C').
                        final String withWhere = "SELECT DISTINCT sym FROM t WHERE ts >= '2024-01-01T00:00:00.000000Z' ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " with-WHERE posting distinct",
                                "sym\nB\nC\n", runSql(qe, withWhere, refreshCtx));
                        assertPostingDistinctPlan(qe, explainPlan(qe, withWhere, refreshCtx));

                        // 3) Static WHERE clause disjoint from Day 2: must return 0 rows.
                        final String disjointWhere = "SELECT DISTINCT sym FROM t WHERE ts < '2024-01-02T00:00:00.000000Z' ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " disjoint-WHERE posting distinct",
                                "sym\n", runSql(qe, disjointWhere, refreshCtx));

                        // 4) Dynamic runtime interval (deterministic scalar subquery) + overridden intrinsics:
                        // must intersect with Day 2 and keep POSTING_DISTINCT fast path.
                        final String runtimeWhere = "SELECT DISTINCT sym FROM t WHERE ts >= (SELECT min(ts) FROM t) ORDER BY sym";
                        TestUtils.assertEquals("Engine " + qe + " runtime-interval posting distinct",
                                "sym\nB\nC\n", runSql(qe, runtimeWhere, refreshCtx));
                        assertPostingDistinctPlan(qe, explainPlan(qe, runtimeWhere, refreshCtx));

                        // 5) Empty overridden intrinsics range: must return 0 rows.
                        refreshCtx.setRange(emptyStart, emptyEnd, ColumnType.TIMESTAMP_MICRO);
                        TestUtils.assertEquals("Engine " + qe + " empty-range posting distinct",
                                "sym\n", runSql(qe, noWhere, refreshCtx));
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

                forBothEngines(qe -> {
                    // TIMESTAMP(ts) over JoinPlan followed by ORDER BY must keep designated timestamp metadata
                    // and work cleanly as input to SAMPLE BY.
                    final String joinTsSql = "(SELECT a.ts, b.v FROM a JOIN b ON a.k = b.k) TIMESTAMP(ts) ORDER BY ts";
                    try (RecordCursorFactory factory = select(joinTsSql)) {
                        Assert.assertEquals(qe + " designated timestamp must be preserved over JOIN + ORDER BY",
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
                        Assert.assertEquals(qe + " designated timestamp must be preserved over WINDOW + ORDER BY",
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

                forBothEngines(qe -> {
                    assertQuery(sql)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .returns("""
                                    sym\ttag
                                    S1\t1
                                    S2\t1
                                    """);
                    if (qe == QueryEngine.BATCH) {
                        final String plan = explainPlan(qe, sql, sqlExecutionContext);
                        Assert.assertTrue("Expected Distinct Index Scan in plan:\n" + plan,
                                plan.contains("Distinct Index Scan"));
                        Assert.assertTrue("Expected Level-4 Dynamic Filter attached above Distinct Index Scan, plan:\n" + plan,
                                plan.contains("Dynamic Filter"));
                    }
                });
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

                forBothEngines(qe -> {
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

                    // Non-shared LATEST ON must STILL use the fused LatestBy fast path (both full and indexed).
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
                    final String latestPlan = explainPlan(qe, nonSharedLatest, sqlExecutionContext);
                    if (qe == QueryEngine.BATCH) {
                        Assert.assertTrue("Expected fused Latest By backward scan on BATCH, plan:\n" + latestPlan,
                                latestPlan.contains("Latest By") && latestPlan.contains("order: ts desc"));
                    } else {
                        Assert.assertTrue("Expected fused LatestBy on LEGACY, plan:\n" + latestPlan,
                                latestPlan.contains("LatestBy"));
                    }

                    final String nonSharedIndexedLatest = "SELECT sym, v, ts FROM t WHERE sym = 'A' LATEST ON ts PARTITION BY sym";
                    assertQuery(nonSharedIndexedLatest)
                            .noLeakCheck()
                            .sizeMayVary()
                            .inferRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    sym\tv\tts
                                    A\t5\t2024-01-01T05:00:00.000000Z
                                    """);
                    final String indexedLatestPlan = explainPlan(qe, nonSharedIndexedLatest, sqlExecutionContext);
                    if (qe == QueryEngine.BATCH) {
                        Assert.assertTrue("Expected fused indexed Latest By on BATCH, plan:\n" + indexedLatestPlan,
                                indexedLatestPlan.contains("Latest By") && indexedLatestPlan.contains("Index Scan"));
                    } else {
                        Assert.assertTrue("Expected fused indexed LatestBy backward scan on LEGACY, plan:\n" + indexedLatestPlan,
                                indexedLatestPlan.contains("Index backward scan on: sym"));
                    }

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
                    assertPostingDistinctPlan(qe, explainPlan(qe, nonSharedDistinct, sqlExecutionContext));
                });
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

    private static void assertGroupingKeysExclude(QueryEngine qe, String plan, String liftedExpr) {
        final String liftedNoSpace = liftedExpr.replace(" ", "");
        boolean hasGroupByNode = false;
        boolean hasLiftedProjection = false;
        final String[] lines = plan.split("\n");
        if (qe == QueryEngine.BATCH) {
            int groupById = -1;
            int projectionId = -1;
            for (String line : lines) {
                if (line.contains("Group By")) {
                    groupById = extractBatchNodeId(line);
                    hasGroupByNode = true;
                } else if (line.contains("Projection")) {
                    projectionId = extractBatchNodeId(line);
                }
            }
            Assert.assertTrue("Expected Group By node in BATCH plan:\n" + plan, hasGroupByNode && groupById >= 0);
            Assert.assertTrue("Expected Projection node in BATCH plan:\n" + plan, projectionId >= 0);
            final String groupByPrefix = groupById + " - ";
            final String projPrefix = projectionId + " - ";
            boolean isKeyLineChecked = false;
            for (String line : lines) {
                final String trimmed = line.trim();
                if (trimmed.startsWith(groupByPrefix) && trimmed.contains("keys:")) {
                    isKeyLineChecked = true;
                    Assert.assertFalse("Expected " + liftedExpr + " lifted out of Group By keys, plan:\n" + plan,
                            trimmed.contains(liftedExpr) || trimmed.contains(liftedNoSpace));
                }
                if (trimmed.startsWith(projPrefix) && (trimmed.contains(liftedExpr) || trimmed.contains(liftedNoSpace))) {
                    hasLiftedProjection = true;
                }
            }
            Assert.assertTrue("Expected Group By keys line in BATCH plan:\n" + plan, isKeyLineChecked);
            Assert.assertTrue("Expected " + liftedExpr + " in outer Projection, plan:\n" + plan, hasLiftedProjection);
        } else {
            boolean isInGroupBy = false;
            boolean isKeyLineChecked = false;
            for (String line : lines) {
                final String trimmed = line.trim();
                if (trimmed.startsWith("GroupBy")) {
                    hasGroupByNode = true;
                    isInGroupBy = true;
                } else if (isInGroupBy && trimmed.startsWith("keys:")) {
                    isKeyLineChecked = true;
                    Assert.assertFalse("Expected " + liftedExpr + " lifted out of GroupBy keys, plan:\n" + plan,
                            trimmed.contains(liftedExpr) || trimmed.contains(liftedNoSpace));
                    isInGroupBy = false;
                } else if (trimmed.startsWith("VirtualRecord") || trimmed.startsWith("functions:")) {
                    if (trimmed.contains(liftedExpr) || trimmed.contains(liftedNoSpace)) {
                        hasLiftedProjection = true;
                    }
                }
            }
            Assert.assertTrue("Expected GroupBy node with keys in LEGACY plan:\n" + plan, hasGroupByNode && isKeyLineChecked);
            Assert.assertTrue("Expected " + liftedExpr + " in outer VirtualRecord, plan:\n" + plan, hasLiftedProjection);
        }
    }

    private static void assertPostingDistinctPlan(QueryEngine qe, String plan) {
        if (qe == QueryEngine.BATCH) {
            Assert.assertTrue("Expected Distinct Index Scan fast path on BATCH, plan:\n" + plan,
                    plan.contains("Distinct Index Scan"));
        } else {
            Assert.assertTrue("Expected PostingIndex op: distinct fast path on LEGACY, plan:\n" + plan,
                    plan.contains("PostingIndex") && plan.contains("op: distinct"));
        }
    }

    private static int countOccurrences(String text, String sub) {
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(sub, idx)) >= 0) {
            count++;
            idx += sub.length();
        }
        return count;
    }

    private static int extractBatchNodeId(String tableLine) {
        final int firstPipe = tableLine.indexOf('|');
        if (firstPipe < 0) {
            return -1;
        }
        final int secondPipe = tableLine.indexOf('|', firstPipe + 1);
        if (secondPipe < 0) {
            return -1;
        }
        final String idText = tableLine.substring(firstPipe + 1, secondPipe).replace("*", "").trim();
        return Integer.parseInt(idText);
    }

    private static DirectArray newDoubleArray2d() {
        final DirectArray array = new DirectArray(configuration);
        array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2));
        array.setDimLen(0, 1);
        array.setDimLen(1, 2);
        array.applyShape();
        final MemoryA mem = array.startMemoryA();
        mem.putDouble(1.0);
        mem.putDouble(2.0);
        return array;
    }

    private void assertCairoFailure(String sql, String expectedMessagePart) {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
                    cursor.getRecord().getInt(i);
                }
            }
            Assert.fail("Expected CairoException for: " + sql);
        } catch (CairoException expected) {
            if (expectedMessagePart != null) {
                Assert.assertTrue("Expected '" + expectedMessagePart + "', got: " + expected.getMessage(),
                        expected.getMessage().contains(expectedMessagePart));
            }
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

    private void forBothEngines(EngineCheck check) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                sqlExecutionContext.setQueryEngine(qe);
                check.run(qe);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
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

    private String runSqlOrError(QueryEngine queryEngine, String sql, SqlExecutionContext context) {
        try {
            return "OK:" + runSql(queryEngine, sql, context);
        } catch (ImplicitCastException e) {
            return "IMPLICIT_CAST";
        } catch (CairoException e) {
            return "CAIRO:" + e.getFlyweightMessage();
        } catch (SqlException e) {
            return "SQL:" + e.getFlyweightMessage();
        }
    }

    @FunctionalInterface
    private interface EngineCheck {
        void run(QueryEngine qe) throws Exception;
    }
}
