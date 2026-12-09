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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.join.MaterializedRecordCursorFactory;
import io.questdb.griffin.engine.join.OuterJoinNullCheck;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Regression tests for {@link io.questdb.griffin.engine.join.OuterJoinNullCheck} when a strict
 * {@link MaterializedRecordCursorFactory} wraps a keyed RIGHT or FULL outer join before a moved
 * key-less LEFT JOIN (for example, a post-outer CROSS JOIN carrying a non-copyable pseudo-type
 * such as ARRAY_STRING or RECORD over a stream GROUP BY / SAMPLE BY master).
 */
public class OuterJoinNullCheckMaterializeTest extends AbstractCairoTest {

    private static final String EXPECTED_ZERO_UNMATCHED = """
            c\ty\ttag\tk\ts\tdk
            2\t1\tL1\t2\t{public}\t1
            2\t2\tL2\t2\t{public}\t1
            3\t1\tL1\t3\t{public}\t1
            3\t2\tL2\t3\t{public}\t1
            3\t3\tL3\t3\t{public}\t1
            """;

    @Test
    public void testAllFourOuterJoinFactoriesWithUnmatchedRowsAndNullInLeft() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // Add an extra 1h bucket (c = 1) unmatched by r1 (for FULL JOIN unmatched-left rows),
            // a NULL row in l (where NULL >= NULL is true in QuestDB), and an unmatched row in r1 (k = 99).
            execute("INSERT INTO ts_src VALUES ('2024-01-01T02:00:00.000000Z', 6)");
            execute("INSERT INTO l VALUES (null, 'LNULL')");
            execute("INSERT INTO r1 VALUES (99)");
            execute("INSERT INTO r1_pad VALUES (99)");
            execute("INSERT INTO b VALUES (1), (99)");

            final String[][] cases = {
                    {"RIGHT", "r1", "a.c = r1.k", "", "Hash Right Outer Join Light"},
                    {"FULL", "r1", "a.c = r1.k", "", "Hash Full Outer Join Light"},
                    {"RIGHT", "(SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1", "a.c = r1.k", "", "Hash Right Outer Join\n"},
                    {"FULL", "(SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1", "a.c = r1.k", "", "Hash Full Outer Join\n"},
                    {"RIGHT", "r1", "a.c = r1.k AND a.c + r1.k > 0", "JOIN b ON a.c = b.k ", "Hash Right Outer Join Light"},
                    {"FULL", "r1", "a.c = r1.k AND a.c + r1.k > 0", "JOIN b ON a.c = b.k ", "Hash Full Outer Join Light"},
                    {"RIGHT", "(SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1", "a.c = r1.k AND a.c + r1.k > 0", "JOIN b ON a.c = b.k ", "Hash Right Outer Join\n"},
                    {"FULL", "(SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1", "a.c = r1.k AND a.c + r1.k > 0", "JOIN b ON a.c = b.k ", "Hash Full Outer Join\n"},
            };

            // Unmatched right row 99 must emit NULL left columns (never pairing with l.tag='LNULL').
            final String expectedRight = """
                    c\ty\ttag\tk\ts\tdk
                    2\t1\tL1\t2\t{public}\t1
                    2\t2\tL2\t2\t{public}\t1
                    3\t1\tL1\t3\t{public}\t1
                    3\t2\tL2\t3\t{public}\t1
                    3\t3\tL3\t3\t{public}\t1
                    null\tnull\t\t99\t{public}\t1
                    """;
            final String expectedFull = """
                    c\ty\ttag\tk\ts\tdk
                    2\t1\tL1\t2\t{public}\t1
                    2\t2\tL2\t2\t{public}\t1
                    3\t1\tL1\t3\t{public}\t1
                    3\t2\tL2\t3\t{public}\t1
                    3\t3\tL3\t3\t{public}\t1
                    1\t1\tL1\tnull\t{public}\t1
                    null\tnull\t\t99\t{public}\t1
                    """;

            for (String[] c : cases) {
                final String joinKw = c[0];
                final String r1Expr = c[1];
                final String onClause = c[2];
                final String midJoin = c[3];
                final String expectedFactory = c[4];

                final String sql = "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                        "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                        "LEFT JOIN l ON a.c >= l.y " +
                        midJoin +
                        joinKw + " JOIN " + r1Expr + " ON " + onClause + " " +
                        "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                        "JOIN d ON cur.k = d.k " +
                        "LIMIT -20";

                final String refSql = "SELECT a.c, a.y, a.tag, r1.k, cur.s, d.k dk " +
                        "FROM (" +
                        "  SELECT a.c, l.y, l.tag " +
                        "  FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                        "  LEFT JOIN l ON a.c >= l.y " +
                        "  " + midJoin +
                        ") a " +
                        joinKw + " JOIN " + r1Expr + " ON " + onClause + " " +
                        "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                        "JOIN d ON cur.k = d.k " +
                        "LIMIT -20";

                final String expected = joinKw.equals("RIGHT") ? expectedRight : expectedFull;
                final String plan = explainPlan(sql);
                assertPlanHasMaterializeUnderOuterJoinCheck(plan, expectedFactory);

                assertQuery(refSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testAllFourOuterJoinFactoriesZeroUnmatchedRows() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            final String[][] cases = {
                    // 1-2: HashOuterJoinLightRecordCursorFactory (RIGHT / FULL)
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "RIGHT JOIN r1 ON a.c = r1.k " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Right Outer Join Light"
                    },
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "FULL JOIN r1 ON a.c = r1.k " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Full Outer Join Light"
                    },
                    // 3-4: HashOuterJoinRecordCursorFactory (full-fat RIGHT / FULL)
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "RIGHT JOIN (SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1 ON a.c = r1.k " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Right Outer Join\n"
                    },
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "FULL JOIN (SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1 ON a.c = r1.k " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Full Outer Join\n"
                    },
                    // 5-6: HashOuterJoinFilteredLightRecordCursorFactory (RIGHT / FULL)
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "JOIN b ON a.c = b.k " +
                                    "RIGHT JOIN r1 ON a.c = r1.k AND a.c + r1.k > 0 " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Right Outer Join Light"
                    },
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "JOIN b ON a.c = b.k " +
                                    "FULL JOIN r1 ON a.c = r1.k AND a.c + r1.k > 0 " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Full Outer Join Light"
                    },
                    // 7-8: HashOuterJoinFilteredRecordCursorFactory (full-fat filtered RIGHT / FULL)
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "JOIN b ON a.c = b.k " +
                                    "RIGHT JOIN (SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1 ON a.c = r1.k AND a.c + r1.k > 0 " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Right Outer Join\n"
                    },
                    {
                            "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                                    "LEFT JOIN l ON a.c >= l.y " +
                                    "JOIN b ON a.c = b.k " +
                                    "FULL JOIN (SELECT r1.k FROM r1 JOIN r1_pad ON r1.k = r1_pad.k) r1 ON a.c = r1.k AND a.c + r1.k > 0 " +
                                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                                    "JOIN d ON cur.k = d.k LIMIT -10",
                            "Hash Full Outer Join\n"
                    }
            };

            for (String[] c : cases) {
                final String sql = c[0];
                final String expectedFactory = c[1];
                final String plan = explainPlan(sql);
                assertPlanHasMaterializeUnderOuterJoinCheck(plan, expectedFactory);
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(EXPECTED_ZERO_UNMATCHED);
            }
        });
    }

    @Test
    public void testCacheMemoryRingEnforcesJoinBudgetWithCapturedOuterJoinCheck() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 256);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 256);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 4);
        assertMemoryLeak(() -> {
            final RecordCursorFactory base = select("SELECT x, x::string s FROM long_sequence(500)");
            final EntityColumnFilter filter = new EntityColumnFilter();
            filter.of(base.getMetadata().getColumnCount());
            final RecordSink sink = RecordSinkFactory.getInstance(configuration, new BytecodeAssembler(), base.getMetadata(), filter);
            final OuterJoinNullCheck capturedCheck = new OuterJoinNullCheck(-1, null);
            try (MaterializedRecordCursorFactory factory = new MaterializedRecordCursorFactory(
                    configuration,
                    base,
                    sink,
                    true,
                    true,
                    false,
                    capturedCheck
            )) {
                Assert.assertTrue(factory.hasCapturedOuterJoinCheck());
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain until the 3-buffer CacheMemory ring hits maxBytes
                    }
                    Assert.fail("expected LimitOverflowException");
                } catch (LimitOverflowException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "materialized rows exceed the memory limit");
                }
            }
        });
    }

    @Test
    public void testMemoryLimitBreachDuringMaterializedOuterJoinCheckReleasesMemoryAndReusesFactory() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 256);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 4_096);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts_big (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ts_big SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L), x::int FROM long_sequence(500)");
            execute("CREATE TABLE l (y LONG, tag SYMBOL)");
            execute("INSERT INTO l VALUES (1, 'L1')");
            execute("CREATE TABLE r1 (k LONG)");
            execute("INSERT INTO r1 SELECT 1L FROM long_sequence(1)");
            execute("CREATE TABLE d (k LONG)");
            execute("INSERT INTO d VALUES (1)");

            final String sql = "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_big SAMPLE BY 1m) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -5";

            try (RecordCursorFactory factory = select(sql)) {
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(),
                        42,
                        MemoryTrackerWorkload.MAT_VIEW_REFRESH
                )) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain until MaterializedRecordCursor hits the query memory limit
                        }
                        Assert.fail("expected query memory limit breach");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded [workload=MAT_VIEW_REFRESH");
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals("all native memory including nullExtendedIndexes must be released", 0, tracker.getUsed());
                }

                // Reusing the same compiled factory without the tight memory limit must succeed cleanly.
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                c\ty\ttag\tk\ts\tdk
                                1\t1\tL1\t1\t{public}\t1
                                1\t1\tL1\t1\t{public}\t1
                                1\t1\tL1\t1\t{public}\t1
                                1\t1\tL1\t1\t{public}\t1
                                1\t1\tL1\t1\t{public}\t1
                                """);
            }
        });
    }

    @Test
    public void testMultipleOuterJoinsAndInterleavedMovedLeftJoins() throws Exception {
        // Two keyed RIGHT JOINs (r1 at index 2, r2 at index 4) with two moved key-less LEFT JOINs
        // interleaved around r1 (l1 at index 1, l2 at index 3), followed by a non-copyable CROSS JOIN
        // that materializes master over BOTH r1 and r2.
        //   - r1=2, r2=2 (matched across both): both l1 and l2 match 1-to-many after rewind.
        //   - r1=99, r2=99 (r1 NULL-extends a/l1, r2 matches r1): l1 MUST see NULL-extension (skip L1NULL),
        //     while l2 (written AFTER r1) MUST NOT see NULL-extension and must match l2 rows.
        //   - r2=77 (r2 NULL-extends everything before it): BOTH l1 and l2 MUST see NULL-extension.
        assertMemoryLeak(() -> {
            createBaseTables();
            execute("CREATE TABLE l1 (y LONG, tag SYMBOL)");
            execute("INSERT INTO l1 VALUES (1, 'L1_1'), (2, 'L1_2'), (null, 'L1NULL')");
            execute("CREATE TABLE l2 (z LONG, tag2 SYMBOL)");
            execute("INSERT INTO l2 VALUES (1, 'L2_1'), (50, 'L2_50'), (null, 'L2NULL')");
            execute("INSERT INTO r1 VALUES (99)");
            execute("CREATE TABLE r2 (k LONG)");
            execute("INSERT INTO r2 VALUES (2), (99), (77)");

            final String sql = "SELECT a.c, l1.y, l1.tag, r1.k r1k, l2.z, l2.tag2, r2.k r2k, cur.s, d.k " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l1 ON a.c >= l1.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "LEFT JOIN l2 ON r1.k >= l2.z " +
                    "RIGHT JOIN r2 ON r1.k = r2.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -50";

            final String refSql = "SELECT p2.c, p2.y, p2.tag, p2.r1k, p2.z, p2.tag2, r2.k r2k, cur.s, d.k " +
                    "FROM (" +
                    "  SELECT p1.c, p1.y, p1.tag, p1.r1k, l2.z, l2.tag2 " +
                    "  FROM (" +
                    "    SELECT p0.c, p0.y, p0.tag, r1.k r1k " +
                    "    FROM (" +
                    "      SELECT a.c, l1.y, l1.tag " +
                    "      FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "      LEFT JOIN l1 ON a.c >= l1.y" +
                    "    ) p0 " +
                    "    RIGHT JOIN r1 ON p0.c = r1.k" +
                    "  ) p1 " +
                    "  LEFT JOIN l2 ON p1.r1k >= l2.z" +
                    ") p2 " +
                    "RIGHT JOIN r2 ON p2.r1k = r2.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -50";

            final String plan = explainPlan(sql);
            assertPlanHasMaterializeUnderOuterJoinCheck(plan, "Hash Right Outer Join Light");

            // Expected rows:
            //   - r1k=2, r2k=2: l1 matches L1_1/L1_2, l2 matches L2_1.
            //   - r1k=99, r2k=99: l1 is NULL (never L1NULL), l2 matches L2_1 and L2_50.
            //   - r2k=77: both l1 and l2 are NULL (never L2NULL).
            final String expected = """
                    c\ty\ttag\tr1k\tz\ttag2\tr2k\ts\tk
                    2\t1\tL1_1\t2\t1\tL2_1\t2\t{public}\t1
                    2\t2\tL1_2\t2\t1\tL2_1\t2\t{public}\t1
                    null\tnull\t\t99\t1\tL2_1\t99\t{public}\t1
                    null\tnull\t\t99\t50\tL2_50\t99\t{public}\t1
                    null\tnull\t\tnull\tnull\t\t77\t{public}\t1
                    """;
            assertQuery(refSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNoOuterJoinCheckCaptureWhenNoPendingMovableLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // 1. Post-outer non-copyable CROSS JOIN with NO movable LEFT JOIN at all.
            final String noLeftSql = "SELECT a.c, r1.k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -10";
            assertQuery(noLeftSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Materialize")
                    .withPlanNotContaining("outerJoinCheck")
                    .returns("""
                            c\tk\ts\tdk
                            2\t2\t{public}\t1
                            3\t3\t{public}\t1
                            """);

            // 2. Movable LEFT JOIN runs BEFORE CROSS JOIN (no 5th table d), so Materialize wraps the
            // already-completed LEFT JOIN with no pending movable LEFT JOIN after it.
            final String leftBeforeCrossSql = "SELECT a.c, l.y, l.tag, r1.k, cur.s " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "LIMIT -10";
            final String leftBeforeCrossPlan = explainPlan(leftBeforeCrossSql);
            final int matIdx = leftBeforeCrossPlan.indexOf("Materialize");
            final int checkIdx = leftBeforeCrossPlan.indexOf("outerJoinCheck: true");
            Assert.assertTrue(
                    "Expected Materialize above Nested Loop Left Join:\n" + leftBeforeCrossPlan,
                    matIdx >= 0 && matIdx < checkIdx
            );
            assertQuery(leftBeforeCrossSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Materialize", "outerJoinCheck: true")
                    .returns("""
                            c\ty\ttag\tk\ts
                            2\t1\tL1\t2\t{public}
                            2\t2\tL2\t2\t{public}
                            3\t1\tL1\t3\t{public}
                            3\t2\tL2\t3\t{public}
                            3\t3\tL3\t3\t{public}
                            """);
        });
    }

    @Test
    public void testRewindViaTightLimitExplicitToTopPartialReadOuterCrossJoinAndRecordType() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            // 1. Tight negative LIMIT (-2 < 5 pass-1 rows): previously returned 0 rows.
            final String tightLimitSql = "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -2";
            assertQuery(tightLimitSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ty\ttag\tk\ts\tdk
                            3\t2\tL2\t3\t{public}\t1
                            3\t3\tL3\t3\t{public}\t1
                            """);

            // 2. Explicit toTop(), partial read + toTop() + full read, and factory reuse across getCursor() calls.
            final String noLimitSql = "SELECT a.c, l.y, l.tag, r1.k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k";
            assertQuery(noLimitSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(EXPECTED_ZERO_UNMATCHED);
            try (RecordCursorFactory factory = select(noLimitSql)) {
                for (int exec = 0; exec < 2; exec++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // Partial read of 1 row before exhausting baseCursor, then rewind.
                        Assert.assertTrue(cursor.hasNext());
                        cursor.toTop();
                        for (int pass = 0; pass < 3; pass++) {
                            TestUtils.assertCursor(EXPECTED_ZERO_UNMATCHED, cursor, factory.getMetadata(), true, sink);
                            cursor.toTop();
                        }
                    }
                }
            }

            // 3. Pure-SQL outer CROSS JOIN rewind (projecting cur.s so it is not pruned).
            final String outerCrossSql = "SELECT o.ox, sub.c, sub.y, sub.tag, sub.rk, sub.s " +
                    "FROM (SELECT x ox FROM long_sequence(2)) o " +
                    "CROSS JOIN (" +
                    "  SELECT a.c, l.y, l.tag, r1.k rk, cur.s " +
                    "  FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "  LEFT JOIN l ON a.c >= l.y " +
                    "  RIGHT JOIN r1 ON a.c = r1.k " +
                    "  CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "  JOIN d ON cur.k = d.k" +
                    ") sub";
            assertQuery(outerCrossSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ox\tc\ty\ttag\trk\ts
                            1\t2\t1\tL1\t2\t{public}
                            1\t2\t2\tL2\t2\t{public}
                            1\t3\t1\tL1\t3\t{public}
                            1\t3\t2\tL2\t3\t{public}
                            1\t3\t3\tL3\t3\t{public}
                            2\t2\t1\tL1\t2\t{public}
                            2\t2\t2\tL2\t2\t{public}
                            2\t3\t1\tL1\t3\t{public}
                            2\t3\t2\tL2\t3\t{public}
                            2\t3\t3\tL3\t3\t{public}
                            """);

            // 4. RECORD pseudo-type via pg_catalog.pg_database().
            final String recordSql = "SELECT a.c, l.y, l.tag, r1.k, (cur.r).oid oid, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT pg_catalog.pg_database() r, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -10";
            assertQuery(recordSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\ty\ttag\tk\toid\tdk
                            2\t1\tL1\t2\t1\t1
                            2\t2\tL2\t2\t1\t1
                            3\t1\tL1\t3\t1\t1
                            3\t2\tL2\t3\t1\t1
                            3\t3\tL3\t3\t1\t1
                            """);
        });
    }

    @Test
    public void testRuntimeConstGateAcrossMaterializedOuterJoinFactoryReuse() throws Exception {
        // Exercises RuntimeConstGateRecordCursorFactory both BELOW and ABOVE Materialize across
        // repeated factory executions toggling $1 across 0, 1, 0, NULL, 1 (specifically verifying
        // that a false gate above a previously closed Materialize never dereferences freed memory).
        assertMemoryLeak(() -> {
            createBaseTables();
            execute("INSERT INTO l VALUES (null, 'LNULL')");
            execute("INSERT INTO r1 VALUES (99)");
            execute("CREATE TABLE r2 (k LONG)");
            execute("INSERT INTO r2 VALUES (2), (99), (77)");

            // 1. Gate ABOVE Materialize: predicate names both d.k and r1.k and folds to $1 > 0, placing a
            // RuntimeConstGateRecordCursorFactory above Materialize (and HashJoin d) and below r2. When
            // $1 <= 0 or NULL, Materialize never opens (even after a prior open+close) and r2 emits only
            // unmatched right rows.
            final String gateAboveMatSql = "SELECT a.c, l.y, l.tag, r1.k r1k, r2.k r2k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k AND ((d.k + r1.k > 0 AND false) OR $1 > 0) " +
                    "RIGHT JOIN r2 ON r1.k = r2.k " +
                    "LIMIT -20";

            // 2. Gate directly BELOW Materialize and ABOVE r1: predicate names r1.k and folds to $1 > 0,
            // leaving r1 unopened under Materialize while r2 emits unmatched right rows.
            final String gateDirectlyBelowMatSql = "SELECT a.c, l.y, l.tag, r1.k r1k, r2.k r2k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k AND ((r1.k > 0 AND false) OR $1 > 0) " +
                    "RIGHT JOIN r2 ON r1.k = r2.k " +
                    "LIMIT -20";

            // 3. Gate BETWEEN r1 and r2, both under Materialize: when $1 <= 0 or NULL, r1 never opens
            // while r2 emits unmatched right rows that Materialize captures and replays.
            final String gateBetweenOuterJoinsUnderMatSql = "SELECT a.c, l.y, l.tag, r1.k r1k, r2.k r2k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "JOIN b ON r1.k = b.k AND ((r1.k > 0 AND false) OR $1 > 0) " +
                    "RIGHT JOIN r2 ON b.k = r2.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -20";

            final String expectedGateAboveFalse = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    null\tnull\t\tnull\t99\t\tnull
                    null\tnull\t\tnull\t77\t\tnull
                    null\tnull\t\tnull\t2\t\tnull
                    """;
            final String expectedGateAboveTrue = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    2\t1\tL1\t2\t2\t{public}\t1
                    2\t2\tL2\t2\t2\t{public}\t1
                    null\tnull\t\t99\t99\t{public}\t1
                    null\tnull\t\tnull\t77\t\tnull
                    """;
            final String expectedGateBelowFalse = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    null\tnull\t\tnull\t99\t{public}\t1
                    null\tnull\t\tnull\t77\t{public}\t1
                    null\tnull\t\tnull\t2\t{public}\t1
                    """;
            final String expectedGateBelowTrue = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    2\t1\tL1\t2\t2\t{public}\t1
                    2\t2\tL2\t2\t2\t{public}\t1
                    null\tnull\t\tnull\t99\t{public}\t1
                    null\tnull\t\tnull\t77\t{public}\t1
                    """;

            assertGateAcrossExecutions(gateAboveMatSql, true, expectedGateAboveFalse, expectedGateAboveTrue);
            assertGateAcrossExecutions(gateDirectlyBelowMatSql, false, expectedGateAboveFalse, expectedGateAboveTrue);
            assertGateAcrossExecutions(gateBetweenOuterJoinsUnderMatSql, false, expectedGateBelowFalse, expectedGateBelowTrue);
        });
    }

    private static void assertPlanHasMaterializeUnderOuterJoinCheck(String plan, String expectedOuterJoinFactory) {
        final int outerJoinCheckIdx = plan.indexOf("outerJoinCheck: true");
        final int materializeIdx = plan.indexOf("Materialize");
        final int outerJoinIdx = materializeIdx >= 0 ? plan.indexOf(expectedOuterJoinFactory, materializeIdx) : -1;
        Assert.assertTrue("Expected outerJoinCheck: true in plan:\n" + plan, outerJoinCheckIdx >= 0);
        Assert.assertTrue("Expected Materialize in plan:\n" + plan, materializeIdx >= 0);
        Assert.assertTrue("Expected '" + expectedOuterJoinFactory + "' below Materialize in plan:\n" + plan, outerJoinIdx >= 0);
        Assert.assertTrue("Expected outerJoinCheck above Materialize in plan:\n" + plan, outerJoinCheckIdx < materializeIdx);
    }

    private static String explainPlan(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }

    private void assertGateAcrossExecutions(String sql, boolean expectGateAboveMaterialize, String expectedFalse, String expectedTrue) throws Exception {
        try {
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            final String plan = explainPlan(sql);
            assertPlanHasMaterializeUnderOuterJoinCheck(plan, "Hash Right Outer Join Light");
            final int gateIdx = plan.indexOf("Filter filter: 0<$0::int");
            final int matIdx = plan.indexOf("Materialize");
            Assert.assertTrue("Expected folded runtime-const gate in plan:\n" + plan, gateIdx >= 0);
            if (expectGateAboveMaterialize) {
                Assert.assertTrue("Expected gate above Materialize in plan:\n" + plan, gateIdx < matIdx);
            } else {
                Assert.assertTrue("Expected gate below Materialize in plan:\n" + plan, gateIdx > matIdx);
            }
            final ObjList<BindVarTuple> bindCases = new ObjList<>(5);
            bindCases.add(BindVarTuple.ok("$1=0", expectedFalse, s -> s.setInt(0, 0)));
            bindCases.add(BindVarTuple.ok("$1=1", expectedTrue, s -> s.setInt(0, 1)));
            bindCases.add(BindVarTuple.ok("$1=0 again", expectedFalse, s -> s.setInt(0, 0)));
            bindCases.add(BindVarTuple.ok("$1=NULL", expectedFalse, s -> s.setInt(0, Numbers.INT_NULL)));
            bindCases.add(BindVarTuple.ok("$1=1 again", expectedTrue, s -> s.setInt(0, 1)));
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(bindCases);
        } finally {
            bindVariableService.clear();
        }
    }

    private void createBaseTables() throws Exception {
        execute("CREATE TABLE ts_src (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO ts_src VALUES " +
                "('2024-01-01T00:00:00.000000Z', 1)," +
                "('2024-01-01T00:10:00.000000Z', 2)," +
                "('2024-01-01T01:00:00.000000Z', 3)," +
                "('2024-01-01T01:10:00.000000Z', 4)," +
                "('2024-01-01T01:20:00.000000Z', 5)");
        execute("CREATE TABLE l (y LONG, tag SYMBOL)");
        execute("INSERT INTO l VALUES (1, 'L1'), (2, 'L2'), (3, 'L3')");
        execute("CREATE TABLE b (k LONG)");
        execute("INSERT INTO b VALUES (2), (3)");
        execute("CREATE TABLE r1 (k LONG)");
        execute("INSERT INTO r1 VALUES (2), (3)");
        execute("CREATE TABLE r1_pad (k LONG)");
        execute("INSERT INTO r1_pad VALUES (2), (3)");
        execute("CREATE TABLE d (k LONG)");
        execute("INSERT INTO d VALUES (1)");
    }
}
