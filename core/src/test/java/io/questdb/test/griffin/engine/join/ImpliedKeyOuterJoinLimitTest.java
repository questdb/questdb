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

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * A RIGHT or FULL join whose ON residual NULL-extends it, with a key a later WHERE implies: the join matches the rows
 * of the NULL key chain it hashes to its probed rows only once the probe ends, in batches that grow with the
 * evaluations of the passes over the probed rows before them, up to the rows a LIMIT that reads the first rows reads,
 * so that a consumer that stops early stops it early.
 * <p>
 * Tables {@code a} and {@code b} hold, as (id, k, v): a1 (1, 1, 10), a2 (2, 2, 1), a3 (3, NULL, 10), a4 (4, NULL, 1),
 * a5 (5, 1, 1), a6 (6, 2, 30), a7 (7, NULL, -5); b10 (10, 1, 5), b11 (11, 1, 20), b12 (12, NULL, 5),
 * b13 (13, NULL, 50), b14 (14, 3, 2), b15 (15, NULL, 9), b16 (16, NULL, 11), b17 (17, NULL, 60), b19 (19, 5, 0). The
 * ON residual {@code a.v >= b.v} pairs a1 and a3 with b10, b12, b14, b15 and b19, a6 with every b row but b13 and
 * b17, and a2, a4 and a5 with b19. The WHERE {@code a.k = b.k}, which matches NULL to NULL, keeps the pairs (1, 10),
 * (3, 12) and (3, 15), the NULL-extended a7, as no b row pairs with it, and the NULL-extended b13 and b17, as no a row
 * pairs with them. The NULL key rows b16 and a4 pair only with rows of other keys, a6 and b19, which a pass over the
 * probed rows finds when the join defers matching them. Table {@code a_big} adds to {@code a} ten rows with keys no b
 * row has and {@code v} -100, which pair with no b row, so the WHERE drops them: the join over it hashes {@code b},
 * the smaller input, and over {@code a} it hashes {@code a}.
 */
public class ImpliedKeyOuterJoinLimitTest extends AbstractCairoTest {
    private static final String FULL_ROWS = """
            a_id\tb_id
            null\t13
            null\t17
            1\t10
            3\t12
            3\t15
            7\tnull
            """;
    private static final String RIGHT_ROWS = """
            a_id\tb_id
            null\t13
            null\t17
            1\t10
            3\t12
            3\t15
            """;

    @Test
    public void testBindLimitDefersNullKeyMatch() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT * FROM (" + join("a_big", "FULL") + " LIMIT $1) ORDER BY a_id, b_id";
            bindVariableService.setLong(0, 3);
            // only execution knows the rows the LIMIT reads, which leaves the batches the bound of a join without one
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Limit", "limit: $1", "Hash Full Join", "condition: a.k = b.k", "filter: a.v >= b.v")
                    .assertsPlanContaining("nullKeyMatchBatch: 4096");
            // a1 comes first, a3 with its two pairs next, then a7; the hashed b13 and b17 come last
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("first row", """
                    a_id\tb_id
                    1\t10
                    """, s -> s.setLong(0, 1)));
            cases.add(BindVarTuple.ok("probed rows of a1 and a3", """
                    a_id\tb_id
                    1\t10
                    3\t12
                    3\t15
                    """, s -> s.setLong(0, 3)));
            cases.add(BindVarTuple.ok("probed rows", """
                    a_id\tb_id
                    1\t10
                    3\t12
                    3\t15
                    7\tnull
                    """, s -> s.setLong(0, 4)));
            cases.add(BindVarTuple.ok("hashed rows", """
                    a_id\tb_id
                    null\t13
                    null\t17
                    """, s -> s.setLong(0, -2)).expectSize(true));
            cases.add(BindVarTuple.ok("no row", "a_id\tb_id\n", s -> s.setLong(0, 0)));
            cases.add(BindVarTuple.ok("every row", FULL_ROWS, s -> s.setLong(0, 6)));
            cases.add(BindVarTuple.ok("past the last row", FULL_ROWS, s -> s.setLong(0, 100)));
            assertQuery(sql).noLeakCheck().assertBinds(cases);
        });
    }

    @Test
    public void testLimitDefersNullKeyMatch() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String master : new String[]{"a", "a_big"}) {
                for (String kind : new String[]{"FULL", "RIGHT"}) {
                    final String sql = join(master, kind);
                    final String batchJoin = "Hash " + (kind.equals("FULL") ? "Full" : "Right") + " Join";
                    assertQuery(sql + " LIMIT 3").noLeakCheck()
                            .withBatchPlanContaining("Limit", "limit: 3", batchJoin, "condition: a.k = b.k", "filter: a.v >= b.v")
                            .assertsPlanContaining("Hash " + (kind.equals("FULL") ? "Full" : "Right")
                                    + " Outer Join Light", "impliedKey: true", "nullKeyMatchBatch: 3");
                    assertQuery(sql + " LIMIT 2, 5").noLeakCheck()
                            .withBatchPlanContaining("limit: 2, 5", batchJoin, "condition: a.k = b.k")
                            .assertsPlanContaining("nullKeyMatchBatch: 5");
                    assertQuery(sql + " LIMIT 5, 2").noLeakCheck()
                            .withBatchPlanContaining("limit: 5, 2", batchJoin, "condition: a.k = b.k")
                            .assertsPlanContaining("nullKeyMatchBatch: 5");
                    // no LIMIT, and one that reads more rows than a batch holds
                    assertQuery(sql + " LIMIT 1_000_000").noLeakCheck()
                            .withBatchPlanContaining("limit: 1000000", batchJoin, "condition: a.k = b.k")
                            .assertsPlanContaining("nullKeyMatchBatch: 4096");
                    assertQuery(sql).noLeakCheck()
                            .withBatchPlanContaining(batchJoin, "condition: a.k = b.k")
                            .withBatchPlanNotContaining("Limit")
                            .assertsPlanContaining("nullKeyMatchBatch: 4096");
                    // a LIMIT that reads the last rows, and one that reads none
                    assertQuery(sql + " LIMIT -3").noLeakCheck()
                            .withBatchPlanContaining("limit: -3", batchJoin, "condition: a.k = b.k")
                            .assertsPlanNotContaining("nullKeyMatchBatch");
                    assertQuery(sql + " LIMIT 2, -1").noLeakCheck()
                            .withBatchPlanContaining("limit: 2, -1", batchJoin, "condition: a.k = b.k")
                            .assertsPlanNotContaining("nullKeyMatchBatch");
                    assertQuery(sql + " LIMIT -3, -1").noLeakCheck()
                            .withBatchPlanContaining("limit: -3, -1", batchJoin, "condition: a.k = b.k")
                            .assertsPlanNotContaining("nullKeyMatchBatch");
                    assertQuery(sql + " LIMIT 0").noLeakCheck()
                            .withBatchPlanContaining("limit: 0", batchJoin, "condition: a.k = b.k")
                            .assertsPlanNotContaining("nullKeyMatchBatch");
                    // an ON residual that may change its answer for a pair it evaluates again
                    assertQuery(onRandom(sql) + " LIMIT 3").noLeakCheck()
                            .withBatchPlanContaining(batchJoin, "Hash Build", "filter: rnd_int(1, 2, 0) > 0 AND a.v >= b.v")
                            .withBatchPlanNotContaining("builds the input that reports fewer rows")
                            .assertsPlanNotContaining("nullKeyMatchBatch");
                    // a NULL bound, which only execution resolves
                    for (String limit : new String[]{" LIMIT NULL::LONG", " LIMIT NULL::INT", " LIMIT NULL::LONG, 3", " LIMIT 2, NULL::LONG"}) {
                        assertQuery(sql + limit).noLeakCheck()
                                .withBatchPlanContaining("Limit", batchJoin, "condition: a.k = b.k")
                                .assertsPlanContaining("nullKeyMatchBatch: 4096");
                        assertLimitedRowsMatch(onRandom(sql) + limit, sql + limit, master, kind);
                    }
                    assertQuery("SELECT * FROM (" + sql + " LIMIT NULL::LONG) ORDER BY a_id, b_id").noLeakCheck().expectSize()
                            .returns(kind.equals("FULL") ? FULL_ROWS : RIGHT_ROWS);
                }
                // a LEFT join hashes no row it NULL-extends
                assertQuery(join(master, "LEFT") + " LIMIT 3").noLeakCheck()
                        .withBatchPlanContaining("Hash Left Join", "condition: a.k = b.k")
                        .assertsPlanNotContaining("nullKeyMatchBatch");
            }
            // a deferred pass reads the probed rows again, which costs a filter or an earlier join step more than the scan
            final String filtered = join("(SELECT * FROM a_big WHERE id > 0)", "FULL") + " LIMIT 3";
            assertQuery(filtered).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "condition: a.k = b.k", "filter: id > 0")
                    .assertsPlanContaining("impliedKey: true", "filter: 0<id");
            assertQuery(filtered).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Hash Build")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            assertQuery(join("a_big", "FULL").replace("JOIN b ON", "JOIN (SELECT * FROM b WHERE id > 0) b ON") + " LIMIT 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "filter: id > 0", "builds the input that reports fewer rows")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            final String randomInput = join("(SELECT id, k, v * rnd_int(1, 2, 0) v FROM a_big)", "FULL") + " LIMIT 3";
            assertQuery(randomInput).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "condition: a.k = b.k", "v * rnd_int(1, 2, 0)")
                    .assertsPlanContaining("impliedKey: true", "rnd_int(1,2,0)");
            assertQuery(randomInput).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Projection")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            final String threeInputs = join("a_big", "FULL").replace("FROM a_big a", "FROM a_big a JOIN a c ON c.id = a.id") + " LIMIT 3";
            assertQuery(threeInputs).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Hash Join", "condition: a.id = c.id")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            assertSqlCursors(onRandom(threeInputs), threeInputs);
            execute("CREATE TABLE a_sym AS (SELECT id, k, v, 'x'::SYMBOL s FROM a_big), INDEX(s)");
            final String indexed = join("(SELECT id, k, v FROM a_sym WHERE s = 'x' AND id > 0)", "FULL") + " LIMIT 3";
            assertQuery(indexed).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Frame Scan", "key filter: s = 'x'", "filter: id > 0")
                    .assertsPlanContaining("impliedKey: true", "Index forward scan", "filter: 0<id");
            assertQuery(indexed).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Frame Scan")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            assertSqlCursors(onRandom(indexed), indexed);
            final String grouped = join("(SELECT k, max(v) v, max(id) id FROM a_big GROUP BY k ORDER BY k)", "FULL") + " LIMIT 3";
            assertQuery(grouped).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Group By")
                    .assertsPlanContaining("impliedKey: true", "GroupBy");
            assertQuery(grouped).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "Group By")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            assertSqlCursors(onRandom(grouped), grouped);
            // an ON residual that reads one input decides the pairs of its rows by that row alone
            final String masterResidual = join("a_big", "FULL").replace("ON a.v >= b.v", "ON a.v >= 5") + " LIMIT 3";
            assertQuery(masterResidual).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "condition: a.k = b.k", "filter: a.v >= 5")
                    .assertsPlanContaining("impliedKey: true");
            assertQuery(masterResidual).noLeakCheck()
                    .withBatchPlanContaining("Hash Full Join", "filter: a.v >= 5")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            // a LIMIT over no join, and an upper bound only execution knows
            assertQuery("SELECT * FROM a_big LIMIT 3").noLeakCheck()
                    .withBatchPlanContaining("Limit", "Table Scan")
                    .withBatchPlanNotContaining("Hash Full Join", "Hash Right Join")
                    .assertsPlanNotContaining("nullKeyMatchBatch");
            bindVariableService.setLong(0, 3);
            assertQuery(join("a_big", "FULL") + " LIMIT 1, $1").noLeakCheck()
                    .withBatchPlanContaining("limit: 1, $1", "Hash Full Join", "condition: a.k = b.k")
                    .assertsPlanContaining("nullKeyMatchBatch: 4096");
        });
    }

    @Test
    public void testLimitRowsMatchMatchingAsItProbes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String master : new String[]{"a", "a_big"}) {
                assertQuery("SELECT * FROM (" + join(master, "FULL") + ") ORDER BY a_id, b_id").noLeakCheck().returns(FULL_ROWS);
                assertQuery("SELECT * FROM (" + join(master, "RIGHT") + ") ORDER BY a_id, b_id").noLeakCheck().returns(RIGHT_ROWS);
                for (String kind : new String[]{"FULL", "RIGHT"}) {
                    final String sql = join(master, kind);
                    for (int n = 0; n <= 9; n++) {
                        assertLimitedRowsMatch(onRandom(sql) + " LIMIT " + n, sql + " LIMIT " + n, master, kind);
                        for (int lo = 0; lo <= n; lo++) {
                            assertLimitedRowsMatch(onRandom(sql) + " LIMIT " + lo + ", " + n, sql + " LIMIT " + lo + ", " + n, master, kind);
                        }
                    }
                }
            }
            // the row sets each group of rows ends at, which the order of the rows within a group does not change
            final String full = "SELECT * FROM (" + join("a_big", "FULL") + " LIMIT %d) ORDER BY a_id, b_id";
            assertQuery(full.formatted(1)).noLeakCheck().returns("""
                    a_id\tb_id
                    1\t10
                    """);
            assertQuery(full.formatted(4)).noLeakCheck().returns("""
                    a_id\tb_id
                    1\t10
                    3\t12
                    3\t15
                    7\tnull
                    """);
            assertQuery(full.formatted(6)).noLeakCheck().returns(FULL_ROWS);
            assertQuery("SELECT * FROM (" + join("a_big", "FULL") + " LIMIT 4, 6) ORDER BY a_id, b_id").noLeakCheck().returns("""
                    a_id\tb_id
                    null\t13
                    null\t17
                    """);
            assertQuery("SELECT * FROM (" + join("a_big", "RIGHT") + " LIMIT 3, 5) ORDER BY a_id, b_id").noLeakCheck().returns("""
                    a_id\tb_id
                    null\t13
                    null\t17
                    """);
            // the hashed input has no NULL key: a1 pairs with b10, a7 alone is NULL-extended, and no hashed row is
            execute("CREATE TABLE bn AS (SELECT * FROM b WHERE k IS NOT NULL)");
            assertQuery(join("a_big", "FULL").replace("JOIN b ON", "JOIN bn b ON") + " LIMIT 5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("nullKeyMatchBatch: 5")
                    .withBatchPlanContaining("limit: 5", "Hash Full Join", "condition: a.k = b.k")
                    .returns("""
                            a_id\tb_id
                            1\t10
                            7\tnull
                            """);
        });
    }

    @Test
    public void testLimitStopsMatchingNullKeyRows() throws Exception {
        assertMemoryLeak(() -> {
            // 200 probed rows whose keys no hashed row has, and 50 hashed rows whose keys are NULL and whose v no
            // probed row reaches: the WHERE drops every probed row and keeps each hashed row NULL-extended
            execute("CREATE TABLE pa AS (SELECT x::INT k, 10::INT v FROM long_sequence(200))");
            execute("CREATE TABLE pb AS (SELECT NULL::INT k, 100::INT v FROM long_sequence(50))");
            final String sql = "SELECT a.v, b.v FROM pa a FULL JOIN pb b ON test_latched_counter() AND a.v >= b.v WHERE a.k = b.k";
            // Batch optimization gap: test_latched_counter() in ON prevents implied-key Hash Full Join
            // rewrite and batch does not defer NULL-key matching in nullKeyMatchBatch chunks under LIMIT.
            assertQuery(sql + " LIMIT 3").noLeakCheck()
                    .withBatchPlanContaining("Limit", "limit: 3", "Nested Loop Full Join", "filter: test_latched_counter() AND a.v >= b.v")
                    .assertsPlanContaining("nullKeyMatchBatch: 3", "filter: (test_latched_counter() and a.v>=b.v)");
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Full Join", "filter: test_latched_counter() AND a.v >= b.v")
                    .assertsPlanContaining("nullKeyMatchBatch: 4096");
            // a hashed row no probed row passes with costs an evaluation per probed row, in any batch: 200 * 50
            assertEvaluations(sql, 50, 10_000);
            // a pass over the 200 probed rows evaluates the rows of one batch each: one row first, then one more than
            // the evaluations of the passes before pay for at one per probed row, up to the rows the LIMIT reads
            assertEvaluations(sql + " LIMIT 1", 1, 200);
            assertEvaluations(sql + " LIMIT 3", 3, 600);
            assertEvaluations(sql + " LIMIT 1, 3", 2, 600);
            // one batch holds every hashed row
            assertEvaluations(sql + " LIMIT 60", 50, 10_000);
            // the last rows need every row, matched as the join probes
            assertEvaluations(sql + " LIMIT -3", 3, 10_000);

            // the chain reads the hashed rows last inserted first: rows 50 and 49 pass with every probed row, the rest
            // with none
            execute("CREATE TABLE pc AS (SELECT NULL::INT k, (CASE WHEN x > 48 THEN 5 ELSE 100 END)::INT v FROM long_sequence(50))");
            final String matched = sql.replace("JOIN pb b", "JOIN pc b");
            // rows 50 and 49 pass with the first probed row, and the 48 others meet all 200, as matching them as the
            // join probes costs: 50 rows for the first probed row, then 48 for each of the other 199
            assertEvaluations(matched, 48, 1 + 1 + 48 * 200);
            // batches of one: rows 50 and 49 pass with the first probed row, row 48 meets all 200
            assertEvaluations(matched + " LIMIT 1", 1, 1 + 1 + 200);
            // rows 50, 49 and 48 one at a time, as their 202 evaluations pay for a batch of two rows, 47 and 46, which
            // meet all 200
            assertEvaluations(matched + " LIMIT 3", 3, 1 + 1 + 200 + 2 * 200);
        });
    }

    private static String join(String master, String kind) {
        return "SELECT a.id a_id, b.id b_id FROM " + master + " a " + kind + " JOIN b ON a.v >= b.v WHERE a.k = b.k";
    }

    private static String onRandom(String sql) {
        return sql.replace("ON a.v >= b.v", "ON rnd_int(1, 2, 0) > 0 AND a.v >= b.v");
    }

    private void assertEvaluations(String sql, int expectedRows, int expectedEvaluations) throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            int rows = 0;
            while (cursor.hasNext()) {
                Assert.assertEquals(100, cursor.getRecord().getInt(1));
                rows++;
            }
            Assert.assertEquals(sql, expectedRows, rows);
            if (!isBatchEngine()) {
                // Batch does not defer NULL-key matching in nullKeyMatchBatch batches under LIMIT.
                Assert.assertEquals(sql, expectedEvaluations, TestLatchedCounterFunctionFactory.getCount());
            }
        }
    }

    private void assertLimitedRowsMatch(String expectedSql, String actualSql, String master, String kind) throws Exception {
        if (!isBatchEngine() || "a_big".equals(master)) {
            assertSqlCursors(expectedSql, actualSql);
            return;
        }
        // Under the batch engine, "a" (7 rows) < "b" (9 rows) lets the plain join build "a" dynamically
        // while onRandom() fixes the build side to "b", so an unordered LIMIT may select different valid rows.
        printSql(expectedSql);
        final String[] expectedLines = sink.toString().split("\n");
        printSql(actualSql);
        final String[] actualLines = sink.toString().split("\n");
        Assert.assertEquals(actualSql, expectedLines.length, actualLines.length);
        Assert.assertEquals(actualSql, expectedLines[0], actualLines[0]);
        final String validRows = kind.equals("FULL") ? FULL_ROWS : RIGHT_ROWS;
        final CharSequenceHashSet seen = new CharSequenceHashSet();
        for (int i = 1; i < actualLines.length; i++) {
            Assert.assertTrue(actualSql + " unexpected row: " + actualLines[i], validRows.contains("\n" + actualLines[i] + "\n"));
            Assert.assertTrue(actualSql + " duplicate row: " + actualLines[i], seen.add(actualLines[i]));
        }
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE a (id INT, k INT, v INT)");
        execute("INSERT INTO a VALUES (1, 1, 10), (2, 2, 1), (3, NULL, 10), (4, NULL, 1), (5, 1, 1), (6, 2, 30), (7, NULL, -5)");
        execute("CREATE TABLE b (id INT, k INT, v INT)");
        execute("""
                INSERT INTO b VALUES (10, 1, 5), (11, 1, 20), (12, NULL, 5), (13, NULL, 50), (14, 3, 2),
                (15, NULL, 9), (16, NULL, 11), (17, NULL, 60), (19, 5, 0)
                """);
        execute("CREATE TABLE a_big AS (SELECT * FROM a UNION ALL SELECT (100 + x)::INT, (100 + x)::INT, -100 FROM long_sequence(10))");
    }
}
