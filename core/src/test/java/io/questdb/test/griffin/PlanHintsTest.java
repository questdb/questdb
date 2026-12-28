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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The grammar of the hints that steer a plan, {@code leading}, {@code place_group_by}, {@code use_window},
 * {@code qb_name} and {@code parallel}, and the notes with which EXPLAIN of the batch engine says why a statement
 * ignores one. A hint never fails a statement, and a statement returns the same rows with any hint.
 */
public class PlanHintsTest extends AbstractBatchPlanTest {
    private static final String NO_JOIN = " ignored: no join has a different input for each name";
    private static final int NO_LIMIT = Integer.MAX_VALUE;
    private static final String NOT_OUTERMOST = " ignored: only the outermost SELECT sets the threads of the statement";
    private static final String NOT_POSITIVE = " ignored: not a positive integer";
    private static final String QUERY = " a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k";
    private static final String ROWS = "aid\tbid\n1\t11\n2\t12\n2\t13\n";

    @Test
    public void testNames() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the names of the inputs in any spelling, over any number of lines and comments
            for (String hint : new String[]{
                    "leading(b a)", "LEADING(B A)", "leading ( b  a )", "leading((b a))", "leading(((b) (a)))", "leading(\"b\" \"a\")", "leading(\"B\" a)",
                    "leading(b/* the smaller one */a)", "leading(b -- the smaller one\n a)", "\n leading\n(\nb\na\n)\n", "no_index leading(b a) some_other_hint(b (a",
                    "some_other_hint leading(b a)", "some_other_hint(b a) leading(b a)", "asof_dense(a b) leading(b a)"
            }) {
                assertHint(hint);
                assertFirstTable("jb", "SELECT /*+ " + hint + " */" + QUERY);
            }
            assertFirstTable("ja", "SELECT" + QUERY);
            // names that need quotes
            assertFirstTable("jb", "SELECT /*+ leading(\"the b\" \"a-a\") */ \"a-a\".id aid, \"the b\".id bid FROM ja \"a-a\" JOIN jb \"the b\" ON \"a-a\".k = \"the b\".k");
            assertFirstTable("jb", "SELECT /*+ leading(\"b@x\" a) */ a.id aid, \"b@x\".id bid FROM ja a JOIN jb \"b@x\" ON a.k = \"b@x\".k");
            assertFirstTable("jb", "SELECT /*+ leading(größe $a) */ $a.id aid, größe.id bid FROM ja $a JOIN jb größe ON $a.k = größe.k");
            // the first hint block of a SELECT, before DISTINCT too, is the one that counts
            assertFirstTable("jb", "SELECT /*+ leading(b a) */ DISTINCT" + QUERY);
        });
    }

    @Test
    public void testNamesOfSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String exists = " a.id FROM ja a WHERE EXISTS (SELECT /*+ qb_name(%s) */ 1 FROM jb b WHERE b.k = a.k)";
            final String rows = "id\n1\n2\n";
            for (String[] names : new String[][]{
                    {"late", "b@late"}, {"late", "B@LATE"}, {"\"late\"", "b@\"late\""}, {"\"too late\"", "b@\"too late\""}, {"\"too late\"", "\"b\"@\"too late\""},
                    {"\"@\"", "b@\"@\""}, {"late", "b @ late"}
            }) {
                final String sql = "SELECT /*+ leading(a " + names[1] + ") */" + String.format(exists, names[0]);
                assertNotes(sql, "");
                assertRows(sql, rows);
            }
            // the sub-query has another name, or none, or another table
            assertNotes("SELECT /*+ leading(a b@early) */" + String.format(exists, "late"), "leading(a b@early)" + NO_JOIN);
            assertNotes("SELECT /*+ leading(a c@late) */" + String.format(exists, "late"), "leading(a c@late)" + NO_JOIN);
            assertNotes("SELECT /*+ leading(a b@late) */ a.id FROM ja a WHERE EXISTS (SELECT 1 FROM jb b WHERE b.k = a.k)", "leading(a b@late)" + NO_JOIN);
        });
    }

    @Test
    public void testParallel() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertWorkerLimit(NO_LIMIT, "SELECT" + QUERY);
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */" + QUERY);
            assertWorkerLimit(1, "SELECT /*+ PARALLEL ( 1 ) */" + QUERY);
            assertWorkerLimit(1000, "SELECT /*+ parallel(1_000) */" + QUERY);
            assertWorkerLimit(Integer.MAX_VALUE, "SELECT /*+ parallel(2147483647) */" + QUERY);
            for (String hint : new String[]{"parallel(0)", "parallel(-1)", "parallel(2147483648)", "parallel(x)", "parallel(2.5)", "parallel(2 3)", "parallel()"}) {
                // the note writes each token of the hint
                assertWorkerLimit(NO_LIMIT, "SELECT /*+ " + hint + " */" + QUERY, hint.replace("-1", "- 1").replace("2.5", "2 . 5") + NOT_POSITIVE);
            }
            assertWorkerLimit(NO_LIMIT, "SELECT /*+ parallel */" + QUERY, "parallel()" + NOT_POSITIVE);
            // the last one of a SELECT counts, but one that is no hint replaces none
            assertWorkerLimit(2, "SELECT /*+ parallel(4) parallel(2) */" + QUERY, "parallel(4) ignored: the SELECT has another one after it");
            assertWorkerLimit(4, "SELECT /*+ parallel(4) parallel(0) */" + QUERY, "parallel(0)" + NOT_POSITIVE);
        });
    }

    @Test
    public void testParallelOfTheOutermostSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT /*+ parallel(4) */" + QUERY;
            final String nested = "SELECT /*+ parallel(3) */" + QUERY;
            // whatever the SELECT holds
            assertWorkerLimit(4, select + " WHERE a.id > 0 ORDER BY aid DESC, bid LIMIT 2");
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ DISTINCT" + QUERY);
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ a.id, count(*) c FROM ja a JOIN jb b ON a.k = b.k GROUP BY a.id ORDER BY c");
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ a.id, row_number() OVER (ORDER BY a.id) r FROM ja a");
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ * FROM (SELECT" + QUERY + ") ORDER BY aid");
            assertWorkerLimit(4, "(" + select + ")");
            assertWorkerLimit(4, "((" + select + " LIMIT 4)) ORDER BY aid LIMIT 2");
            assertWorkerLimit(4, "(" + select + ") UNION ALL (SELECT" + QUERY + ") ORDER BY aid");
            assertWorkerLimit(4, "WITH x AS (SELECT" + QUERY + ") SELECT /*+ parallel(4) */ * FROM x");
            // the first branch of a set operation is its outermost SELECT
            assertWorkerLimit(4, select + " UNION ALL SELECT" + QUERY);
            assertWorkerLimit(4, select + " UNION ALL " + nested + " ORDER BY aid", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(NO_LIMIT, "SELECT" + QUERY + " EXCEPT " + nested, "parallel(3)" + NOT_OUTERMOST);
            // any SELECT in it
            assertWorkerLimit(NO_LIMIT, "SELECT * FROM (" + nested + ")", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ * FROM (" + nested + ")", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(NO_LIMIT, "WITH x AS (" + nested + ") SELECT * FROM x", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(NO_LIMIT, "ja");
            assertWorkerLimit(NO_LIMIT, "SELECT id FROM ja WHERE k = (SELECT /*+ parallel(3) */ max(k) FROM jb)", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(NO_LIMIT, "SELECT id FROM ja WHERE k IN (SELECT /*+ parallel(3) */ k FROM jb)", "parallel(3)" + NOT_OUTERMOST);
            execute("CREATE VIEW v AS (" + nested + ")");
            drainWalAndViewQueues();
            assertWorkerLimit(NO_LIMIT, "SELECT * FROM v", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(NO_LIMIT, "v", "parallel(3)" + NOT_OUTERMOST);
            assertWorkerLimit(4, "SELECT /*+ parallel(4) */ * FROM v", "parallel(3)" + NOT_OUTERMOST);
            // the SELECT that a statement writes
            assertWorkerLimit(4, "CREATE TABLE copied AS (" + select + ")");
            assertWorkerLimit(4, "INSERT INTO copied " + select);
        });
    }

    @Test
    public void testRepeatedHints() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertHint("leading(a b) leading(b a)", "leading(a b) ignored: the SELECT has another one after it");
            assertFirstTable("jb", "SELECT /*+ leading(a b) LEADING(b a) */" + QUERY);
            assertHint("leading() leading(b a)", "leading() ignored: the SELECT has another one after it");
            assertHint("leading leading(b a)", "leading() ignored: the SELECT has another one after it");
            assertHint("place_group_by(a) leading(b a) place_group_by(b)", "place_group_by(a) ignored: the SELECT has another one after it",
                    "place_group_by(b) ignored: no GROUP BY reads the rows of the join directly");
            assertHint("qb_name(a) qb_name(b)", "qb_name(a) ignored: the SELECT has another one after it");
            assertHint("use_window()", "use_window() ignored: it names no sub-query");
        });
    }

    @Test
    public void testSyntaxErrors() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // ^ stands before the character that the note points at
            assertSyntaxError("leading(a^, b)", "leading ignored: unexpected ','");
            assertSyntaxError("leading(a^. b)", "leading ignored: unexpected '.'");
            assertSyntaxError("leading(^'a' b)", "leading ignored: unexpected ''a''");
            assertSyntaxError("leading(a (^))", "leading ignored: table name expected");
            assertSyntaxError("leading(a (b (^)))", "leading ignored: table name expected");
            assertSyntaxError("leading(^@q a)", "leading ignored: table name expected before '@'");
            assertSyntaxError("leading((a b)^@q)", "leading ignored: table name expected before '@'");
            assertSyntaxError("leading(a@^)", "leading ignored: sub-query name expected after '@'");
            assertSyntaxError("leading(a@^(b))", "leading ignored: sub-query name expected after '@'");
            assertSyntaxError("leading(a@q^@r b)", "leading ignored: table name expected before '@'");
            assertSyntaxError("place_group_by(a ^(b))", "place_group_by ignored: unexpected '('");
            assertSyntaxError("place_group_by(a@^)", "place_group_by ignored: sub-query name expected after '@'");
            assertSyntaxError("use_window(^cheapest)", "use_window ignored: '@' expected before a sub-query name");
            assertSyntaxError("use_window(@a ^b)", "use_window ignored: '@' expected before a sub-query name");
            assertSyntaxError("use_window(@^)", "use_window ignored: sub-query name expected after '@'");
            assertSyntaxError("use_window(^(@a))", "use_window ignored: unexpected '('");
            assertSyntaxError("qb_name(^)", "qb_name ignored: one name expected");
            assertSyntaxError("qb_name(a b^)", "qb_name ignored: one name expected");
            assertSyntaxError("qb_name(a^@b)", "qb_name ignored: unexpected '@'");
            assertSyntaxError("qb_name(^@b)", "qb_name ignored: unexpected '@'");
            assertSyntaxError("qb_name(^(a))", "qb_name ignored: unexpected '('");
            assertSyntaxError("parallel(^(2))", "parallel ignored: syntax error");
            assertSyntaxError("LEADING(a^;)", "LEADING ignored: unexpected ';'");
            // a hint that does not end, with the last token of the block
            assertSyntaxError("leading(a b ^", "leading ignored: ')' expected");
            assertSyntaxError("leading(a (b) ^", "leading ignored: ')' expected");
            assertSyntaxError("parallel(2 ^", "parallel ignored: syntax error");
            // the hints before an error count, those after it do not
            assertSyntaxError("leading(b a) place_group_by(a^, b) use_window(@x) no_index parallel(2)", "place_group_by ignored: unexpected ','",
                    "use_window ignored: syntax error in the hints before it", "parallel ignored: syntax error in the hints before it");
            assertFirstTable("jb", "SELECT /*+ leading(b a) place_group_by(a, b) */" + QUERY);
            assertSyntaxError("no_index^) leading(b a)", "leading ignored: syntax error in the hints before it");
            assertSyntaxError("^(no_index) leading(b a)", "leading ignored: syntax error in the hints before it");
            assertSyntaxError("asof_dense(a ^(b)) leading(b a)", "leading ignored: syntax error in the hints before it");
            assertFirstTable("ja", "SELECT /*+ asof_dense(a (b)) leading(b a) */" + QUERY);
        });
    }

    @Test
    public void testDoubledQuotesAndHostileHintSyntax() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Hostile quoted names with embedded doubled quotes and spaces/parens must never crash on LEGACY or BATCH
            for (String sql : new String[]{
                    "SELECT /*+ use_window(@\"a\"\" \") */ 1",
                    "SELECT /*+ leading(\"a\"\" )\") */ 1",
                    "SELECT /*+ leading(\"a\"\" \" b) */ 1",
                    "SELECT /*+ use_window(@\"a\"\" )\") */ 1",
                    "SELECT /*+ leading(\"a\"\"\"\"\" \"b\"\"\") */ 1",
                    "SELECT /*+ place_group_by(\"a\"\" )\"@\"b\"\" \") */ 1"
            }) {
                TestUtils.assertEquals(sql, "1\n1\n", rows(QueryEngine.LEGACY, sql));
                TestUtils.assertEquals(sql, "1\n1\n", rows(QueryEngine.BATCH, sql));
                Assert.assertTrue(sql, explain(QueryEngine.BATCH, sql).contains(" ignored: "));
            }
            // Valid quoted aliases and qb_names with embedded doubled quotes round-trip cleanly and match
            final String aliasQuery = "SELECT /*+ leading(\"b\"\" )\" \"a\"\" \") */ \"a\"\" \".id aid, \"b\"\" )\".id bid"
                    + " FROM ja \"a\"\" \" JOIN jb \"b\"\" )\" ON \"a\"\" \".k = \"b\"\" )\".k";
            assertNotes(aliasQuery, "");
            assertFirstTable("jb", aliasQuery);

            final String qbQuery = "SELECT /*+ leading(a b@\"q\"\" \") */ a.id FROM ja a"
                    + " WHERE EXISTS (SELECT /*+ qb_name(\"q\"\" \") */ 1 FROM jb b WHERE b.k = a.k)";
            assertNotes(qbQuery, "");
            assertRows(qbQuery + " ORDER BY a.id", "id\n1\n2\n");

            final String windowQuery = "SELECT /*+ use_window(@\"q\"\" \") */ a.id FROM ja a"
                    + " WHERE a.id >= (SELECT /*+ qb_name(\"q\"\" \") */ min(id) FROM ja WHERE k = a.k) ORDER BY a.id";
            assertNotes(windowQuery, "");
            TestUtils.assertEquals(windowQuery, rows(QueryEngine.LEGACY, withoutHints(windowQuery)), rows(QueryEngine.BATCH, windowQuery));
        });
    }

    @Test
    public void testParameterlessAndEmptyOuterOverrides() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Parameterless qb_name is rejected with a note and must not clobber an earlier valid qb_name
            assertHint("qb_name", "qb_name() ignored: one name expected");
            final String keptQbName = "SELECT /*+ leading(a b@late) */ a.id FROM ja a"
                    + " WHERE EXISTS (SELECT /*+ qb_name(late) qb_name */ 1 FROM jb b WHERE b.k = a.k)";
            assertNotes(keptQbName, "qb_name() ignored: one name expected");
            assertRows(keptQbName + " ORDER BY a.id", "id\n1\n2\n");

            // Empty outer leading() / leading overrides inner leading(b a) and records OVERRIDDEN
            final String innerLeading = "SELECT /*+ leading(b a) */" + QUERY;
            for (String outer : new String[]{"leading()", "leading"}) {
                final String sql = "SELECT /*+ " + outer + " */ * FROM (" + innerLeading + ")";
                assertNotes(sql,
                        "leading() ignored: no join has a different input for each name",
                        "leading(b a) ignored: a SELECT around it has the same hint");
                assertFirstTable("ja", sql);
            }

            // Empty outer use_window() overrides inner use_window(@q) and records OVERRIDDEN
            final String outerEmptyWindow = "SELECT /*+ use_window() */ * FROM ("
                    + "SELECT /*+ use_window(@q) */ a.id FROM ja a"
                    + " WHERE a.id >= (SELECT /*+ qb_name(q) */ min(id) FROM ja WHERE k = a.k)) ORDER BY id";
            assertNotes(outerEmptyWindow,
                    "use_window() ignored: it names no sub-query",
                    "use_window(@q) ignored: a SELECT around it has the same hint");
            TestUtils.assertEquals(outerEmptyWindow, rows(QueryEngine.LEGACY, withoutHints(outerEmptyWindow)), rows(QueryEngine.BATCH, outerEmptyWindow));

            // Empty outer place_group_by() overrides inner place_group_by(a) and records OVERRIDDEN
            final String outerEmptyPlace = "SELECT /*+ place_group_by() */ * FROM ("
                    + "SELECT /*+ place_group_by(a) */ b.k, count(*) c FROM ja a JOIN jb b ON a.k = b.k GROUP BY b.k) ORDER BY k";
            assertNotes(outerEmptyPlace,
                    "place_group_by() ignored: no join has a different input for each name",
                    "place_group_by(a) ignored: a SELECT around it has the same hint");
            TestUtils.assertEquals(outerEmptyPlace, rows(QueryEngine.LEGACY, withoutHints(outerEmptyPlace)), rows(QueryEngine.BATCH, outerEmptyPlace));
        });
    }

    /**
     * Asserts the notes, one per ignored hint, of a query whose SELECT has the hints, and its rows, which no hint
     * changes on either engine.
     */
    private void assertHint(String hints, String... notes) throws Exception {
        final String sql = "SELECT /*+ " + hints + "*/" + QUERY;
        assertNotes(sql, notes);
        assertRows(sql + " ORDER BY aid, bid", ROWS);
        TestUtils.assertEquals(sql, ROWS, rows(QueryEngine.LEGACY, sql + " ORDER BY aid, bid"));
    }

    private void assertFirstTable(String table, String sql) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final int ja = plan.indexOf("| ja ");
        final int jb = plan.indexOf("| jb ");
        Assert.assertTrue(plan, ja > -1 && jb > -1);
        Assert.assertEquals(plan, table, ja < jb ? "ja" : "jb");
        assertRows(sql.contains("ORDER BY") ? sql : sql + " ORDER BY aid, bid", ROWS);
    }

    private void assertNotes(String sql, String... notes) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringBuilder expected = new StringBuilder();
        for (String note : notes) {
            if (!note.isEmpty()) {
                expected.append("  - ").append(note).append('\n');
            }
        }
        final StringBuilder actual = new StringBuilder();
        plan.lines().filter(line -> line.contains(" ignored: ")).forEach(line -> actual.append(line).append('\n'));
        Assert.assertEquals(plan, expected.toString(), actual.toString());
    }

    /**
     * Asserts the most threads that the statement may run on, {@link #NO_LIMIT} for no limit of its own, and its notes.
     */
    private void assertWorkerLimit(int limit, String sql, String... notes) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery query = compiler.compile(sql, sqlExecutionContext);
            try (
                    RecordCursorFactory ignored = query.getRecordCursorFactory();
                    Operation operation = query.getOperation()
            ) {
                if (operation != null) {
                    // CREATE TABLE plans its SELECT as it runs
                    compiler.execute(operation, sqlExecutionContext);
                }
                Assert.assertEquals(sql, limit, compiler.getPlanHintsForTesting().getWorkerLimit());
            } finally {
                query.closeAllButSelect();
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        // EXPLAIN takes no statement in parentheses, and none without SELECT
        if (sql.contains(" ") && !sql.startsWith("(")) {
            assertNotes(sql, notes);
        }
    }

    private void assertRows(String sql, String expected) throws Exception {
        TestUtils.assertEquals(sql, expected, rows(QueryEngine.BATCH, sql));
    }

    /**
     * Asserts the notes of a query whose hints have a syntax error where {@code ^} stands, which each of them points at.
     */
    private void assertSyntaxError(String hints, String... notes) throws Exception {
        final int position = "EXPLAIN SELECT /*+ ".length() + hints.indexOf('^');
        for (int i = 0; i < notes.length; i++) {
            notes[i] += " [position=" + position + ']';
        }
        assertHint(hints.replace("^", ""), notes);
    }

    private void createTables() throws SqlException {
        execute("CREATE TABLE ja (id INT, k INT)");
        execute("CREATE TABLE jb (id INT, k INT)");
        // the join builds the smaller input, jb, and prints the other first, unless a hint has jb probe
        execute("INSERT INTO ja VALUES (1, 10), (2, 20), (3, 30), (4, 50), (5, 60)");
        execute("INSERT INTO jb VALUES (11, 10), (12, 20), (13, 20), (14, 40)");
    }
}
