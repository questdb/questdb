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

package io.questdb.test.cairo.view;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.IntFunction;

/**
 * A view's dependency map lists, for every table the view reads, the columns the view reads from it.
 * A reader of the view needs no permission on those columns, see
 * {@code AbstractPartitionFrameCursorFactory.authorizeSelect()}. These tests check that CREATE VIEW,
 * ALTER VIEW and CREATE OR REPLACE VIEW record exactly the columns the plan of the view reads through
 * the view, whichever alias, join, CTE or nested view the SELECT reads them through, and that a principal
 * with SELECT on the view only reads it.
 * <p>
 * The new planner gives a sub-query no column that a read needs none of, counts rows without scanning a
 * column, and keeps an ORDER BY for every read that keeps it for one, so no read of a view scans a column the
 * plan of the view's own SELECT does not: the view lends every column it lists to every read, and lists none
 * marked with {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX}. The legacy planner keeps such a sub-query whole
 * for some reads, which the comments that speak of a read keeping a sub-query whole describe; it records the
 * columns only those reads scan marked. {@code assertDependenciesScanned()} checks every expectation below
 * against the reads of the view.
 */
public class ViewColumnDependencyTest extends AbstractViewTest {

    @Test
    public void testAggregateOverOrderedSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Standalone queries retain the optimisation; only view definitions inherit a reader's order.
            assertQuery("SELECT k, avg(a) av FROM (SELECT * FROM x ORDER BY ts DESC)")
                    .noLeakCheck()
                    .assertsPlanContaining("Row forward scan");
            assertViewResult(
                    "SELECT k, avg(a) av FROM (SELECT * FROM x ORDER BY ts DESC)",
                    "{x=[a, k]}",
                    "k\tav\nk1\t2.0\n"
            );
            assertViewResult(
                    "SELECT sum(a) s FROM (SELECT * FROM x ORDER BY b)",
                    "{x=[a]}",
                    "s\n4\n"
            );
            assertViewResult(
                    "WITH ordered AS (SELECT * FROM x ORDER BY b DESC) SELECT k, avg(a) av FROM ordered",
                    "{x=[a, k]}",
                    "k\tav\nk1\t2.0\n"
            );
            assertViewResult(
                    "SELECT avg(a) av FROM (SELECT * FROM x ORDER BY b LIMIT 1)",
                    "{x=[a, b]}",
                    "av\n1.0\n"
            );
            assertViewResult(
                    "SELECT avg(a) av FROM (SELECT * FROM x ORDER BY b) UNION ALL SELECT avg(c) FROM (SELECT * FROM y ORDER BY d)",
                    "{x=[a], y=[c]}",
                    "av\n2.0\n6.0\n"
            );
            assertReads(
                    "SELECT k, avg(a) av FROM (SELECT * FROM x ORDER BY ts DESC)",
                    "{x=[a, k]}",
                    "SELECT av FROM v", "SELECT * FROM v WHERE av > 1", "SELECT count() FROM v"
            );
            execute("CREATE VIEW ordered_x AS (SELECT * FROM x ORDER BY b DESC)");
            drainWalAndViewQueues();
            assertViewResult(
                    "SELECT avg(a) av FROM ordered_x",
                    "{ordered_x=[], x=[a]}",
                    "av\n2.0\n"
            );
        });
    }

    @Test
    public void testAggregateOverOrderedSubQueryWalModes() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isWal : new boolean[]{false, true}) {
                execute("CREATE TABLE w (ts TIMESTAMP, a DOUBLE, b LONG) TIMESTAMP(ts) PARTITION BY DAY " + (isWal ? "WAL" : "BYPASS WAL"));
                for (int stage = 0; stage < 3; stage++) {
                    if (stage == 1) {
                        execute("INSERT INTO w VALUES (0, NULL, NULL)");
                    } else if (stage == 2) {
                        execute("INSERT INTO w VALUES (1, -2.0, 3), (2, 0.0, 2), (3, 2.0, 1)");
                    }
                    drainWalQueue();
                    assertViewResult(
                            "SELECT avg(a) av FROM (SELECT * FROM w ORDER BY b DESC)",
                            "{w=[a]}",
                            stage == 2 ? "av\n0.0\n" : "av\nnull\n"
                    );
                }
                execute("DROP TABLE w");
                drainWalAndViewQueues();
            }
        });
    }

    @Test
    public void testAliasNamedLikeAnotherTableIsNotADependency() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a table named like the alias the view reads x through
            execute("CREATE TABLE t (ts TIMESTAMP, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            assertDependencies("SELECT t.a FROM x t", "{x=[a]}");
            assertDependencies("SELECT t.a, u.c FROM x t JOIN y u ON t.k = u.k", "{x=[a, k], y=[c, k]}");
        });
    }

    @Test
    public void testAliasedColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT t.ts, t.a FROM x t", "{x=[a, ts]}");
            assertDependencies("SELECT x.a FROM x", "{x=[a]}");
            assertDependencies("SELECT t.a FROM x t WHERE t.b > 0 ORDER BY t.ts", "{x=[a, b, ts]}");
            assertDependencies("SELECT t.k, count() FROM x t GROUP BY t.k", "{x=[k]}");
            assertDependencies("SELECT DISTINCT t.k FROM x t", "{x=[k]}");
            assertDependencies("SELECT t.a FROM x t WHERE t.ts IN '1970-01-01'", "{x=[a, ts]}");
        });
    }

    @Test
    public void testColumnsOfJoinedTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT a, c FROM x JOIN y ON (k)", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT x.a, y.c FROM x JOIN y ON (k)", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT t.a FROM x t JOIN y u ON t.k = u.k AND u.d > t.b", "{x=[a, b, k], y=[d, k]}");
            assertDependencies("SELECT e.ts, e.a, l.c FROM x e JOIN y l ON (k, ts)", "{x=[a, k, ts], y=[c, k, ts]}");
            assertDependencies("SELECT t.a, u.b FROM x t JOIN x u ON (k)", "{x=[a, b, k]}");
        });
    }

    @Test
    public void testComputedOutputNamedLikeUnreadColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A filter on an output the SELECT computes stays with that SELECT, which applies it to the computed
            // output: the read scans no column of the same name, b of x here, which no output of the view reads. The
            // view lends no such column.
            assertReads(
                    "SELECT a * 10 b, k FROM (SELECT * FROM x)",
                    "{x=[a, k]}",
                    "SELECT * FROM v WHERE b = 30", "SELECT k FROM v WHERE b > 20", "SELECT count() FROM v WHERE b IS NOT NULL"
            );
            assertReads("SELECT a * 10 b, k FROM (SELECT a, b, k FROM x)", "{x=[a, k]}", "SELECT * FROM v WHERE b = 30");
            assertReads("WITH s AS (SELECT * FROM x) SELECT a * 10 b, k FROM s", "{x=[a, k]}", "SELECT * FROM v WHERE b = 30");
            assertReads(
                    "SELECT 'g' g, count() c FROM (SELECT * FROM x) l JOIN (SELECT * FROM y) r ON (k) GROUP BY g",
                    "{x=[k], y=[k]}",
                    "SELECT g FROM v WHERE c IS NOT NULL"
            );
            execute("CREATE VIEW v_all AS (SELECT * FROM x)");
            drainWalAndViewQueues();
            assertReads("SELECT a * 10 b, k FROM v_all", "{v_all=[], x=[a, k]}", "SELECT * FROM v WHERE b = 30");
            // a column the view reads anyway is lent to every read
            assertReads("SELECT k, max(a) a FROM (SELECT * FROM x) GROUP BY k", "{x=[a, k]}", "SELECT * FROM v WHERE a > 1");
            // No read of these views scans b. The SELECTs of the first and the last name no b of x either, so a
            // principal that may not read b records them. The SELECT * of the sub-query of the other two names b,
            // which a read of the SELECT itself needs the permission on, so that principal records neither of them.
            final String[][] viewSqls = {
                    {"SELECT a * 10 b, k FROM x", "{x=[a, k]}", "SELECT * FROM v WHERE b = 30", null},
                    {"SELECT k, count() b FROM (SELECT * FROM x) GROUP BY k", "{x=[k]}", "SELECT * FROM v WHERE b = 2", "permission denied [table=x, column=b]"},
                    {"SELECT ts, sum(a) b FROM (SELECT * FROM x) SAMPLE BY 1h", "{x=[a, ts]}", "SELECT * FROM v WHERE b = 3", "permission denied [table=x, column=b]"},
                    {"SELECT ts, k, a * 1 b FROM x LATEST ON ts PARTITION BY k", "{x=[a, k, ts]}", "SELECT * FROM v WHERE b = 3", null}
            };
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("x", "b"), bindVariableService, null, -1, null)) {
                for (String[] viewSql : viewSqls) {
                    assertReads(viewSql[0], viewSql[1], viewSql[2]);
                    if (viewSql[3] == null) {
                        forEachViewStatement(viewSql[0], context, statement -> Assert.assertEquals(statement + ": " + viewSql[0], viewSql[1], dependenciesOf("v")));
                    } else {
                        assertViewStatementsDenied(viewSql[0], context, viewSql[3]);
                    }
                }
            }
            // a read that sets a variable of the view reads a column the view does not lend as the reader
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := a SELECT @c * 10 b, k FROM (SELECT * FROM x)",
                    "DECLARE @c := b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
        });
    }

    @Test
    public void testConstantOutputFilteredScansOneColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that filters on b, which the view computes from no column, and names no other output gives the
            // sub-query under the SELECT of the view no column for its outputs. The new planner counts the rows of the
            // sub-query without scanning a column of x, so a read that sets the variable of the view reads no column
            // of x either.
            final String viewSql = "DECLARE OVERRIDABLE @z := 'c' SELECT k, @z b FROM (SELECT * FROM x)";
            assertReads(viewSql, "{x=[k]}", "SELECT count() FROM v WHERE b = 'c'", "SELECT k FROM v WHERE b = 'c'");
            assertReads(viewSql, "{x=[k]}", "DECLARE @z := 'd' SELECT count() FROM v WHERE b = 'd'");
            assertOverrideDenied(viewSql, "DECLARE @z := b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testCte() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("WITH c AS (SELECT a, k FROM x) SELECT c.a FROM c JOIN y ON (k)", "{x=[a, k], y=[k]}");
            assertDependencies("WITH c AS (SELECT t.a, t.k FROM x t) SELECT c.a FROM c", "{x=[a]}");
        });
    }

    @Test
    public void testCteUnusedOverridesDoNotReachTheView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a LONG, b LONG)");
            execute("CREATE VIEW v_in AS (DECLARE OVERRIDABLE @c := a SELECT @c AS a FROM t)");
            drainWalAndViewQueues();
            final ObjList<String> queries = new ObjList<>();
            queries.add("""
                    WITH unused AS (DECLARE @c := a SELECT a FROM v_in)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            queries.add("""
                    WITH unused AS (SELECT a FROM v_in)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            queries.add("""
                    WITH unused AS (DECLARE @c := a SELECT 1)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            queries.add("""
                    WITH c AS (DECLARE @c := a SELECT a FROM v_in), unused AS (SELECT * FROM c)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            queries.add("""
                    WITH c AS (WITH unused AS (DECLARE @c := a SELECT a FROM v_in) SELECT * FROM t)
                    SELECT 1 one, a FROM c
                    """);
            queries.add("""
                    WITH c AS (DECLARE @c := a SELECT a FROM v_in)
                    SELECT 1 one, a FROM (WITH c AS (SELECT * FROM t) SELECT * FROM c)
                    """);
            queries.add("""
                    WITH c AS (WITH unused AS (DECLARE @c := a SELECT a FROM v_in) SELECT * FROM t)
                    SELECT 1 one, a FROM c UNION ALL SELECT 1 one, a FROM c
                    """);
            for (boolean hasRows : new boolean[]{false, true}) {
                if (hasRows) {
                    execute("INSERT INTO t VALUES (1, 2), (NULL, 4)");
                }
                for (int i = 0; i < queries.size(); i++) {
                    final String viewSql = queries.getQuick(i);
                    final int repetitions = i == 6 ? 2 : 1;
                    forEachViewStatement(viewSql, statement -> {
                        assertViewDependencies(viewSql, "{t=[a]}", null, statement);
                        try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                            assertQuery("SELECT one FROM v").withContext(context).noLeakCheck().expectSize().inferRandomAccess()
                                    .returns("one\n" + (hasRows ? "1\n1\n".repeat(repetitions) : ""));
                            assertQuery("SELECT a FROM v").withContext(context).noLeakCheck().expectSize().inferRandomAccess()
                                    .returns("a\n" + (hasRows ? "1\nnull\n".repeat(repetitions) : ""));
                            assertQuery("SELECT count() FROM v").withContext(context).noLeakCheck().expectSize().noRandomAccess()
                                    .returns("count\n" + (hasRows ? 2 * repetitions : 0) + '\n');
                        }
                    });
                }
            }
        });
    }

    @Test
    public void testCteUsedOverridesReachTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String innerSql = "SELECT l.k, l.a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l";
            execute("CREATE VIEW v_in AS (" + innerSql + ")");
            drainWalAndViewQueues();
            final ObjList<String> queries = new ObjList<>();
            queries.add("""
                    WITH c AS (DECLARE @c := l.b SELECT k, a, z FROM v_in)
                    SELECT * FROM c
                    """);
            queries.add("""
                    WITH c AS (DECLARE @c := l.b SELECT k, a, z FROM v_in)
                    SELECT * FROM c UNION ALL SELECT * FROM c
                    """);
            queries.add("""
                    WITH c AS (DECLARE @c := l.b SELECT k, a, z FROM v_in), d AS (SELECT * FROM c)
                    SELECT * FROM d
                    """);
            queries.add("""
                    WITH c AS (WITH d AS (DECLARE @c := l.b SELECT k, a, z FROM v_in) SELECT * FROM d)
                    SELECT * FROM c
                    """);
            // Parsing another definition must retain an override already deferred by the live CTE.
            queries.add("""
                    WITH c AS (
                        DECLARE @c := l.b
                        SELECT k, a, z FROM v_in CROSS JOIN (
                            WITH unused AS (SELECT x FROM long_sequence(1)) SELECT x FROM long_sequence(1)
                        )
                    )
                    SELECT * FROM c
                    """);
            // An unused definition can consume the cached model before a live reference reparses it.
            queries.add("""
                    WITH c AS (DECLARE @c := l.b SELECT k, a, z FROM v_in), unused AS (SELECT * FROM c)
                    SELECT * FROM c
                    """);
            for (int i = 0; i < queries.size(); i++) {
                final String viewSql = queries.getQuick(i);
                final int repetitions = i == 1 ? 2 : 1;
                forEachViewStatement(viewSql, statement -> {
                    assertViewDependencies(viewSql, "{v_in=[], x=[a, k]}", null, statement);
                    // The outer map predates the variable. A live CTE reference must still mark its read overridden.
                    execute("""
                            ALTER VIEW v_in AS (
                                DECLARE OVERRIDABLE @c := l.a
                                SELECT l.k, @c AS a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l
                            )
                            """);
                    drainWalAndViewQueues();
                    assertQuery("SELECT a FROM v").noLeakCheck().inferRandomAccess().sizeMayVary()
                            .returns("a\n" + "2\n4\n".repeat(repetitions));
                    try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                        assertQuery("SELECT a FROM v").withContext(context).noLeakCheck()
                                .failsWith("permission denied [table=x, columns=b]");
                    }
                    execute("ALTER VIEW v_in AS (" + innerSql + ")");
                    drainWalAndViewQueues();
                });
            }
        });
    }

    @Test
    public void testDeclaredSubQueryUnusedOverridesDoNotReachTheView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a LONG, b LONG)");
            execute("CREATE VIEW v_in AS (DECLARE OVERRIDABLE @c := a SELECT @c AS a FROM t)");
            drainWalAndViewQueues();
            // The view declares values that set @c of v_in, and reads none of them, so no read of the view sets @c.
            final ObjList<String> queries = new ObjList<>();
            queries.add("""
                    DECLARE @unused := (DECLARE @c := a SELECT a FROM v_in)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            queries.add("""
                    DECLARE @c := a, @unused := (SELECT a FROM v_in)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            // a value that only an unread value reads
            queries.add("""
                    DECLARE @q := (DECLARE @c := a SELECT a FROM v_in), @unused := (SELECT * FROM @q)
                    SELECT 1 one, a FROM (SELECT * FROM t)
                    """);
            // a value of a sub-query the view reads
            queries.add("""
                    SELECT 1 one, a FROM (DECLARE @unused := (DECLARE @c := a SELECT a FROM v_in) SELECT * FROM t)
                    """);
            for (boolean hasRows : new boolean[]{false, true}) {
                if (hasRows) {
                    execute("INSERT INTO t VALUES (1, 2), (NULL, 4)");
                }
                for (int i = 0; i < queries.size(); i++) {
                    final String viewSql = queries.getQuick(i);
                    forEachViewStatement(viewSql, statement -> {
                        assertViewDependencies(viewSql, "{t=[a]}", null, statement);
                        try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                            assertQuery("SELECT one FROM v").withContext(context).noLeakCheck().expectSize().inferRandomAccess()
                                    .returns("one\n" + (hasRows ? "1\n1\n" : ""));
                            assertQuery("SELECT a FROM v").withContext(context).noLeakCheck().expectSize().inferRandomAccess()
                                    .returns("a\n" + (hasRows ? "1\nnull\n" : ""));
                            assertQuery("SELECT count() FROM v").withContext(context).noLeakCheck().expectSize().noRandomAccess()
                                    .returns("count\n" + (hasRows ? 2 : 0) + '\n');
                        }
                    });
                }
            }
        });
    }

    @Test
    public void testDeclaredSubQueryUsedOverridesReachTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String innerSql = "SELECT l.k, l.a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l";
            execute("CREATE VIEW v_in AS (" + innerSql + ")");
            drainWalAndViewQueues();
            final ObjList<String> queries = new ObjList<>();
            queries.add("""
                    DECLARE @q := (DECLARE @c := l.b SELECT k, a, z FROM v_in)
                    SELECT * FROM @q
                    """);
            // the second read parses a copy of the value
            queries.add("""
                    DECLARE @q := (DECLARE @c := l.b SELECT k, a, z FROM v_in)
                    SELECT * FROM @q UNION ALL SELECT * FROM @q
                    """);
            // a value that a read value reads
            queries.add("""
                    DECLARE @q := (DECLARE @c := l.b SELECT k, a, z FROM v_in), @r := (SELECT * FROM @q)
                    SELECT * FROM @r
                    """);
            for (int i = 0; i < queries.size(); i++) {
                final String viewSql = queries.getQuick(i);
                final int repetitions = i == 1 ? 2 : 1;
                forEachViewStatement(viewSql, statement -> {
                    assertViewDependencies(viewSql, "{v_in=[], x=[a, k]}", null, statement);
                    // The outer map predates the variable. A read of the value must still mark the read overridden.
                    execute("""
                            ALTER VIEW v_in AS (
                                DECLARE OVERRIDABLE @c := l.a
                                SELECT l.k, @c AS a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l
                            )
                            """);
                    drainWalAndViewQueues();
                    assertQuery("SELECT a FROM v").noLeakCheck().inferRandomAccess().sizeMayVary()
                            .returns("a\n" + "2\n4\n".repeat(repetitions));
                    try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                        assertQuery("SELECT a FROM v").withContext(context).noLeakCheck()
                                .failsWith("permission denied [table=x, columns=b]");
                    }
                    execute("ALTER VIEW v_in AS (" + innerSql + ")");
                    drainWalAndViewQueues();
                });
            }
        });
    }

    @Test
    public void testExplicitTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE x2 (ts TIMESTAMP, ts2 TIMESTAMP, k SYMBOL, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x2 VALUES (0, 0, 'k1', 1), (3_600_000_000, 3_600_000_000, 'k1', 3)");
            drainWalQueue();
            // A TIMESTAMP() clause names the timestamp that a temporal join or SAMPLE BY reads from the query
            // it follows, so the scan of x2 reads ts2, and not the designated timestamp ts.
            assertDependencies(
                    "SELECT t.a, u.c FROM (SELECT k, a, ts2 FROM x2) t TIMESTAMP(ts2) ASOF JOIN y u ON (k)",
                    "{x2=[a, k, ts2], y=[c, k, ts]}"
            );
            assertDependencies(
                    "SELECT t.k, u.c FROM (SELECT k, ts2 FROM x2) t TIMESTAMP(ts2) SPLICE JOIN y u ON (k)",
                    "{x2=[k, ts2], y=[c, k, ts]}"
            );
            assertDependencies(
                    "SELECT count() FROM (SELECT * FROM x2) t TIMESTAMP(ts2) ASOF JOIN y u ON (k)",
                    "{x2=[k, ts2], y=[k, ts]}"
            );
            assertDependencies(
                    "WITH c AS (SELECT k, a, ts2 FROM x2) SELECT t.a, u.c FROM c t TIMESTAMP(ts2) ASOF JOIN y u ON (k)",
                    "{x2=[a, k, ts2], y=[c, k, ts]}"
            );
            assertDependencies("SELECT count() FROM (SELECT k, ts2 FROM x2) TIMESTAMP(ts2) SAMPLE BY 1h", "{x2=[ts2]}");
            // the view reads no ts, so a reader cannot read it by overriding @c
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := a SELECT t.v, u.c FROM (SELECT k, @c AS v, ts2 FROM x2) t TIMESTAMP(ts2) ASOF JOIN y u ON (k)",
                    "DECLARE @c := ts SELECT * FROM v",
                    "permission denied [table=x2, columns=ts]"
            );
            // A SAMPLE BY that fills keeps a model of its own, whose TIMESTAMP() clause names the timestamp it
            // reads from the sub-query, so the scan of x2 reads ts2 and not ts.
            assertDependencies(
                    "SELECT ts2, count() c, first(v) f FROM (SELECT k v, ts2 FROM x2) TIMESTAMP(ts2) SAMPLE BY 1h FILL(PREV)",
                    "{x2=[k, ts2]}"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := k SELECT ts2, count() c, first(v) f FROM (SELECT @c v, ts2 FROM x2) TIMESTAMP(ts2) SAMPLE BY 1h FILL(PREV)",
                    "DECLARE @c := ts SELECT * FROM v",
                    "permission denied [table=x2, columns=ts]"
            );
            // A sub-query that orders its rows takes its timestamp from its ORDER BY, so the temporal join needs
            // no timestamp of x2 the sub-query does not select. Every read of the view keeps the ORDER BY a temporal
            // join takes its timestamp from, a read that counts the rows of the view too, so no read scans ts, the
            // designated timestamp, with a LIMIT or without one.
            assertDependencies(
                    "SELECT t.a, u.c FROM (SELECT k, a, ts2 FROM x2 ORDER BY ts2) t ASOF JOIN y u ON (k)",
                    "{x2=[a, k, ts2], y=[c, k, ts]}"
            );
            assertDependencies(
                    "SELECT t.a, u.c FROM (SELECT k, a, ts2 FROM x2 ORDER BY ts2 LIMIT 10) t ASOF JOIN y u ON (k)",
                    "{x2=[a, k, ts2], y=[c, k, ts]}"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := a SELECT t.v, u.c FROM (SELECT k, @c AS v, ts2 FROM x2 ORDER BY ts2 LIMIT 10) t ASOF JOIN y u ON (k)",
                    "DECLARE @c := ts SELECT * FROM v",
                    "permission denied [table=x2, columns=ts]"
            );
        });
    }

    @Test
    public void testFlatViewScansLookUpNoDependency() throws Exception {
        // A scan of a view whose own entry for the table lends every column the scan reads looks up no dependency of
        // the view, so opening a view over many tables costs no lookup per scan and table.
        assertMemoryLeak(() -> {
            final int tableCount = 8;
            final StringSink unionSql = new StringSink();
            final StringSink unionRows = new StringSink();
            unionRows.put("x\n");
            for (int i = 0; i < tableCount; i++) {
                execute("CREATE TABLE t" + i + " (ts TIMESTAMP, x LONG, y LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t" + i + " VALUES (0, " + i + ", " + 10 * i + ")");
                unionSql.put(i > 0 ? " UNION ALL " : "").put("SELECT x FROM t").put(i);
                unionRows.put(i).put('\n');
            }
            drainWalQueue();
            execute("CREATE VIEW v_union AS (" + unionSql + ")");
            execute("CREATE VIEW v_join AS (SELECT t0.x, t1.y FROM t0 JOIN t1 ON (ts))");
            drainWalAndViewQueues();
            execute("CREATE VIEW v_outer AS (SELECT x FROM v_union)");
            drainWalAndViewQueues();
            Assert.assertEquals("{t0=[x], t1=[x], t2=[x], t3=[x], t4=[x], t5=[x], t6=[x], t7=[x]}", dependenciesOf("v_union"));
            Assert.assertEquals("{t0=[ts, x], t1=[ts, y]}", dependenciesOf("v_join"));
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertOpensLookUpNoDependency("SELECT * FROM v_union", context, unionRows.toString());
                assertOpensLookUpNoDependency("SELECT * FROM v_outer", context, unionRows.toString());
                assertOpensLookUpNoDependency(
                        "SELECT * FROM v_join",
                        context,
                        """
                                x\ty
                                0\t10
                                """
                );
            }
        });
    }

    @Test
    public void testIndependentWildcardHolders() throws Exception {
        assertMemoryLeak(() -> assertIndependentWildcardHolders(false));
    }

    @Test
    public void testIndependentWildcardHoldersOfSameTable() throws Exception {
        assertMemoryLeak(() -> assertIndependentWildcardHolders(true));
    }

    @Test
    public void testJoinOutputFiltered() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (k SYMBOL, a LONG)");
            execute("INSERT INTO z VALUES ('k1', 7)");
            // A read that filters on the output a, which the view takes from a of z, keeps the filter with the SELECT
            // of the view, above LATEST ON or the window function, where it filters the output. The read scans no
            // column a of x, which no output of the view reads, so a principal with SELECT on the view only runs it.
            assertReads(
                    "SELECT x.ts, x.k, z.a FROM x JOIN z ON (k) LATEST ON ts PARTITION BY k",
                    "{x=[k, ts], z=[a, k]}",
                    "SELECT * FROM v WHERE a = 7",
                    "SELECT k FROM v WHERE a IS NOT NULL"
            );
            assertReads(
                    "SELECT x.ts, z.a, row_number() OVER (PARTITION BY x.k ORDER BY x.ts) rn FROM x JOIN z ON (k)",
                    "{x=[k, ts], z=[a, k]}",
                    "SELECT * FROM v WHERE a = 7 AND rn = 2"
            );
        });
    }

    @Test
    public void testLateralJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies(
                    "SELECT t.a, l.c FROM x t CROSS JOIN LATERAL (SELECT c FROM y u WHERE u.k = t.k LIMIT 1) l",
                    "{x=[a, k], y=[c, k]}"
            );
            // A LATERAL join that no condition keys joins without a key. Its decorrelation scans x a second time, for
            // the values of a the sub-query reads, and the view lends what both scans of x read.
            assertReads(
                    "SELECT o.a, l.n FROM x o LEFT JOIN LATERAL (SELECT count(*) n FROM y WHERE y.c >= o.a AND y.c < o.a + 5) l ON true",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v", "SELECT n FROM v"
            );
            assertReads(
                    "SELECT o.a, l.n, p.mx FROM x o LEFT JOIN LATERAL (SELECT count(*) n FROM y WHERE y.c >= o.a AND y.c < o.a + 5) l ON true CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v", "SELECT mx FROM v"
            );
        });
    }

    @Test
    public void testLateralJoinSharingOuterReference() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The decorrelation of a LATERAL join shares the sub-query on the left side of the join, and the sub-query of
            // the correlated values among the branches of a set operation on its right side, through wrappers that take
            // no view name, see QueryModelWrapper.setViewNameExpr(). A read of the view reads the shared models through
            // the view, whether its FROM clause or a sub-query of one of its expressions holds the join. The right side
            // of the first views adds c of the first row of y, 5, to a, or takes the first c of a row of y of the same
            // k that is greater than a; the sub-query of the last one has the values of c of the rows of y whose c is
            // a + 4, or whose d is b + 6: 5 and 7 for the first row of x, 7 for the second one, so it keeps the rows of
            // x whose a + 3 is less than 5.
            final String sumRows = """
                    k\tv
                    k1\t6
                    k1\t8
                    """;
            assertViewResult("SELECT t.k, l.v FROM (SELECT k, a FROM x) t CROSS JOIN LATERAL (SELECT c + t.a v FROM y u LIMIT 1) l", "{x=[a, k], y=[c]}", sumRows);
            assertViewResult("SELECT t.k, l.v FROM (SELECT k, a FROM x) t LEFT JOIN LATERAL (SELECT c + t.a v FROM y u LIMIT 1) l ON true", "{x=[a, k], y=[c]}", sumRows);
            assertViewResult(
                    "SELECT t.k, l.v FROM (SELECT k, a FROM x) t CROSS JOIN LATERAL (SELECT c v FROM y u WHERE u.k = t.k AND u.c > t.a LIMIT 1) l",
                    "{x=[a, k], y=[c, k]}",
                    """
                            k\tv
                            k1\t5
                            k1\t5
                            """
            );
            final String subQueryViewSql = "SELECT a FROM x WHERE a + 3 < (SELECT min(t2.c) FROM x t1 JOIN LATERAL "
                    + "(SELECT c FROM y WHERE y.c = t1.a + 4 UNION ALL SELECT c FROM y WHERE y.d = t1.b + 6) t2 ON true)";
            assertViewResult(subQueryViewSql, "{x=[a, b], y=[c, d]}", "a\n1\n");
        });
    }

    @Test
    public void testLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT a FROM x LATEST ON ts PARTITION BY k", "{x=[a, k]}");
        });
    }

    @Test
    public void testLentColumnsOfAlteredViewStackLookUpEachColumnOncePerWalk() throws Exception {
        // The walk of a read through a stack of views, of which only the innermost lends the last column it reads,
        // or every column but the first, takes as many steps as the views and the columns, not their product.
        assertMemoryLeak(() -> {
            assertLentColumnLookups(4, 8, false);
            assertLentColumnLookups(16, 64, false);
            assertLentColumnLookups(20, 500, false);
            assertLentColumnLookups(5, 8, true);
            assertLentColumnLookups(20, 500, true);
        });
    }

    @Test
    public void testLentColumnsOfAlteredViewStackStopOnceTheNamesAreLent() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c0 LONG, c1 LONG, c2 LONG, c3 LONG, c4 LONG)");
            execute("INSERT INTO t VALUES (1, 2, 3, 4, 5)");
            execute("CREATE VIEW v2 AS (SELECT c0, c1, c2, c0 AS z FROM t)");
            drainWalAndViewQueues();
            execute("CREATE VIEW v1 AS (SELECT c0, c1, z FROM v2)");
            drainWalAndViewQueues();
            execute("CREATE VIEW v0 AS (SELECT c0, z FROM v1)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v1 AS (SELECT c0, c2 AS c1, z FROM v2)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v2 AS (SELECT c0, c1, c2, c3 AS z FROM t)");
            drainWalAndViewQueues();
            execute("CREATE VIEW w1 AS (SELECT c0, c1 FROM t)");
            drainWalAndViewQueues();
            execute("CREATE VIEW w0 AS (SELECT c0 FROM w1)");
            drainWalAndViewQueues();
            execute("ALTER VIEW w1 AS (SELECT * FROM t)");
            drainWalAndViewQueues();
            Assert.assertEquals("{t=[c0], v1=[], v2=[]}", dependenciesOf("v0"));
            Assert.assertEquals("{t=[c0, c2], v2=[]}", dependenciesOf("v1"));
            Assert.assertEquals("{t=[c0, c1, c2, c3]}", dependenciesOf("v2"));
            Assert.assertEquals("{t=[c0], w1=[]}", dependenciesOf("w0"));
            Assert.assertEquals("{t=[*]}", dependenciesOf("w1"));

            // Some walks follow one that found as many names lent as they read, which a walk that does not start
            // over at its first name takes as lent at the outermost view.
            // A view whose entry lists no more columns than the names left copies them into the sink; one that lists
            // more adds only the names it lends.
            Assert.assertEquals("[]", lentColumnsOf("v0", false));
            Assert.assertEquals("[c0]", lentColumnsOf("v0", false, "c0"));
            Assert.assertEquals("[c0, c2]", lentColumnsOf("v0", false, "c2", "c0"));
            Assert.assertEquals("[c0, c2]", lentColumnsOf("v0", false, "c0", "c2", "c0", "C2"));
            Assert.assertEquals("[c0, c2, c3]", lentColumnsOf("v0", false, "c3", "c0"));
            Assert.assertEquals("[c0, c2, c3]", lentColumnsOf("v0", false, "c0", "c3", "c2"));
            Assert.assertEquals("[c0, c1, c2, c3]", lentColumnsOf("v0", false, "c1", "c3", "c1"));
            Assert.assertEquals("[c0, c1, c2]", lentColumnsOf("v0", false, "c0", "c4", "c1"));
            Assert.assertEquals("[c0]", lentColumnsOf("v0", false, "c4"));
            Assert.assertEquals("[c2]", lentColumnsOf("v1", false, "c2"));
            Assert.assertEquals("[c0, c1, c2]", lentColumnsOf("v1", false, "c2", "c1"));
            Assert.assertEquals("[*, c0]", lentColumnsOf("w0", false, "c0", "c4"));
            Assert.assertEquals("[c0, c3]", lentColumnsOf("v0", false, "c3"));
            Assert.assertEquals("[*, c0]", lentColumnsOf("w0", false, "c4", "c0"));
            Assert.assertEquals("[c0]", lentColumnsOf("w0", false, "c0", "c0"));
            Assert.assertEquals("[*]", lentColumnsOf("w1", false, "c4"));
            // a sink that lends every column before the walk ends it where it lends each of the names
            Assert.assertEquals("[*]", lentColumnsOf("v0", true, "c3"));
            Assert.assertEquals("[*]", lentColumnsOf("v0", true));
            Assert.assertEquals("[*]", lentColumnsOf("v1", true, "c1", "c3"));

            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM v0")
                        .withContext(context)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                c0\tz
                                1\t4
                                """);
                assertQuery("SELECT c1, z FROM v1")
                        .withContext(context)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                c1\tz
                                3\t4
                                """);
                assertQuery("SELECT c0 FROM w0")
                        .withContext(context)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                c0
                                1
                                """);
            }
        });
    }

    @Test
    public void testNarrowedNestedWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A SELECT list that names its columns keeps only those of the wildcard under it, so the view
            // selects no other column of the tables the wildcard selects from, and none of them gets "*".
            assertDependencies("SELECT a FROM (SELECT * FROM x)", "{x=[a]}");
            assertDependencies("SELECT a FROM (x WHERE a > 1)", "{x=[a]}");
            assertDependencies("SELECT * FROM (SELECT a FROM (SELECT * FROM x))", "{x=[a]}");
            assertDependencies("SELECT k, a, c FROM (SELECT * FROM x JOIN y ON (k))", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT k, a FROM (SELECT * FROM x JOIN y ON (k)) WHERE k = 'k1'", "{x=[a, k], y=[k]}");
            assertDependencies("WITH j AS (SELECT * FROM x JOIN y ON (k)) SELECT k, a FROM j", "{x=[a, k], y=[k]}");
            assertDependencies("DECLARE @q := (SELECT * FROM x) SELECT a FROM @q", "{x=[a]}");
            assertDependencies("SELECT k FROM (SELECT * FROM x UNION ALL SELECT * FROM y)", "{x=[k], y=[k]}");
            // a qualified wildcard selects every column of the source it names only
            assertDependencies("SELECT u.* FROM (SELECT * FROM x) s JOIN y u ON (k)", "{x=[k], y=[*]}");
            // PIVOT selects the columns it groups and aggregates, not the ones of its source
            assertDependencies("SELECT * FROM (SELECT * FROM x) PIVOT (sum(a) FOR k IN ('k1'))", "{x=[a, k]}");
            // a key the PIVOT computes passes on no column of the wildcard, only the column its expression reads
            assertDependencies("SELECT \"upper(k)\" AS u, k1 FROM (SELECT * FROM x) PIVOT (sum(a) FOR k IN ('k1') GROUP BY upper(k))", "{x=[a, k]}");
            assertDependencies("SELECT * FROM (SELECT upper(k) u, sum(a) s FROM (SELECT * FROM x))", "{x=[a, k]}");
            // a SELECT list narrows a wildcard in a sub-query of an expression to the columns it names
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM (SELECT * FROM y))", "{x=[a, k], y=[k]}");

            // The view reads no column the base table gains later, even when its SELECT list names every
            // column the wildcard under it selects, so a reader cannot reach such a column through it.
            execute("CREATE VIEW v_narrowed AS (SELECT k, a FROM (SELECT * FROM x))");
            execute("CREATE VIEW v_named AS (DECLARE OVERRIDABLE @c := a SELECT ts, k, @c AS a, b FROM (SELECT * FROM x))");
            drainWalAndViewQueues();
            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[a, k]}", dependenciesOf("v_narrowed"));
            Assert.assertEquals("{x=[a, b, k, ts]}", dependenciesOf("v_named"));
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM v_narrowed")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ta
                                k1\t1
                                k1\t3
                                k2\t5
                                """);
                assertQuery("DECLARE @c := e SELECT * FROM v_named")
                        .withContext(context)
                        .noLeakCheck()
                        .failsWith("permission denied [table=x, columns=e]");
            }
        });
    }

    @Test
    public void testNamedObjectsAreDependenciesWithNoColumns() throws Exception {
        // A view depends on every object its SELECT names besides the tables it reads: the views it expands, the object
        // a table-name function or a SHOW statement names, and a name that a function answers in place of a table. The
        // view reads none of their columns.
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v1 AS (SELECT a, k FROM x)");
            execute("CREATE VIEW v2 AS (SELECT a FROM v1)");
            drainWalAndViewQueues();
            assertRecordedDependencies("SELECT a FROM v2", "{v1=[], v2=[], x=[a]}");
            assertRecordedDependencies("SELECT \"column\" FROM table_columns('x')", "{x=[]}");
            assertRecordedDependencies("SELECT * FROM table_partitions('y')", "{y=[]}");
            assertRecordedDependencies("SELECT \"column\" FROM (SHOW COLUMNS FROM x)", "{x=[]}");
            assertRecordedDependencies("SELECT count() FROM (SHOW TABLES)", "{}");
            assertRecordedDependencies("SELECT count() FROM tables", "{tables=[]}");
            assertRecordedDependencies("SELECT count() FROM tables()", "{}");
            // a PIVOT IN sub-query runs as the reader and does not enter the view's dependencies
            assertRecordedDependencies("SELECT * FROM x PIVOT (sum(a) FOR k IN (SELECT DISTINCT k FROM y))", "{x=[a, k]}");
            // a sub-query of an expression reads its table through the view
            assertRecordedDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM y)", "{x=[a, k], y=[k]}");
        });
    }

    @Test
    public void testMarksOfInnerViewLendNoFurther() throws Exception {
        // A view that master's planner or the legacy one recorded can lend a column only to the reads that set none of
        // its OVERRIDABLE variables, which its dependencies mark. A view that reads the table through it lends such a
        // column, marked, to the same reads, as long as its own SELECT sets no variable of the inner view. A SELECT
        // that sets one reads the column as the principal, and lends it to every read.
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_in AS (DECLARE OVERRIDABLE @c := 0 SELECT k, a, @c AS c FROM x)");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet columns = getViewDefinition("v_in").getDependencies().get("x");
            Assert.assertTrue(columns.remove("a") > -1);
            columns.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "a");
            Assert.assertEquals("{x=[?a, k]}", dependenciesOf("v_in"));

            assertRecordedDependencies("SELECT k, a FROM v_in", "{v_in=[], x=[?a, k]}");
            assertRecordedDependencies("DECLARE @c := 1 SELECT k, a, c FROM v_in", "{v_in=[], x=[a, k]}");
            // the read of x the SELECT makes itself lends a to every read
            assertRecordedDependencies("SELECT i.a, x.a a2 FROM v_in i CROSS JOIN x", "{v_in=[], x=[a]}");
            assertRecordedDependencies("SELECT x.a, i.a a2 FROM x CROSS JOIN v_in i", "{v_in=[], x=[a]}");
            // two reads of x through v_in lend a, marked, once
            assertRecordedDependencies("SELECT i.a, j.a a2 FROM v_in i CROSS JOIN v_in j", "{v_in=[], x=[?a]}");
            // A read that sets @c of v_in through a view that reads only k through it takes the columns each of the two
            // views, which the principal may read, lends every read: k, and not a, which v_in lends only to the reads
            // that set none of its variables.
            assertReads("SELECT k, c FROM v_in", "{v_in=[], x=[k]}", "SELECT * FROM v", "DECLARE @c := k SELECT * FROM v");
            assertOverrideDenied("SELECT k, c FROM v_in", "DECLARE @c := a SELECT * FROM v", "permission denied [table=x, columns=a]");
        });
    }

    @Test
    public void testNestedLateralJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // The domain that decorrelates the right side of a LATERAL join over another LATERAL join reads
                // the left side through a source read, a leaf that names the left side without holding its plan,
                // so the walk of the columns the plan reads visits each inner join once. Nothing reads the column
                // the right sides select, so the plan reads no column of y.
                assertLateralJoinDependencies(compiler, count -> lateralJoins("SELECT k, a FROM x", count), "{x=[a, k], y=[]}");
                // the plan prunes the columns of the left side the joins above it read none of
                assertLateralJoinDependencies(compiler, count -> lateralJoins("SELECT * FROM x", count), "{x=[a, k], y=[]}");
                // A count over a wildcard of the joins reads only the columns the joins read themselves. The walk
                // reaches the scan of x under the wildcard through the LATERAL joins.
                assertLateralJoinDependencies(
                        compiler,
                        count -> "SELECT count() FROM (SELECT * FROM (SELECT * FROM x) w CROSS JOIN (" + lateralJoins("SELECT k, a FROM x", count) + ") c)",
                        "{x=[a, k], y=[]}"
                );
            }
            // A read of the view gives the view to the models the joins share once, through the places that hold them,
            // see QueryModelWrapper.setViewNameExpr().
            assertReads(lateralJoins("SELECT k, a FROM x", 16), "{x=[a, k], y=[]}", "SELECT * FROM v");
        });
    }

    @Test
    public void testNestedView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v2 AS (SELECT u.a, u.k, u.ts FROM x u)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[a, k, ts]}", dependenciesOf("v2"));
            // a read of the outer view reads the tables of the inner one through the outer one
            assertDependencies("SELECT w.a FROM v2 w", "{v2=[], x=[a]}");
            assertDependencies("SELECT * FROM v2", "{v2=[], x=[a, k, ts]}");
        });
    }

    @Test
    public void testNestedViewWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_join AS (SELECT * FROM x JOIN y ON (k))");
            drainWalAndViewQueues();
            // A read of the outer view reads the tables of the inner one on the authority of the outer one,
            // which selects every column of them only through a wildcard of its own.
            assertDependencies("SELECT * FROM v_join", "{v_join=[], x=[*], y=[*]}");
            assertDependencies("SELECT w.* FROM v_join w", "{v_join=[], x=[*], y=[*]}");
            assertDependencies("SELECT a FROM v_join", "{v_join=[], x=[a, k], y=[k]}");
            assertDependencies("SELECT * FROM (SELECT k, c FROM v_join)", "{v_join=[], x=[k], y=[c, k]}");
        });
    }

    @Test
    public void testNestedWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a wildcard over a sub-query, a CTE or a view that selects every column of a table selects
            // every column of it too
            assertDependencies("SELECT * FROM (SELECT * FROM x)", "{x=[*]}");
            assertDependencies("SELECT * FROM (x WHERE a > 1)", "{x=[*]}");
            assertDependencies("WITH c AS (SELECT * FROM x) SELECT * FROM c WHERE a > 1", "{x=[*]}");
            assertDependencies("DECLARE @q := (SELECT * FROM x) SELECT * FROM @q", "{x=[*]}");
            assertDependencies("SELECT * FROM x JOIN (SELECT * FROM y) s ON (k)", "{x=[*], y=[*]}");
            assertDependencies("SELECT s.* FROM (SELECT * FROM x) s JOIN y u ON (k)", "{x=[*], y=[k]}");
            assertDependencies(
                    "SELECT * FROM (SELECT * FROM x UNION ALL SELECT * FROM y)",
                    "{x=[*], y=[*]}"
            );
            assertDependencies(
                    "SELECT t.* FROM x t CROSS JOIN LATERAL (SELECT * FROM y u WHERE u.k = t.k) l",
                    "{x=[*], y=[k]}"
            );
        });
    }

    @Test
    public void testOrderSensitiveAggregatesOverOrderedSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertViewResult(
                    "SELECT string_agg(a::STRING, ',') s FROM (SELECT * FROM x ORDER BY b DESC)",
                    "{x=[a, b]}",
                    "s\n3,1\n"
            );
            assertViewResult(
                    "SELECT array_agg(a::DOUBLE) arr FROM (SELECT * FROM x ORDER BY b DESC)",
                    "{x=[a, b]}",
                    "arr\n[3.0,1.0]\n"
            );
            assertViewResult(
                    "SELECT first(a) f, last(a) l FROM (SELECT * FROM x ORDER BY b DESC)",
                    "{x=[a, b]}",
                    "f\tl\n3\t1\n"
            );
        });
    }

    @Test
    public void testOutermostViewFormatVersionDecidesSubQueryReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String innerSql = "SELECT a, k FROM x WHERE k IN (SELECT k FROM y WHERE c > 0)";
            execute("CREATE VIEW v_old AS (" + innerSql + ")");
            execute("CREATE VIEW v_new AS (" + innerSql + ")");
            drainWalAndViewQueues();
            // an earlier release recorded v_old with none of the columns its sub-query reads
            recordEarlierReleaseViewDefinition("v_old", "x:a,k", "y");
            // The definition of the outermost view a read expands decides how the sub-queries of every view under it
            // read their tables, see ViewDefinition.hasSubQueryReads(). A view this build records over v_old reads the
            // sub-query of v_old through itself, and lends it the columns of y it reads, so a principal that may read
            // neither y nor v_old reads it.
            execute("CREATE VIEW v_new_over_old AS (SELECT a FROM v_old)");
            // An earlier release recorded v_old_over_new over v_new, here with the columns of y the sub-query of v_new
            // names, and a read of it reads that sub-query as the reader, although a read of v_new reads it through
            // v_new.
            execute("CREATE VIEW v_old_over_new AS (SELECT a FROM v_new)");
            drainWalAndViewQueues();
            recordEarlierReleaseViewDefinition("v_old_over_new", "v_new", "x:a,k", "y:c,k");
            Assert.assertEquals("{v_old=[], x=[a, k], y=[c, k]}", dependenciesOf("v_new_over_old"));
            final String rows = """
                    a
                    1
                    3
                    """;
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_old")) {
                assertQuery("SELECT * FROM v_new_over_old").withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
            }
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_new")) {
                assertQuery("SELECT * FROM v_old_over_new").withContext(context).noLeakCheck().failsWith("permission denied [table=y, columns=k,c]");
            }
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT a FROM v_new").withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
            }
        });
    }

    @Test
    public void testOverridableAllDoesNotLendColumnsEliminatedByUnconditionalFalse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A plain FALSE ON residual combined with an IN ALL WHERE filter in JoinOrdering.place must keep
            // the FALSE constant non-inAllFolded, so an outer multi-table predicate folded by that FALSE does
            // not lend dead columns (a, c) into the view's dependencies.
            final String deadJoinSql = """
                    DECLARE OVERRIDABLE @d := ALL
                    SELECT k FROM (
                        SELECT x.k, x.a, y.c
                        FROM x
                        JOIN y ON x.k = y.k AND NOT (true OR y.k = 'z')
                        WHERE y.d IN @d
                    )
                    WHERE a + c > 0""";
            assertReads(false, deadJoinSql, "{x=[k], y=[k]}", "SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v");

            // Same dead join with NOT IN @d: combineConstantFilter keeps plain FALSE non-inAllFolded.
            final String deadJoinNotInSql = """
                    DECLARE OVERRIDABLE @d := ALL
                    SELECT k FROM (
                        SELECT x.k, x.a, y.c
                        FROM x
                        JOIN y ON x.k = y.k AND NOT (true OR y.k = 'z')
                        WHERE y.d NOT IN @d
                    )
                    WHERE a + c > 0""";
            assertReads(false, deadJoinNotInSql, "{x=[k], y=[k]}", "SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v");

            // Absorbing plain constants (`AND false`, `OR true`) clear isInAllFolded and must not lend dead sibling k
            // or the absorbed direct IN ALL column itself.
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsK = {"SELECT * FROM v", "DECLARE @k := ('other',) SELECT * FROM v"};
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (b IN @b AND false) AND k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (b NOT IN @b AND false) AND k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ((b IN @b AND false) OR false) AND k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ((b NOT IN @b AND false) OR false) AND k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE NOT (b NOT IN @b OR true) AND k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE NOT (b IN @b OR true) AND k = 'k1'", "{x=[a]}", readsB);

            // Right-hand plain absorbing constants (`OR true`, `NOT (... AND false)`) must not lend dead sibling k or b.
            assertReads(false, "SELECT a FROM x WHERE k = 'k1' OR true", "{x=[a]}", "SELECT * FROM v");
            assertReads(false, "SELECT a FROM x WHERE NOT (k = 'k1' AND false)", "{x=[a]}", "SELECT * FROM v");
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE k = 'k1' OR (b IN @b OR true)", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE NOT (k = 'k1' AND (b IN @b AND false))", "{x=[a]}", readsB);

            // Reversed/left-associative dead conjuncts, OR true, dead joins, and layered subqueries must not lend
            // speculative sibling columns or absorbed IN ALL columns once an enclosing plain constant absorbs the branch.
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM x WHERE b > 0 AND k NOT IN @k AND false", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM x WHERE (b > 0 AND k NOT IN @k) AND false", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM x WHERE (k IN @k OR b > 0) OR true", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM x WHERE true OR (k IN @k OR b > 0)", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM (SELECT a FROM x WHERE k IN @k OR b > 0) WHERE false", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM (SELECT a, b, k FROM x WHERE b > 0 AND k NOT IN @k) WHERE false", "{x=[a]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT a FROM (SELECT a, b, k FROM (SELECT a, b, k FROM x WHERE b > 0) WHERE k NOT IN @k) WHERE false", "{x=[a]}", readsK);
            final String reversedDeadJoinSql = """
                    DECLARE OVERRIDABLE @d := ALL
                    SELECT x.k FROM x
                    JOIN y ON x.k = y.k AND false
                    WHERE x.b + y.c > 0 AND y.d NOT IN @d""";
            assertReads(false, reversedDeadJoinSql, "{x=[k], y=[k]}", "SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v");
            final String deadJoinTrueInAllSql = """
                    DECLARE OVERRIDABLE @d := ALL
                    SELECT x.k FROM x
                    JOIN y ON x.k = y.k AND false
                    WHERE y.d IN @d OR x.b + y.c > 0""";
            assertReads(false, deadJoinTrueInAllSql, "{x=[k], y=[k]}", "SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v");
            final String liveJoinTrueInAllSql = """
                    DECLARE OVERRIDABLE @d := ALL
                    SELECT x.k FROM x
                    JOIN y ON x.k = y.k AND x.a > 0
                    WHERE y.d IN @d OR x.b + y.c > 0""";
            assertReads(false, liveJoinTrueInAllSql, "{x=[a, b, k], y=[c, d, k]}", "SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v");

            // A UNION ALL view with an OVERRIDABLE expression must not lend x(b) or dead IN ALL columns from dead branches.
            final String unionSql = """
                    DECLARE OVERRIDABLE @d := ALL, OVERRIDABLE @out := 0L
                    SELECT a, @out AS val FROM x
                    UNION ALL
                    SELECT a, 0L AS val FROM (
                        SELECT x.a, x.b, y.c
                        FROM x
                        JOIN y ON x.k = y.k AND NOT (true OR y.k = 'z')
                        WHERE y.d IN @d
                    )
                    WHERE b + c > 0""";
            execute("CREATE VIEW v_dead_join AS (" + unionSql + ")");
            drainWalAndViewQueues();
            TestUtils.assertEquals("{x=[a, k], y=[k]}", dependenciesOf("v_dead_join"));
            try (SqlExecutionContext reader = denyBaseTableSelectContext()) {
                assertQuery("DECLARE @out := b SELECT * FROM v_dead_join")
                        .withContext(reader)
                        .noLeakCheck()
                        .failsWith("permission denied [table=x, columns=b]");
            }
            execute("""
                    CREATE VIEW v_dead_where AS (
                        DECLARE OVERRIDABLE @k := ALL, OVERRIDABLE @out := 0L
                        SELECT a, @out AS val FROM x WHERE b > 0 AND k NOT IN @k AND false
                    )""");
            drainWalAndViewQueues();
            TestUtils.assertEquals("{x=[a]}", dependenciesOf("v_dead_where"));
            try (SqlExecutionContext reader = denyBaseTableSelectContext()) {
                assertQuery("DECLARE @out := b SELECT * FROM v_dead_where")
                        .withContext(reader)
                        .noLeakCheck()
                        .failsWith("permission denied [table=x, columns=b]");
            }
        });
    }

    @Test
    public void testOverridableAllDoesNotLendDeadBranchesOfCoalesceOrReplace() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            // BOOLEAN COALESCE always evaluates and returns its first argument regardless of IN ALL, so trailing
            // arguments are unconditionally dead and must not be lent.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE COALESCE(b IN @b, k = 'k1')", "{x=[a, b]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE COALESCE(a > 0, b IN @b, k = 'k1')", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE COALESCE(true, b IN @b) OR k = 'k1'", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE COALESCE(NULL::BOOLEAN, b IN @b, k = 'k1')", "{x=[a]}", readsB);
            // Unconditional replace/substring short-circuits triggered by plain constants must not lend dead siblings
            // or dead IN ALL arguments.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('', CASE WHEN b IN @b THEN 'a' ELSE 'b' END, cast(k AS STRING)) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS STRING), '', CASE WHEN b IN @b THEN cast(k AS STRING) ELSE 'z' END) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS VARCHAR), ''::VARCHAR, CASE WHEN b IN @b THEN cast(k AS VARCHAR) ELSE 'z'::VARCHAR END) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('', CASE WHEN b IN @b THEN '' ELSE 'a' END, cast(k AS STRING)) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('', cast(k AS STRING), CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS STRING), cast(k AS STRING), NULL::STRING) AS s FROM x WHERE b IN @b", "{x=[a, b]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS VARCHAR), cast(k AS VARCHAR), NULL::VARCHAR) AS s FROM x WHERE b IN @b", "{x=[a, b]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(NULL::STRING, 1, CASE WHEN b IN @b THEN 0 ELSE 1 END) AS s FROM x", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(cast(k AS STRING), 1, 0) AS s FROM x WHERE b IN @b", "{x=[a, b]}", readsB);
            // When the triggering empty/NULL argument of replace() IS IN ALL-folded, the dropped sibling IS lent.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS STRING), cast(k AS STRING), CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) AS s FROM x", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS VARCHAR), CASE WHEN b IN @b THEN ''::VARCHAR ELSE '1'::VARCHAR END, cast(k AS VARCHAR)) AS s FROM x", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS VARCHAR), cast(k AS VARCHAR), CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END) AS s FROM x", "{x=[a, b, k]}", readsB);

            // Unconditional bindCall / constant-folding short-circuits that produce the same constant regardless of
            // IN ALL must not mark the result inAllFolded or lend dead sibling k or dead IN ALL column b.
            final String[] deadSimplifiedSqls = {
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE (NULL::DOUBLE + CASE WHEN b IN @b THEN 1.0 ELSE 2.0 END) IS NULL OR k = 'k1'",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE ((b IN @b) != NULL) OR k = 'k1'",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val, left(concat(k, cast(b IN @b AS STRING)), NULL::INT) AS s FROM x",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE typeOf(b IN @b) = 'BOOLEAN' OR k = 'k1'",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE (CASE WHEN b IN @b THEN NULL ELSE NULL END) IS NULL OR k = 'k1'",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE COALESCE(CASE WHEN b IN @b THEN NULL END, k = 'k1')",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE COALESCE(NULL, b IN @b, k = 'k1')",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val, format_type(CAST(b IN @b AS INT), length(k)) AS s FROM x",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE format_type(CAST(b IN @b AS INT), 0) IS NULL OR k = 'k1'",
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val FROM x WHERE CASE true WHEN true THEN true WHEN false THEN true ELSE (b IN @b) END OR k = 'k1'"
            };
            for (String deadSql : deadSimplifiedSqls) {
                assertReads(false, deadSql, "{x=[a]}", readsB);
                assertOverrideDenied(deadSql, "DECLARE @out := k SELECT * FROM v", "permission denied [table=x, columns=k]");
            }
            // Positive control: when the SWITCH key itself is IN ALL-folded, the discarded ELSE branch becomes live
            // under override and must still lend k.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE CASE (b IN @b) WHEN true THEN true WHEN false THEN true ELSE k = 'k1' END",
                    "{x=[a, b, k]}",
                    readsB
            );
        });
    }

    @Test
    public void testOverridableAllPreservesInAllColumnsAcrossFilterPushdownDecorrelationCursorsAndRoundDecimal() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (99,) SELECT * FROM v"};

            // FilterPushdown AND-split across join inputs (including wrapped-join merged Filter attaching
            // inAllFoldedColumns onto the AND node itself), computed-projection splitConjuncts, and CROSS JOIN keySteps.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x JOIN y ON x.k = y.k WHERE ((y.d IN @d OR y.c > 0) AND x.a > 0) AND y.k = 'k1'",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT a FROM (SELECT x.a, y.k, y.c, y.d FROM x JOIN y ON x.k = y.k WHERE x.a > 0 AND y.k = 'k1') WHERE d IN @d OR c > 0",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT a FROM (SELECT x.a, x.b + 1 AS bp, y.k, y.c, y.d FROM x JOIN y ON x.k = y.k) WHERE ((d IN @d OR c > 0) AND bp > 1) AND a > 0",
                    "{x=[a, b, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x CROSS JOIN y WHERE (y.d IN @d OR y.c > 0) AND x.k = y.k",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x CROSS JOIN y WHERE x.k = y.k AND (y.d IN @d OR y.c > 0)",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );

            // Decorrelation CorrelationKeys.dropEqualities, keyOuterConditions, and DecorrelationContext.isTrue.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y WHERE y.k = o.k AND (y.d IN @d OR y.c > 0)) l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y WHERE (y.d IN @d OR y.c > 0) AND y.k = o.k) l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y WHERE y.k = o.k AND (y.d IN @d OR y.c > 0) AND y.k = 'k1') l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y WHERE y.k = o.k AND (y.d IN @d OR o.b > 0)) l",
                    "{x=[a, b, k], y=[d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT DISTINCT y.k FROM y WHERE y.k = o.k AND (y.d IN @d OR y.c > 0)) l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a, l.n FROM x o CROSS JOIN LATERAL (SELECT y.k, count() n FROM y WHERE y.k = o.k AND (y.d IN @d OR y.c > 0) GROUP BY y.k) l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o JOIN LATERAL (SELECT y.k, y.c, y.d FROM y) l ON l.k = o.k AND (l.d IN @d OR l.c > 0)",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y JOIN x x2 ON y.k = x2.k AND (y.d IN @d OR y.c > 0) WHERE x2.k = o.k) l",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );

            // Boolean scalar subquery (CursorExpression) preserves inAllFoldedColumns in FunctionBinder.toBooleanSubquery
            // and BoundExpressionRewriter.map (including through derived-table projections).
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (SELECT true) AND (b IN @b OR k = 'k1')",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (b IN @b OR k = 'k1') AND (SELECT true)",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM (SELECT a, b, k FROM x) WHERE (SELECT true) AND (b IN @b OR k = 'k1')",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM (SELECT a, b + 1 AS bp, k AS k2 FROM x) WHERE (SELECT true) AND (bp IN @b OR k2 = 'k1')",
                    "{x=[a, b, k]}",
                    readsB
            );

            // HORIZON JOIN ON residual with IN ALL + sibling column lends y(c).
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a, count(y.k) n FROM x HORIZON JOIN y ON x.k = y.k AND (y.d IN @d OR y.c > 0) RANGE FROM 0s TO 1s STEP 1s AS h",
                    "{x=[a, k, ts], y=[c, d, k, ts]}",
                    readsD
            );

            // RoundDecimalFunctionFactory family returning arg 0 when scale >= value scale marks IN ALL decision.
            execute("CREATE TABLE x_dec (ts TIMESTAMP, k SYMBOL, b LONG, d DECIMAL(10, 2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x_dec VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 2, 1.50m)");
            drainWalQueue();
            for (String fn : new String[]{"round", "round_down", "round_half_even", "round_up", "ceil", "ceiling", "floor"}) {
                assertReads(
                        false,
                        "DECLARE OVERRIDABLE @b := ALL SELECT ts, " + fn + "(d, CASE WHEN b IN @b THEN 2 ELSE 1 END) AS r FROM x_dec",
                        "{x_dec=[b, d, ts]}",
                        readsB
                );
                assertReads(
                        false,
                        "DECLARE OVERRIDABLE @b := ALL SELECT ts FROM x_dec WHERE " + fn + "(1.50m, CASE WHEN b IN @b THEN 2 ELSE 1 END) = 1.50m OR k = 'k1'",
                        "{x_dec=[b, k, ts]}",
                        readsB
                );
            }

            // Main-path coverage for AND/OR operand orders (including non-top-level AND expressions exercising
            // AndFunctionFactory.bindCall directly), JoinOrdering, FilterPushdown reduced LEFT JOIN,
            // TemporalJoinBinder WINDOW JOIN NOT IN, multi-use CTE RemappedCopy, and implicit NULL->VARCHAR conversion.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (k = 'k1' OR b IN @b) AND a > 0", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE a > 0 AND (k = 'k1' OR b IN @b)", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a, ((k = 'k1' OR b IN @b) AND a > 0) AS f1, (a > 0 AND (k = 'k1' OR b IN @b)) AS f2 FROM x", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE a > 0 OR (k = 'k1' AND b NOT IN @b)", "{x=[a, b, k]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (k = 'k1' OR b IN @b) AND false", "{x=[a]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x LEFT JOIN y ON x.k = y.k AND (y.d IN @d OR y.c = 1)", "{x=[a, k], y=[c, d, k]}", readsD);
            assertReads(false, "DECLARE OVERRIDABLE @d := ALL SELECT x.a, y.c FROM x LEFT JOIN y ON y.d IN @d WHERE y.c > 0", "{x=[a], y=[c, d]}", readsD);
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a, sum(y.c) s FROM x WINDOW JOIN y ON x.k = y.k AND y.d NOT IN @d RANGE BETWEEN 2 HOURS PRECEDING AND 2 HOURS FOLLOWING",
                    "{x=[a, k, ts], y=[c, d, k, ts]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x JOIN y ON x.k = y.k AND x.b > 0 AND (y.d IN @d OR y.c > 0)",
                    "{x=[a, b, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x JOIN y ON x.k = y.k AND x.b > 0 AND (y.d IN @d OR y.c > 0) AND false",
                    "{x=[a, b, k], y=[k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM (SELECT a, b, k AS k2 FROM x) WHERE (k2 = 'k1' OR b IN @b) AND a > 0",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL WITH c AS (SELECT a, b, k FROM x) SELECT c1.a, c2.a AS a2 FROM c c1 JOIN c c2 ON c1.a = c2.a WHERE (c1.b IN @b OR c1.k = 'k1') AND c2.a > 0",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS VARCHAR), cast(k AS VARCHAR), CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) AS s FROM x",
                    "{x=[a, b, k]}",
                    readsB
            );
        });
    }

    @Test
    public void testOverridableAllPreservesInAllAcrossPrePruningPassesCastReplaceAndMultiTableDeadJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, c LONG, d LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 1, 6)");
            drainWalQueue();
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v"};
            final String[] readsK = {"SELECT * FROM v", "DECLARE @k := ('k1',) SELECT * FROM v"};
            final String[] readsBK = {"SELECT * FROM v", "DECLARE @b := (2,), @k := ('k1',) SELECT * FROM v"};

            // D2: FilterPushdown.mergeInnerFilter must preserve inAllFoldedColumns attached to outer AND nodes.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM (SELECT a, b, k FROM x WHERE a < 100) WHERE (a > 0 AND b > 0) AND (b IN @b OR k = 'k1')",
                    "{x=[a, b, k]}",
                    readsB
            );
            // D2: FilterPushdown.hoistEarlierJoinConjuncts must preserve inAllFoldedColumns when all conjuncts hoist
            // (wrapped in CAST so JoinBinder keeps the outer AND intact until FilterPushdown).
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x JOIN y ON x.k = y.k JOIN z ON y.k = z.k WHERE CAST(((x.a > 0 AND y.c > 0) AND (z.d IN @d OR z.c > 0)) AS BOOLEAN)",
                    "{x=[a, k], y=[c, k], z=[c, d, k]}",
                    readsD
            );
            // D2 + M1 RemappedCopy: FilterPushdown.pushSetConjuncts pushes timestamp conjuncts into UNION ALL branches.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT ts, a FROM (
                                SELECT ts, a, b, k FROM x
                                UNION ALL
                                SELECT ts, a, b, k FROM x
                            )
                            WHERE (ts >= '1970-01-01T00:00:00.000000Z' AND ts < '1970-01-02T00:00:00.000000Z') AND (b IN @b OR k = 'k1')""",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT ts, a FROM (
                                SELECT ts, a, b, k FROM x
                                UNION ALL
                                SELECT ts, a, b, k FROM x
                            )
                            WHERE ts >= '1970-01-01T00:00:00.000000Z' AND (b IN @b OR k = 'k1')""",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            // D2: FilterPushdown.pushKeySubstitutedConjuncts substitutes master key conjuncts into slave input.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a FROM x JOIN y ON x.a = y.c WHERE CAST(((x.a > 0 AND x.a < 100) AND (y.d IN @d OR y.k = 'k1')) AS BOOLEAN)",
                    "{x=[a], y=[c, d, k]}",
                    readsD
            );
            // D2: Decorrelation.liftOuterTerms lifts outer conjuncts from LATERAL filter and inner-join postJoinFilter.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y WHERE (o.a > 0 AND o.b > 0) AND (y.d IN @d OR y.c > 0)) l",
                    "{x=[a, b], y=[c, d]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y JOIN z ON y.k = z.k WHERE (o.a > 0 AND o.b > 0) AND (y.d IN @d OR z.c > 0)) l",
                    "{x=[a, b], y=[d, k], z=[c, k]}",
                    readsD
            );
            // D2: ScalarCompensation.hoistCompensatedConjuncts hoists compensated count conjuncts off LEFT JOIN LATERAL.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT o.a FROM x o LEFT JOIN LATERAL (SELECT count() AS cnt FROM y WHERE y.k = o.k) l ON true WHERE CAST(((l.cnt = 0 AND l.cnt < 5) AND (o.b IN @b OR o.k = 'k1')) AS BOOLEAN)",
                    "{x=[a, b, k], y=[k]}",
                    readsB
            );
            // D2 + M1 CorrelationKeys.keyOuterConditions: DecorrelationDomains.moveDomainConjuncts and keyOuterConditions.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.k FROM y JOIN z ON y.k = z.k AND (z.k = o.k AND (z.d IN @d OR z.c > 0)) WHERE (y.k = o.k AND z.k = o.k) AND (y.d IN @d OR y.c > 0)) l",
                    "{x=[a, k], y=[c, d, k], z=[c, d, k]}",
                    readsD
            );

            // D4: Same-type CAST in FunctionBinder.returnCastArgument must preserve inAllFoldedColumns.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE CAST(((b IN @b OR k = 'k1') AND a > 0) AS BOOLEAN)",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT CAST((CASE WHEN b IN @b THEN a ELSE b END) AS LONG) AS v FROM x",
                    "{x=[a, b]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE CAST(((SELECT true) AND (b IN @b OR k = 'k1')) AS BOOLEAN)",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT o.a, l.v FROM x o CROSS JOIN LATERAL (SELECT CAST((CASE WHEN o.b IN @b THEN o.a ELSE o.b END) AS LONG) AS v FROM y WHERE y.k = o.k) l",
                    "{x=[a, b, k], y=[k]}",
                    readsB
            );

            // D5: ReplaceStrFunctionFactory with plain '' and IN ALL-folded NULL keeps isInAllFolded for enclosing
            // predicates while not lending its own dead arg1/arg2 (even the IN ALL column inside arg1/arg2).
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('', CASE WHEN b IN @b THEN NULL::STRING ELSE 'a' END, 'x') IS NULL OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('', 'a', CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) IS NULL OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('', cast(k AS STRING), CASE WHEN b IN @b OR a > 0 THEN NULL::STRING ELSE 'x' END) AS s FROM x",
                    "{x=[a]}",
                    readsB
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 'x' SELECT a, @out AS val, replace('', cast(k AS STRING), CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) AS s FROM x",
                    "DECLARE @out := k SELECT * FROM v",
                    "permission denied [table=x, columns=k]"
            );

            // D6: JoinOrdering must not drop inAllFoldedColumns when a plain FALSE lands on a later step than the
            // step where the overridden predicate executes (3-table INNER JOIN and 2-table LEFT JOIN).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT x.k FROM x
                            JOIN y ON x.k = y.k AND (y.d IN @d OR x.b > 0)
                            JOIN z ON x.k = z.k AND false""",
                    "{x=[b, k], y=[d, k], z=[k]}",
                    readsD
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT x.k FROM x
                            JOIN y ON x.k = y.k AND (y.d IN @d OR y.c > 0)
                            JOIN z ON x.k = z.k AND false""",
                    "{x=[k], y=[c, d, k], z=[k]}",
                    readsD
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT x.k FROM x
                            LEFT JOIN y ON x.k = y.k
                            WHERE (x.b IN @b OR x.a > 0) AND @mode = 'detail'""",
                    "{x=[a, b, k], y=[k]}",
                    "SELECT * FROM v",
                    "DECLARE @b := (2,) SELECT * FROM v",
                    "DECLARE @b := (2,), @mode := 'detail' SELECT * FROM v"
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT x.k FROM x
                            LEFT JOIN y ON x.k = y.k
                            WHERE NOT (x.b IN @b OR x.a <= 0) AND false""",
                    "{x=[a, b, k], y=[k]}",
                    readsB
            );

            // M1: Additional main-path coverage for ColumnRemap (derived WHERE over GROUP BY),
            // captureImplicitConversionBound (NULL::VARCHAR -> STRING), inAllFoldedColumnRecorder (nested IN ALL),
            // SubStringFunctionFactory IN ALL NULL in all 3 slots, combined two-IN-ALL AND/OR,
            // reduced unkeyed LEFT JOIN (FilterPushdown), and WINDOW JOIN master WHERE NOT IN ALL.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @k := ALL SELECT k, s FROM (SELECT k, sum(a) AS s, sum(b) AS sb FROM x GROUP BY k) WHERE (k IN @k OR sb > 0) AND k = 'k1'",
                    "{x=[a, b, k]}",
                    readsK
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(cast(a AS STRING), cast(k AS STRING), CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END) AS s FROM x",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @flag := ALL SELECT a FROM x WHERE CAST((b IN @b OR k = 'k1') AS INT) IN @flag",
                    "{x=[a, b, k]}",
                    "SELECT * FROM v",
                    "DECLARE @b := (2,), @flag := (1,) SELECT * FROM v"
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END, 1, length(cast(k AS STRING))) AS s FROM x",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(cast(a AS STRING), CASE WHEN b IN @b THEN NULL::INT ELSE 1 END, length(cast(k AS STRING))) AS s FROM x",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(cast(k AS STRING), 1, CASE WHEN b IN @b THEN NULL::INT ELSE 2 END) AS s FROM x",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @k := ALL SELECT a, ((b IN @b OR k = 'k1') AND (k IN @k OR a > 0)) AS f1, ((b NOT IN @b AND k = 'k1') OR (k NOT IN @k AND a > 0)) AS f2 FROM x",
                    "{x=[a, b, k]}",
                    readsBK
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.a, y.k FROM x LEFT JOIN y ON (y.d IN @d OR y.c > 0) WHERE y.k = 'k1'",
                    "{x=[a], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT x.ts, x.k, sum(y.c) AS s
                            FROM x
                            WINDOW JOIN y ON x.k = y.k RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING
                            WHERE x.b NOT IN @b AND x.a > 0""",
                    "{x=[a, b, k, ts], y=[c, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT date_trunc(CASE WHEN b IN @b THEN 'nanosecond' ELSE 'day' END, k) AS d FROM x",
                    "{x=[b, k]}",
                    "SELECT * FROM v"
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT date_trunc(CASE WHEN b IN @b THEN 'microsecond' ELSE 'day' END, a) AS d FROM x",
                    "{x=[a, b]}",
                    "SELECT * FROM v"
            );
        });
    }

    @Test
    public void testOverridableAllFilterLendsItsColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A filter whose list defaults to ALL tests nothing, and the optimiser folds it out of the plan of the
            // view's own SELECT. A read that sets a list for the variable filters on the column, as the view does by
            // default when it declares a list. So the view lends the column to every read either way, as it lends the
            // column of any filter it writes.
            final String allSql = "DECLARE OVERRIDABLE @b := ALL SELECT ts, k, a FROM x WHERE b IN @b";
            final String listSql = "DECLARE OVERRIDABLE @b := (2, 4) SELECT ts, k, a FROM x WHERE b IN @b";
            final String[] reads = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v", "DECLARE @b := ALL SELECT * FROM v"};
            // The view lends b for the reads that set a list, which the reads that set nothing do not scan.
            assertReads(false, allSql, "{x=[a, b, k, ts]}", reads);
            assertReads(listSql, "{x=[a, b, k, ts]}", reads);
            // so does IN ALL written into the SQL, which the SQL writes as a filter
            assertReads(false, "SELECT ts, k, a FROM x WHERE b IN ALL", "{x=[a, b, k, ts]}", "SELECT * FROM v");
            // and a filter of a sub-query of an expression, which a read sets the list of as well
            final String subQuerySql = "SELECT ts, k FROM x WHERE a < (SELECT max(u.a) FROM x u WHERE u.b IN @b)";
            assertReads("DECLARE OVERRIDABLE @b := (2, 4) " + subQuerySql, "{x=[a, b, k, ts]}", reads);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL " + subQuerySql, "{x=[a, b, k, ts]}", reads);
            // and a filter of a LATERAL body on a column of the outer query, which a read that sets a list correlates
            // the body on, while the plan of the view's own SELECT does not
            final String lateralSql = "SELECT t.ts, t.a, l.c FROM x t CROSS JOIN LATERAL (SELECT c FROM y u WHERE t.b IN @b LIMIT 1) l";
            assertReads("DECLARE OVERRIDABLE @b := (2, 4) " + lateralSql, "{x=[a, b, ts], y=[c]}", reads);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL " + lateralSql, "{x=[a, b, ts], y=[c]}", reads);
            // Without the filter, the SELECT scans no column of the sub-query, while a read that sets a list for @b
            // filters above the LIMIT and scans b alone, which the view lends.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT count() c FROM (SELECT * FROM x LIMIT 10) WHERE b IN @b",
                    "{x=[b]}",
                    "SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"
            );
            // The view scans a for sum(a) and lends b for the filter when a read sets a list; k is unused.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT count() n, sum(a) s FROM (SELECT a, b, k FROM x) WHERE b IN @b",
                    "{x=[a, b]}",
                    "SELECT * FROM v", "SELECT n FROM v", "DECLARE @b := (2,) SELECT * FROM v"
            );
            // The principal that records the view lends the column, so it has to be one it may read.
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("x", "b"), bindVariableService, null, -1, null)) {
                TestUtils.assertContains(denialOf("CREATE VIEW v AS (" + allSql + ")", context), "permission denied [table=x, column=b]");
                Assert.assertNull(engine.getTableTokenIfExists("v"));
            }
        });
    }

    @Test
    public void testOverridableAllFoldedConnectivesLendSiblingColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsK = {"SELECT * FROM v", "DECLARE @k := ('other',) SELECT * FROM v"};
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (99,) SELECT * FROM v"};

            // Top-level AND with NOT IN @v in WHERE, JOIN ON, JOIN WHERE, and mergeable subqueries.
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT ts, a FROM x WHERE k NOT IN @k AND b = 2", "{x=[a, b, k, ts]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT ts, a FROM x WHERE b = 2 AND k NOT IN @k", "{x=[a, b, k, ts]}", readsK);
            assertReads(false, "DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a FROM x LEFT JOIN y ON x.k = y.k AND y.c NOT IN @d AND y.d = 6", "{x=[a, k, ts], y=[c, d, k]}", readsD);
            assertReads(false, "DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a FROM x LEFT JOIN y ON x.k = y.k AND y.d = 6 AND y.c NOT IN @d", "{x=[a, k, ts], y=[c, d, k]}", readsD);
            assertReads(false, "DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a FROM x JOIN y ON x.k = y.k WHERE x.b NOT IN @d AND y.d = 6", "{x=[a, b, k, ts], y=[d, k]}", readsD);
            assertReads(false, "DECLARE OVERRIDABLE @k := ALL SELECT d FROM (SELECT d, k FROM y WHERE c > 1) WHERE k NOT IN @k", "{y=[c, d, k]}", readsK);

            // OR, NOT, nested AND, and identity-constant combinations (`AND true`, `OR false`, second OVERRIDABLE flag).
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE k = 'k1' OR b IN @b", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (k = 'k1' AND b NOT IN @b) OR a > 0", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE NOT (k = 'k1' AND b NOT IN @b)", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b AND true) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (true AND b IN @b) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @flag := true SELECT ts, a FROM x WHERE (b IN @b AND @flag) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE NOT ((b NOT IN @b OR false) AND k = 'k1')", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE ((b NOT IN @b OR false) AND k = 'k1') OR a > 10", "{x=[a, b, k, ts]}", readsB);

            // CAST and constant-folded boolean operators wrapping IN @b.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(b IN @b AS BOOLEAN) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b)::BOOLEAN OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(CAST(b IN @b AS INT) AS BOOLEAN) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b) = true OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b) IS TRUE OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b) IS NOT FALSE OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE (b IN @b) = false AND k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CASE WHEN b IN @b THEN true ELSE false END OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);

            // Implicit constant conversions, temporal coercions, temporal comparison folds, and non-foldable constant
            // FunctionExpressions (such as array_build) wrapping IN @b preserve column lending.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(b IN @b AS INT) = 1.0m OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(b IN @b AS INT) = 0x01 OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE year(CASE WHEN b IN @b THEN '2024-01-01' ELSE '2023-01-01' END) = 2024 OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE '2024-01-01T00:00:00.000000Z'::TIMESTAMP = (CASE WHEN b IN @b THEN '2024-01-01' ELSE '2024-01-02' END) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ts = (CASE WHEN b IN @b THEN '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS ELSE '1970-01-01T01:00:00.000000000Z'::TIMESTAMP_NS END) AND k = 'k1'", "{x=[a, b, k, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ts = (CASE WHEN b IN @b THEN '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS ELSE '1970-01-01T01:00:00.000000000Z'::TIMESTAMP_NS END)", "{x=[a, b, ts]}", readsB);
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE array_build(1, 1, CASE WHEN b IN @b THEN 1.0 ELSE 0.0 END) = array_build(1, 1, 1.0) OR k = 'k1'", "{x=[a, b, k, ts]}", readsB);

            // Non-connective FunctionFactory.bindCall simplifications (fresh constants and returned-argument early returns)
            // preserve isInAllFolded provenance and lend folded sibling columns.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a, substring(cast(k AS STRING), 1, CASE WHEN b IN @b THEN 0 ELSE 1 END) AS s FROM x",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ts BETWEEN (CASE WHEN b IN @b THEN NULL::TIMESTAMP ELSE '1970-01-01T00:00:00Z'::TIMESTAMP END) AND '1970-01-02T00:00:00Z'::TIMESTAMP AND k = 'k1'",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(CASE WHEN b IN @b THEN '00000000-0000-0000-0000-000000000000' ELSE '11111111-1111-1111-1111-111111111111' END AS UUID) = '00000000-0000-0000-0000-000000000000'::UUID OR k = 'k1'",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            // Cross-type casts of IN ALL-folded text NULL constants preserve isInAllFolded provenance.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END AS VARCHAR) IS NULL OR k = 'k1'",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END AS STRING) IS NULL OR k = 'k1'",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x WHERE CAST(CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END AS SYMBOL) IS NULL OR k = 'k1'",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a, replace(cast(a AS VARCHAR), cast(k AS VARCHAR), CAST(CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END AS VARCHAR)) AS s FROM x",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a + (CASE WHEN b IN @b THEN NULL ELSE 1 END) AS s FROM x",
                    "{x=[a, b, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a, replace(CASE WHEN b IN @b THEN '' ELSE 'a' END, cast(k AS STRING), 'z') AS s FROM x",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a, replace(cast(a AS STRING), CASE WHEN b IN @b THEN '' ELSE '1' END, cast(k AS STRING)) AS s FROM x",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts FROM x WHERE replace('abc', CASE WHEN b IN @b THEN '' ELSE 'a' END, cast(k AS STRING)) = 'abc' OR a > 0",
                    "{x=[a, b, k, ts]}",
                    readsB
            );
            execute("CREATE TABLE x_uc (ts TIMESTAMP, k SYMBOL, a LONG, b LONG, u UUID, ch CHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x_uc VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 1, 2, '11111111-1111-1111-1111-111111111111', 'a')");
            drainWalQueue();
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x_uc WHERE u != (CASE WHEN b IN @b THEN 'not-a-uuid' ELSE '11111111-1111-1111-1111-111111111111' END) OR k = 'k1'",
                    "{x_uc=[a, b, k, ts, u]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT ts, a FROM x_uc WHERE (CASE WHEN b IN @b THEN 'ab' ELSE 'a' END) != ch OR k = 'k1'",
                    "{x_uc=[a, b, ch, k, ts]}",
                    readsB
            );

            // Outer columns projected inside a LATERAL body and folded by IN ALL / NOT IN ALL (bind-time and optimiser-time).
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.ts, o.a, l.c FROM x o CROSS JOIN LATERAL (SELECT y.c, o.b + 1 AS bp FROM y WHERE y.k = o.k) l WHERE l.bp IN @d",
                    "{x=[a, b, k, ts], y=[c, k]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.ts, o.a, l.c FROM x o CROSS JOIN LATERAL (SELECT c FROM (SELECT c, o.b + 1 AS obp FROM y) WHERE obp IN @d) l",
                    "{x=[a, b, ts], y=[c]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.ts, o.a, l.c FROM x o JOIN LATERAL (SELECT y.c, y.d, o.b + 1 AS bp FROM y WHERE y.k = o.k) l ON l.bp > 1 WHERE l.d NOT IN @d",
                    "{x=[a, b, k, ts], y=[c, d, k]}",
                    readsD
            );

            // Optimiser-time BoundExpressionRewriter folds over computed derived-table projections and LATERAL outer columns.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @k := ALL SELECT d FROM (SELECT d, k, cp FROM (SELECT d, k, c + 1 AS cp FROM y) WHERE cp > 1) WHERE k NOT IN @k",
                    "{y=[c, d, k]}",
                    readsK
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.ts, o.a, l.c FROM x o CROSS JOIN LATERAL (SELECT c FROM (SELECT c, d FROM y WHERE o.b > 1) WHERE d NOT IN @d) l",
                    "{x=[a, b, ts], y=[c, d]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.ts, o.a, l.c FROM (SELECT ts, a, b + 1 AS bp FROM x) o CROSS JOIN LATERAL (SELECT c FROM (SELECT c, d FROM y WHERE o.bp > 1) WHERE d NOT IN @d) l",
                    "{x=[a, b, ts], y=[c, d]}",
                    readsD
            );
            // Multi-use CTE and LogicalPlanCopier.cloneScan (SourceReadInlining & DecorrelationDomains.copyPrefix)
            // preserve IN ALL-folded column indexes across ScanPlan copies.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL WITH c AS (SELECT a FROM x WHERE b NOT IN @b AND k = 'k1') SELECT c1.a, c2.a AS a2 FROM c c1 JOIN c c2 ON c1.a = c2.a",
                    "{x=[a, b, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT o.ts, o.a, l.c FROM (SELECT ts, k, a FROM x WHERE b IN @b) o CROSS JOIN LATERAL (SELECT c FROM y u WHERE u.c > o.a) l",
                    "{x=[a, b, ts], y=[c]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT o.ts, o.a, l.c FROM x o JOIN y y0 ON o.k = y0.k AND o.b IN @b CROSS JOIN LATERAL (SELECT c FROM y u WHERE u.c > o.a + y0.c) l",
                    "{x=[a, b, k, ts], y=[c, k]}",
                    readsB
            );
        });
    }

    @Test
    public void testOverridableAllCorrelatedJoinsUnnestProjectionMergeTemporalAndStackedViews() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, e LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 10)");
            execute("CREATE TABLE x_arr (ts TIMESTAMP, k SYMBOL, a LONG, b LONG, arr DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x_arr VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 1, 2, ARRAY[1.0, 2.0])");
            execute("CREATE TABLE x_date (dt DATE, k SYMBOL, a LONG, b LONG)");
            execute("INSERT INTO x_date VALUES ('1970-01-01'::DATE, 'k1', 1, 2), ('1970-01-02'::DATE, 'k2', 3, 4)");
            drainWalQueue();

            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v"};
            final String[] readsK = {"SELECT * FROM v", "DECLARE @k := ('k1',) SELECT * FROM v"};
            final String[] readsKOther = {"SELECT * FROM v", "DECLARE @k := ('other',) SELECT * FROM v"};

            // D1: Outer-scope IN ALL column referenced inside a correlated join (exercises JoinOrdering,
            // BoundExpressionRewriter.extractForeignInAllColumn, and FilterPushdown.pushSingleSourceJoinFilter
            // with findJoinColumnSource instead of joinColumnSource).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT o.a, l.c
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT y.c
                                FROM y JOIN z ON y.k = z.k
                                WHERE y.c > 0 AND (o.b IN @b OR y.d > 0)
                            ) l""",
                    "{x=[a, b], y=[c, d, k], z=[k]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT o.a, l.c
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT y.c
                                FROM y JOIN z ON y.k = z.k
                                WHERE o.b IN @b AND y.c > 0
                                UNION ALL
                                SELECT y.c
                                FROM y JOIN z ON y.k = z.k
                                WHERE o.b IN @b AND z.e > 0
                            ) l""",
                    "{x=[a, b], y=[c, k], z=[e, k]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT o.a, l.cnt
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT count() AS cnt
                                FROM y JOIN z ON y.k = z.k
                                WHERE y.c > 0 AND (o.b IN @b OR z.e > 0)
                                GROUP BY y.k
                            ) l""",
                    "{x=[a, b], y=[c, k], z=[e, k]}",
                    readsB
            );

            // D2: FilterPushdown pushing a conjunct carrying a foreign IN ALL column owned by an UNNEST JoinInput
            // (getInput() == null) routes the UNNEST column into residual instead of crashing with AssertionError/NPE.
            final String[] readsVals = {"SELECT * FROM v", "DECLARE @vals := (1.0,) SELECT * FROM v"};
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @vals := ALL
                            SELECT a, val
                            FROM (
                                SELECT t.a, t.b, u.val
                                FROM x_arr t, UNNEST(t.arr) AS u(val)
                            )
                            WHERE a > 0 AND (val IN @vals OR a > 1)""",
                    "{x_arr=[a, arr]}",
                    readsVals
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @vals := ALL
                            WITH u AS (
                                SELECT t.a, u.val
                                FROM x_arr t, UNNEST(t.arr) AS u(val)
                            )
                            SELECT a FROM u WHERE a > 0 AND (val IN @vals OR a > 1)""",
                    "{x_arr=[a, arr]}",
                    readsVals
            );

            // D3: ProjectionMerge.mergeComputingProject (invoked by LateralBodySimplification on nested
            // derived tables in LATERAL bodies) preserves foldedSubqueries and remaps inAllFoldedColumns
            // when replacing an outer ColumnExpression with an inner computed expression.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT o.a, l.flag
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT (f AND (d IN @d OR a > 0)) AS flag
                                FROM (SELECT (c + 1 > 0) AS f, c AS a, d FROM y WHERE y.k = o.k)
                            ) l""",
                    "{x=[a, k], y=[c, d, k]}",
                    readsD
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT o.a, l.flag
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT (f AND (d2 IN @d OR a > 0)) AS flag
                                FROM (SELECT (c + 1 > 0) AS f, c AS a, d + 1 AS d2 FROM y WHERE y.k = o.k)
                            ) l""",
                    "{x=[a, k], y=[c, d, k]}",
                    "SELECT * FROM v",
                    "DECLARE @d := (7,) SELECT * FROM v"
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT o.a, l.flag
                            FROM x o
                            CROSS JOIN LATERAL (
                                SELECT (f AND (k IN (SELECT z.k FROM z WHERE z.e > 0) OR d IN @d)) AS flag
                                FROM (SELECT (c + 1 > 0) AS f, d, k FROM y WHERE y.k = o.k)
                            ) l""",
                    "{x=[a, k], y=[c, d, k], z=[e, k]}",
                    readsD
            );

            // D4: TemporalLiteralBinder.attachIntervalSearch preserves inAllFoldedColumns on TIMESTAMP and DATE
            // interval-text IN predicates (both single-element and multi-element interval syntax).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x
                            WHERE ts IN (CASE WHEN k IN @k THEN '1970-01-01' ELSE '1970-01-02' END)""",
                    "{x=[a, k, ts]}",
                    readsK
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x
                            WHERE ts IN ('1970-01-01T00', CASE WHEN k IN @k THEN '1970-01-01;1h' ELSE '1970-01-02;1h' END)""",
                    "{x=[a, k, ts]}",
                    readsK
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x_date
                            WHERE dt IN (CASE WHEN k IN @k THEN '1970-01-01' ELSE '1970-01-02' END)""",
                    "{x_date=[a, dt, k]}",
                    readsK
            );

            // D5: TemporalLiteralBinder.canonicalizeTemporalMembers preserves inAllFoldedColumns for unmatchable
            // cross-precision members both when all members drop (FOLD_FALSE) and on partial drops (FOLD_NONE).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x
                            WHERE ts IN (CASE WHEN k IN @k THEN '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS ELSE '1970-01-01T00:00:00.000000000Z'::TIMESTAMP_NS END)
                              AND b = 2""",
                    "{x=[a, b, k, ts]}",
                    readsKOther
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x
                            WHERE ts IN ('1970-01-01T00:00:00.000000002Z', CASE WHEN k IN @k THEN '1970-01-01T00:00:00.000000001Z' ELSE '1970-01-01T00:00:00.000000Z' END)
                              AND b = 2""",
                    "{x=[a, b, k, ts]}",
                    readsKOther
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM x
                            WHERE ts IN ('1970-01-01T00:00:00.000000Z', CASE WHEN k IN @k THEN '1970-01-01T00:00:00.000000001Z' ELSE '1970-01-01T01:00:00.000000Z' END)""",
                    "{x=[a, k, ts]}",
                    readsKOther
            );

            // D6: BoundExpressionRewriter.harvestAndMarkInAllColumns transitively expands inAllFoldedColumns
            // through unselected inner outputs referenced by outer IN ALL predicates (HAVING, LIMIT, WINDOW),
            // while still clearing truly dead unselected outputs.
            final String[] readsStacked = {"SELECT * FROM v", "DECLARE @k := ('other',), @f := (2,) SELECT * FROM v"};
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL, OVERRIDABLE @f := ALL
                            SELECT a FROM (
                                SELECT a, CASE WHEN k IN @k THEN 1 ELSE b END AS flag FROM x
                            )
                            GROUP BY a
                            HAVING max(flag) IN @f""",
                    "{x=[a, b, k]}",
                    readsStacked
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL, OVERRIDABLE @f := ALL
                            SELECT a FROM (
                                SELECT a, CASE WHEN k IN @k THEN 1 ELSE b END AS flag FROM x LIMIT 10
                            )
                            WHERE flag IN @f""",
                    "{x=[a, b, k]}",
                    readsStacked
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL, OVERRIDABLE @f := ALL
                            SELECT a FROM (
                                SELECT a, sum(CASE WHEN k IN @k THEN 1 ELSE b END) OVER (PARTITION BY a ORDER BY ts) AS w FROM x
                            )
                            WHERE w IN @f""",
                    "{x=[a, b, k, ts]}",
                    readsStacked
            );
            // Stacked IN ALL referencing an outer-scope column inside a correlated LATERAL HAVING
            // (exercises preserving unmatched outer-scope ids discovered during markInAllReads).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @f := ALL
                            SELECT o.a, l.cnt FROM x o
                            CROSS JOIN LATERAL (
                                SELECT count() AS cnt FROM y
                                WHERE y.k = o.k
                                GROUP BY y.c
                                HAVING max(CASE WHEN o.b IN @b THEN 1 ELSE y.d END) IN @f
                            ) l""",
                    "{x=[a, b, k], y=[c, d, k]}",
                    "SELECT * FROM v",
                    "DECLARE @b := (99,), @f := (6,) SELECT * FROM v"
            );
            // Negative control for D6: truly dead unselected inner output must still NOT lend b.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM (
                                SELECT a, CASE WHEN k IN @k THEN 1 ELSE b END AS dead FROM x
                            )""",
                    "{x=[a]}",
                    "SELECT * FROM v",
                    "DECLARE @k := ('other',) SELECT * FROM v"
            );
        });
    }

    @Test
    public void testOverridableAllJoinForwardReferencesInView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, e LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 10)");
            drainWalQueue();
            // View definitions must reject forward and cyclic join references even inside IN @v (defaulting to ALL),
            // so overriding @v at read time cannot fail with a join-order error.
            final String[] rejectedViewQueries = {
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a RIGHT JOIN y b ON a.k = b.k AND c.e IN @v JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a FULL JOIN y b ON a.k = b.k AND c.e IN @v JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a ASOF JOIN y b ON a.k = b.k AND c.e IN @v JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a LT JOIN y b ON a.k = b.k AND c.e IN @v JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a SPLICE JOIN y b ON a.k = b.k AND c.e IN @v JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a JOIN y b ON a.k = b.k AND c.e IN @v RIGHT JOIN z c ON a.k = c.k",
                    "DECLARE OVERRIDABLE @v := ALL SELECT a.a, b.c, c.e FROM x a LEFT JOIN y b ON a.k = b.k AND c.e IN @v LEFT JOIN z c ON b.k = c.k"
            };
            for (String query : rejectedViewQueries) {
                assertQuery("CREATE VIEW v_bad_fwd AS (" + query + ")")
                        .noLeakCheck()
                        .failsWith("join condition references a table joined later [column=c.e]");
            }
        });
    }

    @Test
    public void testOverridableAllWithFoldedScalarSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, e LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 10)");
            drainWalQueue();
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (99,) SELECT * FROM v"};
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            // Folded scalar subquery alongside IN ALL in a JOIN WHERE clause lends both the subquery's table/column
            // and the folded sibling column.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT x.k FROM x JOIN y ON x.k = y.k WHERE y.d IN @d OR x.a < (SELECT max(u.e) FROM z u)",
                    "{x=[a, k], y=[d, k], z=[e]}",
                    readsD
            );
            // Joined derived table with NOT IN @d + scalar subquery + outer WHERE lends all folded columns and subquery.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT k FROM (
                                SELECT x.k, x.b, y.c
                                FROM x JOIN y ON x.k = y.k
                                WHERE y.d NOT IN @d AND x.a < (SELECT max(u.e) FROM z u)
                            )
                            WHERE b + c > 0""",
                    "{x=[a, b, k], y=[c, d, k], z=[e]}",
                    readsD
            );
            // Merged derived tables with scalar subquery + NOT IN @b + outer WHERE.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT a FROM (
                                SELECT a, k FROM x WHERE b NOT IN @b AND a < (SELECT max(u.e) FROM z u)
                            )
                            WHERE k = 'k1'""",
                    "{x=[a, b, k], z=[e]}",
                    readsB
            );
            // LATERAL body folding an outer column alongside NOT IN @d lends the outer column and drops dead branches.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.c FROM y WHERE y.c = o.b AND y.d NOT IN @d) l",
                    "{x=[a, b], y=[c, d]}",
                    readsD
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @d := ALL SELECT o.a FROM x o CROSS JOIN LATERAL (SELECT y.c FROM y WHERE y.c = o.b AND y.d NOT IN @d AND false) l",
                    "{x=[a], y=[]}",
                    readsD
            );
        });
    }

    @Test
    public void testOverridableAllReviewRegressionCoverage() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, c LONG, d LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('1970-01-01T00:00:00.000000Z', 'k1', 1, 6)");
            drainWalQueue();
            final String[] readsB = {"SELECT * FROM v", "DECLARE @b := (2,) SELECT * FROM v"};
            final String[] readsD = {"SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v"};
            final String[] readsK = {"SELECT * FROM v", "DECLARE @k := ('k1',) SELECT * FROM v"};

            // B1: dead direct IN ALL branches and dead-join hoisting must not lend unauthorized columns.
            assertReads(false, "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE true OR b IN @b", "{x=[a]}", readsB);
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @out := 0L SELECT a, @out AS val FROM x WHERE true OR b IN @b",
                    "DECLARE @out := b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @d := ALL
                            SELECT x.k FROM x
                            JOIN y ON x.k = y.k AND false
                            WHERE y.d IN @d OR x.b > 0""",
                    "{x=[k], y=[k]}",
                    readsD
            );
            assertOverrideDenied(
                    """
                            DECLARE OVERRIDABLE @d := ALL, OVERRIDABLE @out := 0L
                            SELECT x.k, @out AS val FROM x
                            JOIN y ON x.k = y.k AND false
                            WHERE y.d IN @d OR x.b > 0""",
                    "DECLARE @out := x.b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );

            // B2: unselected derived-table, CTE, and narrowed nested view projections must not lend folded columns.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM (
                                SELECT a, CASE WHEN k IN @k THEN 1L ELSE b END AS unused FROM x
                            )""",
                    "{x=[a]}",
                    readsK
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            WITH c AS (SELECT a, CASE WHEN k IN @k THEN 1L ELSE b END AS unused FROM x)
                            SELECT a FROM c""",
                    "{x=[a]}",
                    readsK
            );
            execute("""
                    CREATE VIEW v_b2_inner AS (
                        DECLARE OVERRIDABLE @k := ALL
                        SELECT a, CASE WHEN k IN @k THEN 1L ELSE b END AS unused FROM x
                    )""");
            execute("CREATE VIEW v_b2_outer AS (SELECT a FROM v_b2_inner)");
            drainWalAndViewQueues();
            TestUtils.assertEquals("{v_b2_inner=[], x=[a]}", dependenciesOf("v_b2_outer"));

            // D1: SubString (STRING & VARCHAR, str-NULL & start-NULL) with plain len == 0 must not lend dead args.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END, 1, 0) IS NULL OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(cast(k AS STRING), CASE WHEN b IN @b THEN NULL::INT ELSE 1 END, 0) IS NULL OR a > 0",
                    "{x=[a]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END, 1, 0) IS NULL OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(cast(k AS VARCHAR), CASE WHEN b IN @b THEN NULL::INT ELSE 1 END, 0) IS NULL OR a > 0",
                    "{x=[a]}",
                    readsB
            );

            // D1: ReplaceStr & ReplaceVarchar with plain arg1 == '' must lend live arg0 while not lending dead arg2.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END, '', cast(k AS STRING)) AS s FROM x",
                    "{x=[a, b]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace(cast(k AS STRING), '', CASE WHEN b IN @b THEN NULL::STRING ELSE 'x' END) IS NULL OR a > 0",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace(CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END, ''::VARCHAR, cast(k AS VARCHAR)) AS s FROM x",
                    "{x=[a, b]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace(cast(k AS VARCHAR), ''::VARCHAR, CASE WHEN b IN @b THEN NULL::VARCHAR ELSE 'x'::VARCHAR END) IS NULL OR a > 0",
                    "{x=[a, k]}",
                    readsB
            );

            // D1: Switch with untyped all-NULL branches must not mark the NULL constant inAllFolded or lend dead siblings.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (CASE (b IN @b) WHEN true THEN NULL ELSE NULL END) IS NULL OR k = 'k1'",
                    "{x=[a]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (CASE (k = 'k1') WHEN (1 IN @b) THEN NULL ELSE NULL END) IS NULL OR b > 0",
                    "{x=[a]}",
                    readsB
            );

            // D1: Temporal canonicalization folds caused by a plain RHS literal must not lend LHS IN ALL or dead sibling;
            // folds caused by an IN ALL-folded RHS literal must still lend the folded sibling.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (CASE WHEN b IN @b THEN ts ELSE ts END) IN '2024-01-06#workday' AND k = 'k1'",
                    "{x=[a]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE (CASE WHEN b IN @b THEN ts ELSE ts END) = '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS AND k = 'k1'",
                    "{x=[a]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ts IN (CASE WHEN 1 IN @b THEN '2024-01-06#workday' ELSE '1970-01-01' END) AND k = 'k1'",
                    "{x=[a, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE ts = (CASE WHEN 1 IN @b THEN '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS ELSE '1970-01-01T00:00:00.000000Z'::TIMESTAMP_NS END) AND k = 'k1'",
                    "{x=[a, k, ts]}",
                    readsB
            );

            // D2: RIGHT JOIN and FULL JOIN with plain FALSE / toggle must still lend left-side folded columns.
            final String[] toggleReads = {
                    "SELECT * FROM v",
                    "DECLARE @b := (2,) SELECT * FROM v",
                    "DECLARE @b := (2,), @mode := 'detail' SELECT * FROM v"
            };
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT x.k FROM x
                            RIGHT JOIN y ON x.k = y.k
                            WHERE (x.b IN @b OR x.a > 0) AND @mode = 'detail'""",
                    "{x=[a, b, k], y=[k]}",
                    toggleReads
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT x.k FROM x
                            FULL JOIN y ON x.k = y.k
                            WHERE (x.b IN @b OR x.a > 0) AND @mode = 'detail'""",
                    "{x=[a, b, k], y=[k]}",
                    toggleReads
            );

            // D3: WindowCallMerge must not drop inAllFoldedColumns when two window calls fold to identical shapes,
            // while an unselected duplicate window call is still dropped by ColumnPruning without over-lending.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT ts,
                                   sum(1) OVER (ORDER BY ts) AS w1,
                                   sum(CASE WHEN b IN @b OR k = 'k1' THEN 1 ELSE 2 END) OVER (ORDER BY ts) AS w2
                            FROM x""",
                    "{x=[b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT ts,
                                   row_number() OVER (PARTITION BY 1 ORDER BY ts) AS r1,
                                   row_number() OVER (PARTITION BY CASE WHEN b IN @b OR k = 'k1' THEN 1 ELSE 2 END ORDER BY ts) AS r2
                            FROM x""",
                    "{x=[b, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT ts, w1 FROM (
                                SELECT ts,
                                       sum(1) OVER (ORDER BY ts) AS w1,
                                       sum(CASE WHEN b IN @b OR k = 'k1' THEN 1 ELSE 2 END) OVER (ORDER BY ts) AS w2
                                FROM x
                            )""",
                    "{x=[ts]}",
                    readsB
            );

            // D4: FilterPushdown pushing a single-source conjunct carrying cross-input inAllFoldedColumns into a
            // WHERE false / toggle join input must preserve the other input's folded columns.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT k, c FROM (
                                SELECT x.k, x.a, x.b, y.c
                                FROM x
                                JOIN (SELECT k, c FROM y WHERE @mode = 'detail') y ON x.k = y.k
                            )
                            WHERE CAST((c > 0 AND (b IN @b OR a > 0)) AS BOOLEAN)""",
                    "{x=[a, b, k], y=[c, k]}",
                    toggleReads
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT k FROM (
                                SELECT x.k, x.a, x.b, y.c
                                FROM x
                                JOIN (SELECT k, c FROM y WHERE false) y ON x.k = y.k
                            )
                            WHERE CAST((c > 0 AND (b IN @b OR a > 0)) AS BOOLEAN)""",
                    "{x=[a, b, k], y=[k]}",
                    readsB
            );

            // D1: FilterPushdown below Aggregate, Window, Fill, and ComputedProjection must keep non-pushable
            // inAllFoldedColumns above the operator when the child has a FilterPlan(FALSE).
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT k FROM (
                                SELECT k, sum(a) AS s
                                FROM (SELECT k, a FROM x WHERE false)
                                GROUP BY k
                            )
                            WHERE CAST((k = 'k1' AND (s IN @b)) AS BOOLEAN)""",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT k FROM (
                                SELECT k, sum(a) OVER (PARTITION BY k) AS w
                                FROM (SELECT k, a FROM x WHERE false)
                            )
                            WHERE CAST((k = 'k1' AND (w IN @b)) AS BOOLEAN)""",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT k FROM (
                                SELECT ts, k, sum(a) AS s
                                FROM (SELECT ts, k, a FROM x WHERE false)
                                SAMPLE BY 1h FILL(NULL)
                            )
                            WHERE CAST((k = 'k1' AND (s IN @b)) AS BOOLEAN)""",
                    "{x=[a, k, ts]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT k FROM (
                                SELECT k, a + 1 AS d
                                FROM x
                                WHERE false
                            )
                            WHERE CAST((k = 'k1' AND (d IN @b)) AS BOOLEAN)""",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM (
                                SELECT a, k, b + 1 AS d
                                FROM x
                                WHERE false
                            )
                            WHERE CAST((k = 'k1' AND (k IN @k OR d > 0)) AS BOOLEAN)""",
                    "{x=[a, b, k]}",
                    "SELECT * FROM v",
                    "DECLARE @k := ('other',) SELECT * FROM v"
            );
            // Negative control: pushable-only IN ALL column over WHERE false stays dead and is not over-lent.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @k := ALL
                            SELECT a FROM (
                                SELECT a, k, b + 1 AS d
                                FROM x
                                WHERE false
                            )
                            WHERE k IN @k""",
                    "{x=[a]}",
                    "SELECT * FROM v",
                    "DECLARE @k := ('other',) SELECT * FROM v"
            );

            // D2: FilterPushdown pushing a single-source conjunct into a join input when the foreign column's owning
            // join input itself has a FilterPlan(FALSE) must preserve the foreign folded column above the join.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT k, c FROM (
                                SELECT x.k, x.a, x.b, y.c
                                FROM (SELECT k, a, b FROM x WHERE @mode = 'detail') x
                                LEFT JOIN y ON x.k = y.k
                            )
                            WHERE CAST((c > 0 AND (b IN @b OR a > 0)) AS BOOLEAN)""",
                    "{x=[a, b, k], y=[c, k]}",
                    toggleReads
            );
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL, OVERRIDABLE @mode := 'summary'
                            SELECT k, c FROM (
                                SELECT x.k, x.a, x.b, y.c
                                FROM (SELECT k, a, b FROM x WHERE @mode = 'detail') x
                                JOIN y ON x.k = y.k
                            )
                            WHERE CAST((c > 0 AND (b IN @b OR a > 0)) AS BOOLEAN)""",
                    "{x=[a, b, k], y=[c, k]}",
                    toggleReads
            );

            // D5: TemporalLiteralBinder empty-interval tick member that is isInAllFolded beside a plain unmatchable
            // sub-precision member must still mark FOLD_FALSE as inAllFolded and lend enclosing AND/NOT-OR siblings.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT a FROM x
                            WHERE ts IN (
                                '2024-01-01T00:00:00.0000001Z',
                                CASE WHEN 1 IN @b THEN '2024-01-01#weekend' ELSE '2024-01-01T00:00:00.000000Z' END
                            ) AND k = 'k1'""",
                    "{x=[a, k, ts]}",
                    readsB
            );

            // D6: TemporalLiteralBinder.dropMembers must retain a dropped isInAllFolded sub-precision member even
            // when it carries no inAllFoldedColumns, so constant-folded IN predicates still mark FALSE as inAllFolded
            // and lend enclosing AND siblings.
            assertReads(
                    false,
                    """
                            DECLARE OVERRIDABLE @b := ALL
                            SELECT a FROM x
                            WHERE '2024-01-02T00:00:00.000000Z'::TIMESTAMP IN (
                                '2024-01-01T00:00:00.000000Z',
                                CASE WHEN 1 IN @b THEN '2024-01-01T00:00:00.0000001Z' ELSE '2024-01-02T00:00:00.000000Z' END
                            ) AND k = 'k1'""",
                    "{x=[a, k]}",
                    readsB
            );

            // D7: SubStringFunctionFactory (STRING & VARCHAR) plain len == 0 short-circuit with an isInAllFolded
            // non-NULL strArg or startArg preserves isInAllFolded for enclosing predicates without lending dead args.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(CASE WHEN 1 IN @b THEN 'x' ELSE NULL::STRING END, 1, 0) = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring('x', CASE WHEN 1 IN @b THEN 1 ELSE NULL::INT END, 0) = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring(CASE WHEN 1 IN @b THEN 'x'::VARCHAR ELSE NULL::VARCHAR END, 1, 0) = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE substring('x'::VARCHAR, CASE WHEN 1 IN @b THEN 1 ELSE NULL::INT END, 0) = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, substring(CASE WHEN b IN @b THEN 'x' ELSE 'y' END, 1, 0) AS s FROM x",
                    "{x=[a]}",
                    readsB
            );

            // D8: ReplaceStr & ReplaceVarchar plain empty-arg0 / empty-arg1 short-circuits with an isInAllFolded
            // non-NULL other arg preserve isInAllFolded for enclosing predicates without lending dead args.
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('', CASE WHEN 1 IN @b THEN 'a' ELSE NULL::STRING END, 'x') = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('', 'a', CASE WHEN 1 IN @b THEN 'x' ELSE NULL::STRING END) = '' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('abc', '', CASE WHEN 1 IN @b THEN 'x' ELSE NULL::STRING END) = 'abc' OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a FROM x WHERE replace('abc'::VARCHAR, ''::VARCHAR, CASE WHEN 1 IN @b THEN 'x'::VARCHAR ELSE NULL::VARCHAR END) = 'abc'::VARCHAR OR k = 'k1'",
                    "{x=[a, k]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('', CASE WHEN b IN @b THEN 'a' ELSE 'c' END, cast(k AS STRING)) AS s FROM x",
                    "{x=[a]}",
                    readsB
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE @b := ALL SELECT a, replace('abc'::VARCHAR, ''::VARCHAR, CASE WHEN b IN @b THEN 'x'::VARCHAR ELSE cast(k AS VARCHAR) END) AS s FROM x",
                    "{x=[a]}",
                    readsB
            );
        });
    }

    @Test
    public void testOverridableAllJoinConditionLendsItsColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The optimiser folds a join condition whose list defaults to ALL as it folds a filter, and a read that
            // sets a list joins on the column, as the view does by default when it declares a list. So the view lends
            // the column to every read either way.
            final String[] reads = {"SELECT * FROM v", "DECLARE @d := (6,) SELECT * FROM v", "DECLARE @d := ALL SELECT * FROM v"};
            final String[][] joins = {
                    // the join and the columns its plan scans with a list for @d
                    {"SELECT x.ts, x.a, y.c FROM x LEFT JOIN y ON x.k = y.k AND y.d IN @d", "{x=[a, k, ts], y=[c, d, k]}"},
                    {"SELECT x.ts, x.a, y.c FROM x JOIN y ON x.k = y.k AND y.d IN @d", "{x=[a, k, ts], y=[c, d, k]}"},
                    // ALL makes it the cross join a list makes a filter of
                    {"SELECT x.ts, x.a, y.c FROM x JOIN y ON y.d IN @d", "{x=[a, ts], y=[c, d]}"},
                    {
                            "SELECT x.ts, x.a, sum(y.c) s FROM x WINDOW JOIN y ON x.k = y.k AND y.d IN @d RANGE BETWEEN 2 HOURS PRECEDING AND 2 HOURS FOLLOWING",
                            "{x=[a, k, ts], y=[c, d, k, ts]}"
                    }
            };
            for (String[] join : joins) {
                assertReads("DECLARE OVERRIDABLE @d := (6, 8) " + join[0], join[1], reads);
                assertReads(false, "DECLARE OVERRIDABLE @d := ALL " + join[0], join[1], reads);
            }
            // An ASOF join takes no condition but its keys, so a read that sets a list fails. The view statements
            // refuse a view whose ALL default stands in such a condition, as they refuse one that declares a list.
            assertDependencies("SELECT x.ts, x.a, y.c FROM x ASOF JOIN y ON x.k = y.k", "{x=[a, k, ts], y=[c, k, ts]}");
            assertExceptionNoLeakCheck(
                    "CREATE VIEW v AS (DECLARE OVERRIDABLE @d := (6, 8) SELECT x.ts, x.a, y.c FROM x ASOF JOIN y ON x.k = y.k AND y.d IN @d)",
                    113,
                    "unsupported ASOF join expression"
            );
            // the position is that of the IN
            assertExceptionNoLeakCheck(
                    "CREATE VIEW v AS (DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a, y.c FROM x ASOF JOIN y ON x.k = y.k AND y.d IN @d)",
                    110,
                    "unsupported ASOF join expression"
            );
            assertExceptionNoLeakCheck(
                    "CREATE VIEW v AS (DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a, y.c FROM x LT JOIN y ON x.k = y.k AND y.d IN @d)",
                    108,
                    "unsupported LT join expression"
            );
            assertExceptionNoLeakCheck(
                    "CREATE VIEW v AS (DECLARE OVERRIDABLE @d := ALL SELECT x.ts, x.a, y.c FROM x SPLICE JOIN y ON x.k = y.k AND y.d IN @d)",
                    112,
                    "unsupported SPLICE join expression"
            );
            Assert.assertNull(engine.getTableTokenIfExists("v"));
        });
    }

    @Test
    public void testOverridableAllOverViewDoesNotEscalatePrivileges() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // v1 exposes an OVERRIDABLE variable and lends only [a, k], not b.
            execute("CREATE VIEW v1 AS (DECLARE OVERRIDABLE @v := 0 SELECT k, a, @v AS v FROM x)");
            drainWalAndViewQueues();
            assertDependencies("SELECT * FROM v1", "{v1=[], x=[a, k]}");

            // A principal denied SELECT on x(b) cannot create or alter a wrapper view over v1 that folds b via IN ALL.
            try (SqlExecutionContext noB = new SqlExecutionContextImpl(engine, 1).with(
                    new ColumnDenyingSecurityContext("x", "b"),
                    bindVariableService,
                    null,
                    -1,
                    null
            )) {
                TestUtils.assertContains(
                        denialOf("CREATE VIEW v2 AS (DECLARE OVERRIDABLE @v := (b IN ALL) SELECT * FROM v1)", noB),
                        "permission denied [table=x, column=b]"
                );
                Assert.assertNull(engine.getTableTokenIfExists("v2"));

                TestUtils.assertContains(
                        denialOf("CREATE VIEW v2 AS (DECLARE OVERRIDABLE @v := (CASE WHEN b IN ALL THEN 1 ELSE 0 END) SELECT * FROM v1)", noB),
                        "permission denied [table=x, column=b]"
                );
                Assert.assertNull(engine.getTableTokenIfExists("v2"));
                TestUtils.assertContains(
                        denialOf("CREATE VIEW v2 AS (DECLARE OVERRIDABLE @d := ALL, OVERRIDABLE @v := b SELECT o.a, l.c FROM v1 o CROSS JOIN LATERAL (SELECT y.c, o.v AS lv FROM y WHERE y.k = o.k) l WHERE l.lv IN @d)", noB),
                        "permission denied [table=x, column=b]"
                );
                Assert.assertNull(engine.getTableTokenIfExists("v2"));
                TestUtils.assertContains(
                        denialOf("CREATE VIEW v2 AS (DECLARE OVERRIDABLE @d := ALL, OVERRIDABLE @v := b SELECT o.a, l.c FROM v1 o JOIN LATERAL (SELECT y.c, y.d, o.v AS lv FROM y WHERE y.k = o.k) l ON l.lv > 1 WHERE l.d NOT IN @d)", noB),
                        "permission denied [table=x, column=b]"
                );
                Assert.assertNull(engine.getTableTokenIfExists("v2"));

                execute("CREATE VIEW v2 AS (SELECT * FROM v1)", noB);
                drainWalAndViewQueues();
                TestUtils.assertContains(
                        denialOf("ALTER VIEW v2 AS (DECLARE OVERRIDABLE @v := (b IN ALL) SELECT * FROM v1)", noB),
                        "permission denied [table=x, column=b]"
                );
                TestUtils.assertContains(
                        denialOf("CREATE OR REPLACE VIEW v2 AS (DECLARE OVERRIDABLE @v := (b IN ALL) SELECT * FROM v1)", noB),
                        "permission denied [table=x, column=b]"
                );

                // A legitimate wrapper view that filters only columns v1 already lends succeeds and lends them.
                execute("CREATE VIEW v_ok AS (DECLARE OVERRIDABLE @ks := ALL SELECT a FROM v1 WHERE k IN @ks)", noB);
                drainWalAndViewQueues();
                TestUtils.assertEquals("{v1=[], x=[a, k]}", dependenciesOf("v_ok"));
                try (SqlExecutionContext reader = denyBaseTableSelectContext()) {
                    assertQuery("DECLARE @ks := ('k1',) SELECT * FROM v_ok")
                            .withContext(reader)
                            .noLeakCheck()
                            .returns("""
                                    a
                                    1
                                    3
                                    """);
                }
            }
        });
    }

    @Test
    public void testOverridableVariableInOrderedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String viewSql = "DECLARE OVERRIDABLE @c := a SELECT k, avg(@c) av FROM (SELECT * FROM x ORDER BY ts DESC)";
            assertDependencies(viewSql, "{x=[a, k]}");
            assertOverrideDenied(viewSql, "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testOverridableVariableOfInnerWildcardViewReadsNoColumnThroughOuterView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_wildcard_set AS (DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM x)");
            execute("CREATE VIEW v AS (SELECT c FROM v_wildcard_set)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[*]}", dependenciesOf("v_wildcard_set"));
            Assert.assertEquals("{v_wildcard_set=[], x=[]}", dependenciesOf("v"));
            // a principal with SELECT on v alone
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_wildcard_set")) {
                assertQuery("DECLARE @c := b SELECT c FROM v_wildcard_set")
                        .withContext(context)
                        .noLeakCheck()
                        .failsWith("permission denied [view=v_wildcard_set]");
                assertQuery("DECLARE @c := b SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .failsWith("permission denied [table=x, columns=b]");
                assertQuery("SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("c\n0\n0\n");
            }
        });
    }

    @Test
    public void testOverridableVariableReadsColumnOnlyASubQueryReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The sub-query of the filter reads b through the view, so the view lends b, which a read of the view with
            // @m at 1, which skips the sub-query, does not scan. A read that sets @m runs the sub-query, and a read
            // that sets @c reads b as it reads any other column the view reads, such as a column only a filter reads.
            final String viewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 1
                    SELECT k, @c AS v FROM x WHERE @m = 1 OR a < (SELECT max(u.b) FROM x u)
                    """;
            assertReads(false, viewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 0 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            // Normal queries over the view still fold the constant-true predicate and skip the Filter node.
            execute("CREATE VIEW v AS (" + viewSql + ")");
            drainWalAndViewQueues();
            try {
                assertQuery("SELECT * FROM v")
                        .noLeakCheck()
                        .expectSize()
                        .withPlan("""
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                                """)
                        .returns("""
                                k\tv
                                k1\t1
                                k1\t3
                                """);
            } finally {
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            // a column the view does not read is the reader's own
            assertOverrideDenied(viewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // Constant-false AND and constant-true CASE keep their surviving sub-queries in the view plan so an
            // override that enables the branch reads through the view.
            final String andViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 0
                    SELECT k, @c AS v FROM x WHERE @m = 1 AND a < (SELECT max(u.b) FROM x u)
                    """;
            assertReads(false, andViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(andViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // CASE simplifying to an identity ColumnExpression (same output name) keeps its folded sub-query
            // across ProjectionMerge so the view still lends x.b.
            final String caseViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 1
                    SELECT k, CASE WHEN @m = 1 THEN flag ELSE a < (SELECT max(u.b) FROM x u) END flag
                    FROM (SELECT k, a, @c > 0 flag FROM x)
                    """;
            assertReads(false, caseViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 0 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(caseViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // Non-deterministic sub-query folded under CASE stays paranoia-clean during CREATE VIEW and lends its columns.
            final String nonDetCaseViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 1
                    SELECT k, CASE WHEN @m = 1 THEN (@c > 0) ELSE a < (SELECT max(u.b) + rnd_int(0, 1, 0) FROM x u) END v FROM x
                    """;
            assertReads(false, nonDetCaseViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 0 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(nonDetCaseViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // Constant-true OR merged with another filter conjunct preserves folded sub-queries across FilterPushdown.
            final String mergedFilterViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 1
                    SELECT k, @c AS v FROM (
                        SELECT k, a, b, ts FROM x WHERE @m = 1 OR a < (SELECT max(u.b) FROM x u)
                    ) WHERE k = 'k1'
                    """;
            assertReads(false, mergedFilterViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 0 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(mergedFilterViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // A conjunct that folds to true leaves its sub-query with the conjuncts around it.
            final String longViewSql = "DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 0 SELECT k, @c AS v FROM x WHERE "
                    + "a != 1001 AND a != 1004 AND (@m = 0 OR a < (SELECT max(u.b) FROM x u)) AND a != 1002 AND a != 1003";
            assertReads(false, longViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(longViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");
            // So does one that leaves a single conjunct beside the interval of the scan.
            for (String alone : new String[]{"a != 1001", "a <= (SELECT max(u.a) FROM x u)", "(a != 1001 OR a != 1002)"}) {
                assertReads(false, "DECLARE OVERRIDABLE @m := 0 SELECT k, a FROM x WHERE ts > '1970-01-01' AND " + alone
                        + " AND (@m = 0 OR a < (SELECT max(u.b) FROM x u))", "{x=[a, b, k, ts]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v");
            }

            // Outer constant-false WHERE merged with an inner sub-query filter keeps the inner sub-query dependency
            // (exercises right-hand false conjunction folding in BoundExpressionRewriter).
            final String outerFalseMergedViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := 0
                    SELECT k, @c AS v FROM (
                        SELECT k, a, b, ts FROM x WHERE a < (SELECT max(u.b) FROM x u)
                    ) WHERE @m = 1
                    """;
            assertReads(false, outerFalseMergedViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(outerFalseMergedViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // COALESCE returning an existing argument directly preserves dropped sub-query arguments.
            final String coalesceViewSql = """
                    DECLARE OVERRIDABLE @c := a, OVERRIDABLE @m := true
                    SELECT k, coalesce(@m, a < (SELECT max(u.b) FROM x u)) v, @c AS val FROM x
                    """;
            assertReads(false, coalesceViewSql, "{x=[a, b, k]}", "SELECT * FROM v", "DECLARE @m := null SELECT * FROM v", "DECLARE @c := b SELECT * FROM v");
            assertOverrideDenied(coalesceViewSql, "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // JOIN constant filters (false and folded-true) preserve folded sub-queries across combineConstantFilter().
            final String joinFalseFilterViewSql = """
                    DECLARE OVERRIDABLE @c := x.a, OVERRIDABLE @m := 0
                    SELECT x.k, @c AS v, y.c FROM x JOIN y ON (k) WHERE @m = 1 AND x.a < (SELECT max(u.b) FROM x u)
                    """;
            assertReads(false, joinFalseFilterViewSql, "{x=[a, b, k], y=[c, k]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v", "DECLARE @c := x.b SELECT * FROM v");
            assertOverrideDenied(joinFalseFilterViewSql, "DECLARE @c := x.ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            final String joinTrueFilterViewSql = """
                    DECLARE OVERRIDABLE @c := x.a, OVERRIDABLE @m := 1
                    SELECT x.k, @c AS v, y.c FROM x JOIN y ON (k) WHERE (@m = 1 OR x.a < (SELECT max(u.b) FROM x u)) AND x.k = 'k1'
                    """;
            assertReads(false, joinTrueFilterViewSql, "{x=[a, b, k], y=[c, k]}", "SELECT * FROM v", "DECLARE @m := 0 SELECT * FROM v", "DECLARE @c := x.b SELECT * FROM v");
            assertOverrideDenied(joinTrueFilterViewSql, "DECLARE @c := x.ts SELECT * FROM v", "permission denied [table=x, columns=ts]");

            // WINDOW JOIN master WHERE folded to false preserves its folded sub-query dependency in TemporalJoinBinder.
            final String windowJoinFalseViewSql = """
                    DECLARE OVERRIDABLE @c := x.a, OVERRIDABLE @m := 0, OVERRIDABLE @y := y.c
                    SELECT x.k, @c AS v, sum(@y) s
                    FROM x WINDOW JOIN y ON x.k = y.k RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING
                    WHERE @m = 1 AND x.a < (SELECT max(u.b) FROM x u)
                    """;
            assertReads(false, windowJoinFalseViewSql, "{x=[a, b, k, ts], y=[c, k, ts]}", "SELECT * FROM v", "DECLARE @m := 1 SELECT * FROM v", "DECLARE @c := x.b SELECT * FROM v");
            assertOverrideDenied(windowJoinFalseViewSql, "DECLARE @y := y.d SELECT * FROM v", "permission denied [table=y, columns=d]");
        });
    }

    @Test
    public void testPrunedFoldedSubQueryLendsNoColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Short-circuited expression sub-queries inside unselected derived columns are pruned by optimisation
            // and never execute on any read or override, so the view must not lend their columns.
            final String[] viewSqls = {
                    """
                    DECLARE OVERRIDABLE @c := a
                    SELECT k, v FROM (
                        SELECT k, @c AS v, (true OR a < (SELECT max(u.b) FROM x u)) AS unused FROM x
                    )
                    """,
                    """
                    DECLARE OVERRIDABLE @c := a
                    SELECT k, v FROM (
                        SELECT k, @c AS v, (false AND a < (SELECT max(u.b) FROM x u)) AS unused FROM x
                    )
                    """,
                    """
                    DECLARE OVERRIDABLE @c := a
                    SELECT k, v FROM (
                        SELECT k, @c AS v, CASE WHEN true THEN (a > 0) ELSE a < (SELECT max(u.b) FROM x u) END AS unused FROM x
                    )
                    """,
            };
            for (String viewSql : viewSqls) {
                assertReads(false, viewSql, "{x=[a, k]}", "SELECT * FROM v");
                assertOverrideDenied(viewSql, "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
            }

            // A pruned folded sub-query referencing a wildcard view must not lend wildcard columns either.
            execute("CREATE VIEW v_all AS (SELECT * FROM y)");
            drainWalAndViewQueues();
            final String wildcardPrunedSql = """
                    DECLARE OVERRIDABLE @c := a
                    SELECT k, v FROM (
                        SELECT k, @c AS v, (true OR k IN (SELECT DISTINCT k FROM (SELECT * FROM v_all))) AS unused FROM x
                    )
                    """;
            assertReads(false, wildcardPrunedSql, "{v_all=[], x=[a, k], y=[]}", "SELECT * FROM v");
            assertOverrideDenied(wildcardPrunedSql, "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOfSubQueryEveryOutputNeeds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Every output of these views reads the sub-query their FROM clause joins without a key, so every read
            // gives it the columns it names, and none keeps every column of it. The views list no column that only an
            // unread column of the SELECT list of the sub-query reads, and a reader that overrides @m does not read d.
            final String[] viewSqls = {
                    "DECLARE OVERRIDABLE @m := c SELECT sum(x.a * p.mx) s FROM x CROSS JOIN (SELECT max(@m) mx, min(d) mn FROM y) p",
                    "DECLARE OVERRIDABLE @m := c SELECT x.a * p.f adj FROM x CROSS JOIN (SELECT last(@m) f, last(d) o FROM y) p",
                    "DECLARE OVERRIDABLE @m := c WITH p AS (SELECT max(@m) mx, min(d) mn FROM y) SELECT sum(x.a * p.mx) s FROM x CROSS JOIN p",
                    "DECLARE OVERRIDABLE @m := c SELECT a + mx s FROM (SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(@m) mx, min(d) mn FROM y) p)",
                    "DECLARE OVERRIDABLE @m := c SELECT x.a + q.qv s FROM x ASOF JOIN (SELECT ts, @m AS qv, d AS qw FROM y) q",
                    "DECLARE OVERRIDABLE @m := c SELECT q.ts, q.qv + x.a s FROM (SELECT ts, @m AS qv, d AS qw FROM y) q ASOF JOIN x",
            };
            final String[] expectedDependencies = {
                    "{x=[a], y=[c]}",
                    "{x=[a], y=[c]}",
                    "{x=[a], y=[c]}",
                    "{x=[a], y=[c]}",
                    "{x=[a, ts], y=[c, ts]}",
                    "{x=[a, ts], y=[c, ts]}",
            };
            for (int i = 0; i < viewSqls.length; i++) {
                assertDependencies(viewSqls[i], expectedDependencies[i]);
                assertOverrideDenied(viewSqls[i], "DECLARE @m := d SELECT * FROM v", "permission denied [table=y, columns=d]");
            }
            // through a table alias
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @m := u.c SELECT a + mx s FROM (SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(@m) mx, min(u.d) mn FROM y u) p)",
                    "DECLARE @m := u.d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // An output reads the sub-query through another column of the same SELECT.
            assertReads(
                    "SELECT m1, m2 FROM (SELECT p.mx + 1 AS m1, m1 * 2 AS m2 FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p)",
                    "{x=[], y=[c]}",
                    "SELECT m1 FROM v", "SELECT m2 FROM v", "SELECT count() FROM v"
            );
            // A read that names only the key of a SELECT that groups prunes the aggregates, and keeps the sub-query
            // whole when the key reads none of it, so this view reads d.
            assertReads(
                    "SELECT x.k, sum(p.mx) s FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p",
                    "{x=[k], y=[c]}",
                    "SELECT k FROM v", "SELECT s FROM v"
            );
            // The SELECT that only aggregates reads the sub-query through a SELECT of mx, which a read that names
            // only count() keeps whole, so that every read gives the sub-query mx, and none reads d.
            assertReads(
                    "SELECT sum(p.mx) s, count() n FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p",
                    "{x=[], y=[c]}",
                    "SELECT n FROM v", "SELECT s FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @m := c SELECT sum(p.mx) s, count() n FROM x CROSS JOIN (SELECT max(@m) mx, min(d) mn FROM y) p",
                    "DECLARE @m := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // a branch of a set operation, which prunes its columns as the first branch does
            assertReads(
                    "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p UNION ALL SELECT x.a, q.mc FROM x CROSS JOIN (SELECT min(c) mc, max(d) md FROM y) q",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v", "SELECT mx FROM v"
            );
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOnlyOtherReadsScan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE x2 (ts TIMESTAMP, ts2 TIMESTAMP, k SYMBOL, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x2 VALUES (0, 0, 'k1', 1), (3_600_000_000, 3_600_000_000, 'k1', 3)");
            execute("CREATE VIEW v_join AS (SELECT * FROM x JOIN y ON (k))");
            drainWalAndViewQueues();
            // A read that names only an output that reads no column, such as 'src' or @c, keeps the sub-query whole,
            // and its plan scans every column of x and y, so the view lends them to such a read. A reader that sets a
            // variable of the view could read any of them through it, so it reads through the view only the columns
            // the plan of the view reads.
            assertReads(
                    "DECLARE OVERRIDABLE @s := 'k1' SELECT 'src' src, k FROM (SELECT * FROM x JOIN y ON (k)) WHERE k = @s",
                    "{x=[k], y=[k]}",
                    "SELECT src FROM v",
                    // a variable of the reader that the view does not declare sets nothing in the view
                    "DECLARE @t := 'k2' SELECT src FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @s := 'k1' SELECT 'src' src, k FROM (SELECT * FROM x JOIN y ON (k)) WHERE k = @s",
                    "DECLARE @s := CASE WHEN d = 6 THEN 'k1' ELSE 'k2' END SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // A value the reader sets that reads no column makes the read scan k alone, which the plan of the view
            // reads with every value of @s, so the view lends it to such a read too.
            assertReads(
                    "DECLARE OVERRIDABLE @s := 'k1' SELECT 'src' src, k FROM (SELECT * FROM x) WHERE k = @s",
                    "{x=[k]}",
                    "DECLARE @s := 'k1' SELECT src FROM v"
            );
            // the variable as an output, the wildcard in a CTE and in a view the view reads, and the table the
            // wildcard selects from alone
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS v FROM (SELECT * FROM x JOIN y ON (k))",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := 0 WITH j AS (SELECT * FROM x JOIN y ON (k)) SELECT k, @c AS v FROM j",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS v FROM v_join",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k, a, @c AS v FROM (SELECT * FROM x)",
                    "DECLARE @c := b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
            // a sub-query the FROM clause joins without a key, which a read that names only a can leave whole
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := 0 SELECT x.a, p.c, @c AS v FROM x CROSS JOIN (SELECT * FROM y) p",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // the designated timestamp, which no read of the view scans, as every read keeps the ORDER BY the ASOF JOIN
            // takes its timestamp from
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := a SELECT t.v, u.c FROM (SELECT k, @c AS v, ts2 FROM x2 ORDER BY ts2) t ASOF JOIN y u ON (k)",
                    "DECLARE @c := ts SELECT * FROM v",
                    "permission denied [table=x2, columns=ts]"
            );

            // the variable holds a sub-query the view reads in its FROM clause, a read of the value outside any
            // expression
            final String fromVariableSql = "DECLARE OVERRIDABLE @q := (SELECT * FROM x) SELECT 'src' src, k FROM @q";
            assertReads(fromVariableSql, "{x=[k]}", "SELECT src FROM v");
            assertOverrideDenied(
                    fromVariableSql,
                    "DECLARE @q := (SELECT ts, b::SYMBOL k, a, b FROM x) SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );

            // A reader sets the variable of a view the view reads through the view, so it reads only what the plan of
            // the view reads too. So does every read of a view that sets the variable in its own SELECT, which reads
            // the join key k of x and y through v_in, and no other column of them, whichever output it names.
            execute("CREATE VIEW v_in AS (DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS v FROM (SELECT * FROM x JOIN y ON (k)))");
            drainWalAndViewQueues();
            assertOverrideDenied("SELECT 'o' o, k, v FROM v_in", "DECLARE @c := d SELECT * FROM v", "permission denied [table=y, columns=d]");
            final String settingViewSql = "DECLARE @c := 1 SELECT 'o' o, k, v FROM v_in";
            assertReads(settingViewSql, "{v_in=[], x=[k], y=[k]}", "SELECT * FROM v", "SELECT o FROM v", "SELECT v FROM v");
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOnlyOtherReadsScanInAnyBranch() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Every branch of a set operation takes the reader's value of a variable its own DECLARE block marks
            // OVERRIDABLE, so a reader that sets a variable of a later branch reads through the view only the columns
            // the plan of the view reads, like one that sets a variable of the first branch.
            final String laterBranch = "DECLARE OVERRIDABLE @s := 'k1' SELECT 'src' src, k FROM (SELECT * FROM x JOIN y ON (k)) WHERE k = @s";
            final String overrideReadSql = "DECLARE @s := CASE WHEN d = 6 THEN 'k1' ELSE 'k2' END SELECT * FROM v";
            assertReads("SELECT 'a' src, k FROM x WHERE k = 'none' UNION ALL " + laterBranch, "{x=[k], y=[k]}", "SELECT src FROM v");
            for (String setOperation : new String[]{"UNION ALL", "UNION", "EXCEPT", "INTERSECT"}) {
                assertOverrideDenied(
                        "SELECT 'a' src, k FROM x WHERE k = 'none' " + setOperation + ' ' + laterBranch,
                        overrideReadSql,
                        "permission denied [table=y, columns=d]"
                );
            }
            // a later branch that reads the sub-query its variable holds in its FROM clause
            assertOverrideDenied(
                    "SELECT 'a' src, k FROM x WHERE k = 'none' UNION ALL DECLARE OVERRIDABLE @q := (SELECT * FROM x) SELECT 'src' src, k FROM @q",
                    "DECLARE @q := (SELECT ts, b::SYMBOL k, a, b FROM x) SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
            // the variable as an output of the third branch
            assertOverrideDenied(
                    """
                            SELECT 'a' v, k FROM x WHERE k = 'none'
                            UNION ALL SELECT 'b' v, k FROM y WHERE k = 'none'
                            UNION ALL DECLARE OVERRIDABLE @c := 'c' SELECT @c AS v, k FROM (SELECT * FROM x JOIN y ON (k))
                            """,
                    "DECLARE @c := d::STRING SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // a later branch of a view the view reads
            execute("CREATE VIEW v_in AS (SELECT 'a' src, k FROM x WHERE k = 'none' UNION ALL " + laterBranch + ")");
            drainWalAndViewQueues();
            assertOverrideDenied("SELECT 'o' o, src, k FROM v_in", overrideReadSql, "permission denied [table=y, columns=d]");
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOnlyOtherReadsScanInAnyScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE zi (ts TIMESTAMP, k SYMBOL INDEX, k2 SYMBOL, v LONG, w LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE zp (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, v LONG, w LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO zi VALUES (0, 'k1', 'q1', 1, 2), (3_600_000_000, 'k1', 'q2', 3, 4)");
            execute("INSERT INTO zp VALUES (0, 'k1', 1, 2), (3_600_000_000, 'k2', 3, 4)");
            drainWalQueue();
            // Every kind of scan lends the columns only the other reads scan, here the reads that name o alone, to a
            // read that sets no variable of the view, and not to one that sets it: LATEST ON a column with an index,
            // ...
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS o FROM (SELECT * FROM zi LATEST ON ts PARTITION BY k)",
                    "{zi=[k]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "LatestByAllIndexed"
            );
            // ... on several symbols, ...
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k, k2, @c AS o FROM (SELECT * FROM zi LATEST ON ts PARTITION BY k, k2)",
                    "{zi=[k, k2]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "LatestByAllSymbolsFiltered"
            );
            // ... after a filter on the designated timestamp, which the plan of the view reads, and after another
            // filter, ...
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k2, @c AS o FROM (SELECT * FROM zi WHERE ts >= '1970-01-01' LATEST ON ts PARTITION BY k2)",
                    "{zi=[k2, ts]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "Interval backward scan on: zi"
            );
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k2, @c AS o FROM (SELECT * FROM zi WHERE v >= 0 LATEST ON ts PARTITION BY k2)",
                    "{zi=[k2, v]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "LatestByDeferredListValuesFiltered",
                    "filter: v>=0",
                    "Frame backward scan on: zi"
            );
            // ... LATEST ON a symbol without an index and with no filter, and on a column that is not a symbol, ...
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT k2, @c AS o FROM (SELECT * FROM zi LATEST ON ts PARTITION BY k2)",
                    "{zi=[k2]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "LatestByDeferredListValuesFiltered",
                    "Frame backward scan on: zi"
            );
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := 0 SELECT v, @c AS o FROM (SELECT * FROM zi LATEST ON ts PARTITION BY v)",
                    "{zi=[v]}",
                    "DECLARE @c := w SELECT * FROM v",
                    "permission denied [table=zi, columns=w]",
                    "LatestByAllFiltered",
                    "Frame backward scan on: zi"
            );
            // ... and the distinct values of a column with a posting index, without and with a filter on the
            // designated timestamp, beside a sub-query that the read that names o alone keeps whole
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := v SELECT t.o, p.v FROM (SELECT DISTINCT @c AS o FROM zp) t CROSS JOIN (SELECT * FROM zp) p",
                    "{zp=[v]}",
                    "DECLARE @c := k SELECT * FROM v",
                    "permission denied [table=zp, columns=k]",
                    "PostingIndex op: distinct on: o",
                    "Frame forward scan on: zp"
            );
            assertOverrideDeniedInScan(
                    "DECLARE OVERRIDABLE @c := v SELECT t.o, p.v FROM (SELECT DISTINCT @c AS o FROM zp WHERE ts >= '1970-01-01') t CROSS JOIN (SELECT * FROM zp) p",
                    "{zp=[ts, v]}",
                    "DECLARE @c := k SELECT * FROM v",
                    "permission denied [table=zp, columns=k]",
                    "PostingIndex op: distinct on: o",
                    "Interval forward scan on: zp"
            );
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOnlyOtherReadsScanThroughOuterView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The views lend the columns their sub-queries select to a read that names only v, which keeps the
            // sub-query whole, and not to a read that sets @c.
            execute("CREATE VIEW v_alias AS (DECLARE OVERRIDABLE @c := 0 SELECT l.k, @c AS v FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l)");
            execute("CREATE VIEW v_join AS (DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS v FROM (SELECT x.k, a, b, c, d FROM x JOIN y ON (k)))");
            execute("CREATE VIEW v_wildcard AS (DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS v FROM (SELECT * FROM x))");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[k]}", dependenciesOf("v_alias"));
            Assert.assertEquals("{x=[k], y=[k]}", dependenciesOf("v_join"));
            Assert.assertEquals("{x=[k]}", dependenciesOf("v_wildcard"));

            // A view whose own plan names only v of such a view scans no column through that view, so it lists no
            // column of x. A reader that may read that view and sets @c of it through the view reads the columns that
            // view lends every read, k, and no other.
            assertReads("SELECT v FROM v_alias", "{v_alias=[], x=[]}", "SELECT v FROM v", "DECLARE @c := k SELECT * FROM v");
            assertOverrideDenied("SELECT v FROM v_alias", "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
            assertOverrideDenied("SELECT v FROM v_alias", "DECLARE @c := ts SELECT * FROM v", "permission denied [table=x, columns=ts]");
            // The own plan of this view reads only k through v_alias, which v_alias lends to every read, and no read
            // of it scans another column of x.
            assertReads("SELECT k, v FROM v_alias", "{v_alias=[], x=[k]}", "SELECT v FROM v");
            assertOverrideDenied("SELECT k, v FROM v_alias", "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
            assertReads("SELECT v FROM v_join", "{v_join=[], x=[k], y=[k]}", "SELECT v FROM v");
            assertOverrideDenied("SELECT v FROM v_join", "DECLARE @c := d SELECT * FROM v", "permission denied [table=y, columns=d]");
            assertReads("SELECT v FROM v_wildcard", "{v_wildcard=[], x=[]}", "SELECT v FROM v");
            assertOverrideDenied("SELECT v FROM v_wildcard", "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnOnlyOtherReadsScanThroughOuterViewSettingItLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // v_alias lends ts and b only to the reads that set none of its variables, and has no variable yet
            execute("CREATE VIEW v_alias AS (SELECT l.k, l.a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l)");
            drainWalAndViewQueues();
            // The outer view declares a variable v_alias does not read, so its SELECT sets no variable of v_alias, and
            // it lends the columns v_alias marks to the reads that set none of its own.
            execute("CREATE VIEW v AS (DECLARE @c := l.b SELECT k, a, z FROM v_alias)");
            drainWalAndViewQueues();
            Assert.assertEquals("{v_alias=[], x=[a, k]}", dependenciesOf("v"));
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT a FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("a\n1\n3\n");
            }

            // v_alias gains @c, which the SELECT of the outer view sets, so a read of the outer view reads b through
            // v_alias. The outer view keeps the dependencies it recorded, which lend b to the reads that set no
            // variable, but the read sets one of v_alias, and reads b with the permission of the reader.
            execute("ALTER VIEW v_alias AS (DECLARE OVERRIDABLE @c := l.a SELECT l.k, @c AS a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l)");
            drainWalAndViewQueues();
            Assert.assertEquals("{v_alias=[], x=[a, k]}", dependenciesOf("v"));
            assertQuery("SELECT a FROM v")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("a\n2\n4\n");
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT a FROM v").withContext(context).noLeakCheck().failsWith("permission denied [table=x, columns=b]");
                // as a read of v_alias that sets @c does
                assertQuery("DECLARE @c := l.b SELECT a FROM v_alias").withContext(context).noLeakCheck().failsWith("permission denied [table=x, columns=b]");
            }
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnTheViewDoesNot() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String viewSql = "DECLARE OVERRIDABLE @c := t.a SELECT t.ts, @c FROM x t";
            assertDependencies(viewSql, "{x=[a, ts]}");
            assertOverrideDenied(viewSql, "DECLARE @c := t.b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testOverridableVariableReadsNoColumnTheViewDropsFromAWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_join AS (SELECT * FROM x JOIN y ON (k))");
            drainWalAndViewQueues();
            // the first table of the wildcard's FROM clause
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := a SELECT ts, @c AS v FROM (SELECT * FROM x)",
                    "DECLARE @c := b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
            // a table joined to the first one, in a sub-query, a CTE and a nested view
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := c SELECT k, @c AS v FROM (SELECT * FROM x JOIN y ON (k))",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := c WITH j AS (SELECT * FROM x JOIN y ON (k)) SELECT k, @c AS v FROM j",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := c SELECT k, @c AS v FROM v_join",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // a filter turned into a test of a column the view does not select
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @s := 'k1' SELECT k, a FROM (SELECT * FROM x JOIN y ON (k)) WHERE k = @s",
                    "DECLARE @s := CASE WHEN d = 6 THEN 'k1' ELSE 'k2' END SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
        });
    }

    @Test
    public void testOverridableVariableSetInInnerViewLendsColumnsDownToThatView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_k_a AS (SELECT k, a FROM x)");
            execute("CREATE VIEW v_set AS (DECLARE OVERRIDABLE @c := 0 SELECT k, @c AS c FROM v_k_a)");
            drainWalAndViewQueues();
            Assert.assertEquals("{v_k_a=[], x=[k]}", dependenciesOf("v_set"));
            // A read of v that sets @c of v_set takes the columns v lends every read, none, and those v_set, which the
            // principal may read, lends every read, k: the value reaches the body of v_set. It takes nothing of v_k_a,
            // which lends a to every read of its own, as the value of @c reads the outputs of v_k_a in the body of
            // v_set, which lends only k.
            assertReads("SELECT c FROM v_set", "{v_k_a=[], v_set=[], x=[]}", "SELECT c FROM v", "DECLARE @c := k SELECT * FROM v");
            assertOverrideDenied("SELECT c FROM v_set", "DECLARE @c := a SELECT * FROM v", "permission denied [table=x, columns=a]");
            // A view that sets @c of v_set in its own SELECT is such a read too.
            assertReads("DECLARE @c := k SELECT c FROM v_set", "{v_k_a=[], v_set=[], x=[k]}", "SELECT c FROM v");

            // A view that lends every column, itself or below the view a read reads it through, lends every column to a
            // read that sets its variable and may read it.
            final String wildcardSql = "DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM x";
            assertReads(wildcardSql, "{x=[*]}", "DECLARE @c := b SELECT c FROM v");
            execute("CREATE VIEW v_wildcard_set AS (" + wildcardSql + ")");
            drainWalAndViewQueues();
            assertReads("SELECT c FROM v_wildcard_set", "{v_wildcard_set=[], x=[]}", "DECLARE @c := b SELECT * FROM v");

            // A copy of the scan that decorrelation reads a LATERAL join's outer values from lends the read as the scan
            // does.
            execute("CREATE VIEW v_set_a AS (DECLARE OVERRIDABLE @c := 0 SELECT k, a, @c AS c FROM x)");
            drainWalAndViewQueues();
            final String lateralSql = "SELECT t.c, l.n FROM v_set_a t CROSS JOIN LATERAL (SELECT count() n FROM y WHERE y.c > t.c) l";
            assertReads(false, lateralSql, "{v_set_a=[], x=[], y=[c]}", "DECLARE @c := a SELECT * FROM v");
            assertOverrideDenied(lateralSql, "DECLARE @c := b SELECT * FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testOverridableVariableSetInDeclaredSubQueryAnotherViewReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_alias AS (DECLARE OVERRIDABLE @c := 0 SELECT l.k, @c AS v FROM (SELECT u.ts, u.k, u.a, u.b FROM x u) l)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[k]}", dependenciesOf("v_alias"));
            // The statement sets @c of v_alias in a sub-query it declares, and reads the sub-query before the view v
            // does, so v reads a copy of the sub-query. The copy reads v_alias as the statement does, setting @c.
            final String viewSql = "DECLARE OVERRIDABLE @ids := (SELECT 'none'::SYMBOL AS k) SELECT k FROM y WHERE k IN @ids";
            assertReads(viewSql, "{y=[k]}", "DECLARE @ids := (SELECT k FROM v_alias) SELECT k FROM (SELECT (k IN @ids) AS f, k FROM v)");
            assertOverrideDenied(
                    viewSql,
                    "DECLARE @ids := (SELECT k FROM (DECLARE @c := b SELECT k, v FROM v_alias) WHERE v > 3) SELECT k FROM (SELECT (k IN @ids) AS f, k FROM v)",
                    "permission denied [table=x, columns=b]"
            );
            // v reads the sub-query twice, and the read of the second output takes the copy
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @ids := (SELECT 'none'::SYMBOL AS k) SELECT (k IN @ids) AS f1, (k IN @ids) AS f2 FROM y",
                    "DECLARE @ids := (SELECT k FROM (DECLARE @c := ts SELECT k, v FROM v_alias) WHERE v > '1970-01-01T00:30') SELECT f2 FROM v",
                    "permission denied [table=x, columns=ts]"
            );
        });
    }

    @Test
    public void testOverridableVariableSetThroughCteLendsColumnsAsReadWithoutCte() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_set AS (DECLARE OVERRIDABLE @c := 0 SELECT ts, k, @c AS c FROM x)");
            execute("CREATE VIEW v_k AS (SELECT ts, k FROM x)");
            // A view that reads v_set in a CTE or in a declared value lends a read that sets @c of v_set the columns
            // v_set lends every read, as one that reads v_set in its FROM clause or in a sub-query does: the value
            // reaches the body of v_set, not that of the view.
            execute("CREATE VIEW v_inline AS (SELECT ts, c FROM v_set)");
            execute("CREATE VIEW v_cte AS (WITH w AS (SELECT * FROM v_set) SELECT ts, c FROM w)");
            execute("CREATE VIEW v_cte_top AS (SELECT ts, c FROM v_cte)");
            execute("CREATE VIEW v_value_inline AS (SELECT ts, c FROM v_set WHERE (SELECT count(c) FROM v_set) > 0)");
            execute("CREATE VIEW v_value AS (DECLARE @n := (SELECT count(c) FROM v_set) SELECT ts, c FROM v_set WHERE @n > 0)");
            // A view whose CTE, or a declared value that reads that CTE, reads the value itself takes it in its own
            // body, as one whose SELECT reads it does, so no view below it lends the read a column.
            execute("CREATE VIEW v_own_inline AS (DECLARE OVERRIDABLE @c := 0 SELECT ts, @c AS c FROM v_k)");
            execute("CREATE VIEW v_own_cte AS (DECLARE OVERRIDABLE @c := 0 WITH w AS (SELECT ts, k, @c AS c FROM v_k) SELECT ts, c FROM w)");
            execute("""
                    CREATE VIEW v_own_value_inline AS (
                        DECLARE OVERRIDABLE @c := 0
                        WITH w AS (SELECT ts, k, @c AS c FROM v_k)
                        SELECT ts, c FROM v_set WHERE (SELECT count(*) FROM w) > 0
                    )""");
            execute("""
                    CREATE VIEW v_own_value AS (
                        DECLARE OVERRIDABLE @c := 0
                        WITH w AS (SELECT ts, k, @c AS c FROM v_k)
                        SELECT * FROM (DECLARE @n := (SELECT count(*) FROM w) SELECT ts, c FROM v_set WHERE @n > 0)
                    )""");
            drainWalAndViewQueues();
            final String rows = """
                    ts\tc
                    1970-01-01T00:00:00.000000Z\tk1
                    1970-01-01T01:00:00.000000Z\tk1
                    """;
            final String kDenied = "permission denied [table=x, columns=k]";
            for (String view : new String[]{"v_inline", "v_cte", "v_cte_top", "v_value_inline", "v_value"}) {
                try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                    assertQuery("DECLARE @c := k SELECT * FROM " + view)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(rows);
                }
            }
            for (String view : new String[]{"v_inline", "v_cte", "v_cte_top"}) {
                try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_set")) {
                    assertQuery("DECLARE @c := k SELECT * FROM " + view).withContext(context).noLeakCheck().failsWith(kDenied);
                }
            }
            for (String view : new String[]{"v_own_inline", "v_own_cte", "v_own_value_inline", "v_own_value"}) {
                try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                    assertQuery("DECLARE @c := k SELECT * FROM " + view).withContext(context).noLeakCheck().failsWith(kDenied);
                }
            }
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                forEachViewStatement("DECLARE @c := k SELECT * FROM v_cte", context, statement -> Assert.assertEquals(
                        statement,
                        "{v_cte=[], v_set=[], x=[k, ts]}",
                        dependenciesOf("v")
                ));
            }
        });
    }

    @Test
    public void testOverridableVariableSetThroughOuterViewLendsColumnsOfViewsPrincipalReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_set AS (DECLARE OVERRIDABLE @c := 0 SELECT ts, k, @c AS c FROM x)");
            execute("CREATE VIEW v_mid AS (SELECT ts, k, c FROM v_set)");
            execute("CREATE VIEW v_top AS (SELECT ts, c FROM v_mid)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[k, ts]}", dependenciesOf("v_set"));
            Assert.assertEquals("{v_set=[], x=[k, ts]}", dependenciesOf("v_mid"));
            Assert.assertEquals("{v_mid=[], v_set=[], x=[ts]}", dependenciesOf("v_top"));
            // A read of v_top that sets @c of v_set takes, besides what v_top lends, k, which v_mid and v_set each lend
            // every read, when the principal may read either of them: it could set @c reading that view itself.
            final String readSql = "DECLARE @c := k SELECT * FROM v_top";
            final String rows = """
                    ts\tc
                    1970-01-01T00:00:00.000000Z\tk1
                    1970-01-01T01:00:00.000000Z\tk1
                    """;
            for (String deniedView : new String[]{"v_set", "v_mid"}) {
                try (SqlExecutionContext context = denyBaseTableAndViewSelectContext(deniedView)) {
                    assertQuery(readSql)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(rows);
                }
            }
            final String kDenied = "permission denied [table=x, columns=k]";
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_mid", "v_set")) {
                assertQuery(readSql).withContext(context).noLeakCheck().failsWith(kDenied);
                assertQuery("SELECT * FROM v_top")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                ts\tc
                                1970-01-01T00:00:00.000000Z\t0
                                1970-01-01T01:00:00.000000Z\t0
                                """);
            }
            // a column neither view lends every read needs the principal's own permission
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("DECLARE @c := a SELECT * FROM v_top").withContext(context).noLeakCheck().failsWith("permission denied [table=x, columns=a]");
            }

            // an interval scan of x lends the read as a full scan does
            final String intervalReadSql = readSql + " WHERE ts IN '1970-01-01T00'";
            assertQuery(intervalReadSql).noLeakCheck().assertsPlanContaining("Interval forward scan on: x");
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_set")) {
                assertQuery(intervalReadSql)
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                ts\tc
                                1970-01-01T00:00:00.000000Z\tk1
                                """);
            }
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_mid", "v_set")) {
                assertQuery(intervalReadSql).withContext(context).noLeakCheck().failsWith(kDenied);
            }

            // Opening a cursor checks the principal of the execution, not the one the plan was compiled for.
            try (
                    SqlExecutionContext allowed = denyBaseTableAndViewSelectContext("v_set");
                    SqlExecutionContext denied = denyBaseTableAndViewSelectContext("v_mid", "v_set");
                    RecordCursorFactory factory = select(readSql, allowed)
            ) {
                assertOverrideCursor(rows, factory, allowed);
                try (RecordCursor ignore = factory.getCursor(denied)) {
                    Assert.fail("the cursor opened for a principal that may read neither v_mid nor v_set");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), kDenied);
                }
                assertOverrideCursor(rows, factory, allowed);
            }

            // A view statement checks its principal on its own reads in the same way.
            final String viewSql = "DECLARE @c := k SELECT * FROM v_top";
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_set")) {
                forEachViewStatement(viewSql, context, statement -> Assert.assertEquals(
                        statement,
                        "{v_mid=[], v_set=[], v_top=[], x=[k, ts]}",
                        dependenciesOf("v")
                ));
            }
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_mid", "v_set")) {
                assertViewStatementsDenied(viewSql, context, kDenied);
            }

            // A view dropped while the cursor opens, after the open has found every view of the plan, lends nothing.
            try (
                    SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_mid");
                    RecordCursorFactory factory = select(readSql, context)
            ) {
                assertOverrideCursor(rows, factory, context);
                ((DenyBaseTableAndViewSelectSecurityContext) context.getSecurityContext()).runOnNextViewDenial(() -> {
                    try {
                        execute("DROP VIEW v_set");
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                });
                try (RecordCursor ignore = factory.getCursor(context)) {
                    Assert.fail("the cursor opened with k lent by a dropped view");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), kDenied);
                }
            }
        });
    }

    @Test
    public void testOverridableVariableSetThroughOuterViewAsksOnlyAboutViewsThatLendColumnsTheReadNeeds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_set AS (DECLARE OVERRIDABLE @c := 0 SELECT ts, k, @c AS c FROM x)");
            execute("CREATE VIEW v_mid AS (SELECT ts, k, c FROM v_set)");
            execute("CREATE VIEW v_top AS (SELECT ts, c FROM v_mid)");
            drainWalAndViewQueues();
            // v_mid and v_set each lend k and ts every read, and v_top lends ts. A read of v_top that sets @c of v_set
            // asks whether the principal may read a view below v_top only while it needs a column that view lends,
            // outermost first, and asks no view below the one that lends it the last such column.
            assertLenderProbes("DECLARE @c := k SELECT * FROM v_top", new String[]{"v_set"}, "[v_mid]", null);
            assertLenderProbes("DECLARE @c := k SELECT * FROM v_top", new String[]{"v_mid"}, "[v_mid,v_set]", null);
            assertLenderProbes("DECLARE @c := k SELECT * FROM v_top", new String[]{"v_mid", "v_set"}, "[v_mid,v_set]", "permission denied [table=x, columns=k]");
            // neither view lends a, so the read asks about none of them
            assertLenderProbes("DECLARE @c := a SELECT * FROM v_top", new String[]{}, "[]", "permission denied [table=x, columns=a]");
            // nor a read that sets no OVERRIDABLE variable, which takes only what v_top lends
            assertLenderProbes("SELECT * FROM v_top", new String[]{"v_mid", "v_set"}, "[]", null);
        });
    }

    @Test
    public void testPivotInSubQueryReadsViewAsReader() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_keys AS (SELECT k, c FROM y)");
            drainWalAndViewQueues();
            // The sub-query of a PIVOT IN list runs while the statement compiles, and the view lends none of the columns
            // it reads, so it reads v_keys as the reader, on the authority of v_keys, as a sub-query the statement writes
            // does: a principal with SELECT on v_keys reads the view without permission on y, one without it does not.
            final String viewSql = "SELECT * FROM x PIVOT (sum(a) FOR k IN (SELECT DISTINCT k FROM v_keys))";
            assertViewResult(viewSql, "{x=[a, k]}", "k1\n4\n");
            assertReadDenied(viewSql, "SELECT * FROM v", "permission denied [view=v_keys]", "v_keys");
        });
    }

    @Test
    public void testRenamedOutputFilteredAboveLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that filters on the output a keeps the filter above LATEST ON, where it filters the output, which
            // reads b. The read scans no column a of x, which no output of the view reads, so a principal with SELECT
            // on the view only runs it.
            for (String source : new String[]{"x", "(SELECT ts, k, a, b FROM x)", "(SELECT * FROM x)"}) {
                assertReads(
                        "SELECT ts, k, b AS a FROM " + source + " LATEST ON ts PARTITION BY k",
                        "{x=[b, k, ts]}",
                        "SELECT * FROM v WHERE a = 4",
                        "SELECT a FROM v WHERE a IS NOT NULL"
                );
            }
        });
    }

    @Test
    public void testSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT count() FROM x SAMPLE BY 1h", "{x=[ts]}");
            assertDependencies("SELECT t.k, sum(t.a) FROM x t SAMPLE BY 1h", "{x=[a, k, ts]}");
            // SAMPLE BY over a sub-query requires the timestamp the sub-query does not select
            assertDependencies("SELECT k, count() FROM (SELECT k, a FROM x) SAMPLE BY 1h", "{x=[k, ts]}");
        });
    }

    @Test
    public void testSelectStarViewReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_created AS (SELECT * FROM x)");
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            execute("CREATE VIEW v_nested AS (SELECT * FROM (SELECT * FROM x))");
            drainWalAndViewQueues();
            execute("ALTER VIEW v_altered AS (SELECT * FROM x)");
            execute("CREATE VIEW v_outer AS (SELECT * FROM v_created)");
            drainWalAndViewQueues();

            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            final String expected = """
                    ts\tk\ta\tb\te
                    1970-01-01T00:00:00.000000Z\tk1\t1\t2\tnull
                    1970-01-01T01:00:00.000000Z\tk1\t3\t4\tnull
                    1970-01-01T02:00:00.000000Z\tk2\t5\t6\t42
                    """;
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String viewName : new String[]{"v_created", "v_altered", "v_nested", "v_outer"}) {
                    assertQuery("SELECT * FROM " + viewName)
                            .withContext(context)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testSetOperation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT t.a FROM x t UNION ALL SELECT u.c FROM y u", "{x=[a], y=[c]}");
            assertDependencies("SELECT t.k FROM x t EXCEPT SELECT u.k FROM y u WHERE u.d > 6", "{x=[k], y=[d, k]}");
        });
    }

    @Test
    public void testStatementValueReadInPlaceOfTableInSubQueryOfView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A sub-query of an expression of the view reads the OVERRIDABLE variable @s with FROM. A value the statement
            // gives @s takes the place of the table there, as it does in the FROM clause of the view, so it reads y
            // through the view: the columns the view lends every read, and no other. A value the view reads in an
            // expression reads as the reader, see testSubQueryInExpressionOfStatementReadsAsReader().
            final String viewSql = "DECLARE OVERRIDABLE @s := (SELECT k FROM y WHERE c > 0) SELECT a FROM x WHERE k IN (SELECT k FROM @s)";
            assertReads(
                    viewSql,
                    "{x=[a, k], y=[c, k]}",
                    "DECLARE @s := (SELECT k FROM y WHERE c > 5) SELECT * FROM v",
                    "DECLARE @s := (SELECT k FROM y WHERE c > 7) SELECT * FROM v"
            );
            assertOverrideDenied(viewSql, "DECLARE @s := (SELECT k FROM y WHERE d > 0) SELECT * FROM v", "permission denied [table=y, columns=d]");
        });
    }

    @Test
    public void testStatementValueReadInPlaceOfTableTheViewReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE '@t' (o LONG, b LONG)");
            execute("INSERT INTO '@t' VALUES (1, 2)");
            drainWalQueue();
            // The view reads the table @t by a name a variable can have. A sub-query the statement declares as @t
            // takes the place of the table in the body of the view, as it takes the place of an OVERRIDABLE variable
            // the view reads with FROM, so it reads x as the reader, apart from the columns the view lends every read.
            final String viewSql = "SELECT t.o, s.k FROM @t t CROSS JOIN (SELECT u.k, u.b FROM x u) s";
            assertReads(viewSql, "{@t=[o], x=[k]}", "SELECT o FROM v");
            assertOverrideDenied(viewSql, "DECLARE @t := (SELECT b o FROM x) SELECT * FROM v", "permission denied [table=x, columns=b]");
            // so does a table the statement declares as @t
            final String tableColumnViewSql = "SELECT t.b, s.k FROM @t t CROSS JOIN (SELECT u.k, u.b FROM x u) s";
            assertReads(tableColumnViewSql, "{@t=[b], x=[k]}", "SELECT b FROM v");
            assertOverrideDenied(tableColumnViewSql, "DECLARE @t := x SELECT b FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testStatementValueReadUnderNameTheViewDoesNotDeclare() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xc (ts TIMESTAMP, k SYMBOL, a LONG, b LONG, \"@c\" LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO xc VALUES (0, 'k1', 1, 2, 7)");
            drainWalQueue();
            // The view declares no variable, and selects the column @c by a name a variable can have, quoted. A quoted
            // name is never a variable, so a value the statement gives @c does not replace the column in the body of
            // the view, and the read reads the column @c, which the view lends.
            final String viewSql = "SELECT 'src' src, l.k, \"@c\" FROM (SELECT u.ts, u.k, u.a, u.b, u.\"@c\" FROM xc u) l";
            assertReads(viewSql, "{xc=[@c, k]}", "SELECT src FROM v", "DECLARE @c := b SELECT * FROM v");
        });
    }

    @Test
    public void testStatementValueReadUnderNameTheViewDoesNotDeclareThroughOuterViewSettingItLater() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xc (ts TIMESTAMP, k SYMBOL, a LONG, b LONG, \"@c\" LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO xc VALUES (0, 'k1', 1, 2, 7)");
            drainWalQueue();
            execute("CREATE VIEW v_inner AS (SELECT l.k, l.a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b, u.\"@c\" FROM xc u) l)");
            drainWalAndViewQueues();
            // The outer view declares a variable that v_inner does not read under its name.
            execute("CREATE VIEW v AS (DECLARE @c := l.b SELECT k, a, z FROM v_inner)");
            drainWalAndViewQueues();
            Assert.assertEquals("{v_inner=[], xc=[a, k]}", dependenciesOf("v"));

            // v_inner selects the column @c by a name a variable can have, quoted, which is never a variable, so the
            // value the outer view gives @c does not reach v_inner. A read of the outer view reads the column @c
            // through v_inner, which v_inner lends to the reads that set none of its variables as it is defined now.
            execute("ALTER VIEW v_inner AS (SELECT l.k, \"@c\" AS a, 0 AS z FROM (SELECT u.ts, u.k, u.a, u.b, u.\"@c\" FROM xc u) l)");
            drainWalAndViewQueues();
            assertQuery("SELECT a FROM v")
                    .noLeakCheck()
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("a\n7\n");
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT a FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("a\n7\n");
            }
        });
    }

    @Test
    public void testStoragePolicyShapedView() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sp_entries (
                        ts TIMESTAMP, policy_name VARCHAR, to_parquet INT, drop_local INT, status CHAR
                    ) TIMESTAMP(ts) PARTITION BY MONTH WAL
                    """);
            execute("""
                    CREATE TABLE sp_links (
                        ts TIMESTAMP, table_id INT, table_dir_name VARCHAR, policy_name VARCHAR, status CHAR
                    ) TIMESTAMP(ts) PARTITION BY MONTH WAL
                    """);
            execute("""
                    INSERT INTO sp_entries VALUES
                        (1, 'p1', 24, 48, 'A'),
                        (2, 'p2', 12, 0, 'A'),
                        (3, 'p2', 0, 0, 'R')
                    """);
            execute("""
                    INSERT INTO sp_links VALUES
                        (1, 1, 't1~1', 'p1', 'A'),
                        (2, 2, 't2~2', 'p2', 'A'),
                        (3, 2, 't2~2', 'p2', 'R')
                    """);
            drainWalQueue();
            // the entries are joined and read only through table aliases, the status of an entry as e.status
            assertDependencies(
                    """
                            WITH
                              policies AS (
                                SELECT ts, table_dir_name, status, to_parquet, drop_local
                                FROM (
                                  SELECT e.ts, l.table_dir_name, e.status, to_parquet, drop_local
                                  FROM sp_entries e
                                  JOIN sp_links l ON (policy_name, ts)
                                ) LATEST ON ts PARTITION BY table_dir_name
                              ),
                              links AS (
                                SELECT ts, table_id, table_dir_name, policy_name, status
                                FROM sp_links
                                LATEST ON ts PARTITION BY table_dir_name, policy_name
                              )
                            SELECT
                              l.table_dir_name,
                              CASE WHEN p.to_parquet < 0 THEN (-(p.to_parquet))::VARCHAR || 'm' ELSE p.to_parquet::VARCHAR || 'h' END AS to_parquet,
                              CASE WHEN (l.status = 'A' AND p.status = 'A') THEN 'A' ELSE 'D' END AS status,
                              CASE WHEN l.ts > p.ts THEN l.ts ELSE p.ts END AS last_updated
                            FROM policies p
                            JOIN links l ON table_dir_name
                            WHERE p.status != 'R' AND l.status != 'R'
                            """,
                    // drop_local is selected by the CTE, but nothing reads it from there
                    "{sp_entries=[policy_name, status, to_parquet, ts], sp_links=[policy_name, status, table_dir_name, ts]}"
            );
        });
    }

    @Test
    public void testSubQueryGroupedByKeysKeptWholeByNoRead() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Every read of the view passes the keys of the SELECT that groups to the sub-query under it, also a read
            // that names only the constant output or the count, or counts the rows, which keeps every column of the
            // SELECT that groups. No read scans a, so the view lends no form of it. Each SELECT names a, though, which
            // a read of the SELECT itself needs the permission on, so a principal that may not read a records none of
            // the views.
            final String[] viewSqls = {
                    "SELECT k, 1 one, count() c FROM (SELECT k, a FROM x) GROUP BY k",
                    "SELECT k, 'z' one, count() c FROM (SELECT * FROM x)",
                    "SELECT ts, k, 1 one, count() c FROM (SELECT ts, k, a FROM x) SAMPLE BY 1h",
                    "DECLARE @p := 7 WITH s AS (SELECT k, a FROM x) SELECT k, @p one, count() c FROM s GROUP BY k"
            };
            final String[] expectedDependencies = {"{x=[k]}", "{x=[k]}", "{x=[k, ts]}", "{x=[k]}"};
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("x", "a"), bindVariableService, null, -1, null)) {
                for (String viewSql : viewSqls) {
                    assertViewStatementsDenied(viewSql, context, "permission denied [table=x, column=a]");
                }
                // Without keys, a read that names only the constant or the count gives the sub-query no column, and
                // the new planner counts its rows without scanning a column of x, as the plan of the SELECT itself
                // does. The SELECT names a all the same.
                assertViewStatementsDenied("SELECT 1 one, count() c FROM (SELECT k, a FROM x)", context, "permission denied [table=x, column=a]");
            }
            for (int i = 0; i < viewSqls.length; i++) {
                assertReads(viewSqls[i], expectedDependencies[i], "SELECT one FROM v", "SELECT c FROM v", "SELECT count() FROM v");
            }
            assertReads("SELECT 1 one, count() c FROM (SELECT k, a FROM x)", "{x=[]}", "SELECT one FROM v");
        });
    }

    @Test
    public void testSubQueryInExpression() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A sub-query in an expression of the view reads y through the view, as the FROM clause of the view
            // does, so the view lends the columns of y the sub-query reads, and a principal without permission on
            // y reads the view.
            assertDependencies("SELECT t.a FROM x t WHERE t.k IN (SELECT u.k FROM y u WHERE u.c > 0)", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT a FROM x WHERE k NOT IN (SELECT k FROM y WHERE c > 7)", "{x=[a, k], y=[c, k]}");
            // a sub-query in the SELECT list, also of a sub-query of the FROM clause, and a scalar one in the WHERE
            // clause, where one compared with the designated timestamp bounds the intervals the scan reads
            assertDependencies("SELECT a, k IN (SELECT k FROM y WHERE d > 6) f FROM x", "{x=[a, k], y=[d, k]}");
            assertDependencies("SELECT a, f FROM (SELECT a, k IN (SELECT k FROM y WHERE c > 5) f FROM x)", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT a FROM x WHERE a < (SELECT max(c) FROM y WHERE d > 6)", "{x=[a], y=[c, d]}");
            assertDependencies("SELECT a FROM x WHERE ts < (SELECT max(ts) FROM y)", "{x=[a, ts], y=[ts]}");
            // a sub-query in a CASE, a GROUP BY, an ORDER BY, the filter of an outer join, and the window of a window
            // function, which only a variable can put a sub-query in
            assertDependencies("SELECT a, CASE WHEN k IN (SELECT k FROM y WHERE c > 5) THEN 1 ELSE 0 END f FROM x", "{x=[a, k], y=[c, k]}");
            assertDependencies("SELECT k IN (SELECT k FROM y WHERE d > 6) g, count() n FROM x GROUP BY g", "{x=[k], y=[d, k]}");
            assertDependencies("SELECT a FROM x ORDER BY a < (SELECT max(c) FROM y WHERE d > 6)", "{x=[a], y=[c, d]}");
            assertDependencies("SELECT x.a FROM x LEFT JOIN y ON x.k = y.k WHERE y.c < (SELECT max(d) FROM y)", "{x=[a, k], y=[c, d, k]}");
            assertDependencies("DECLARE @s := (SELECT k FROM y WHERE d > 6) SELECT a, sum(a) OVER (PARTITION BY k IN @s) s FROM x", "{x=[a, k], y=[d, k]}");
            // a sub-query of a sub-query, and a sub-query that joins, groups or takes the latest rows
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM y WHERE c > (SELECT min(b) FROM x))", "{x=[a, b, k], y=[c, k]}");
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT u.k FROM y u JOIN x w ON (k) WHERE w.b > 3)", "{x=[a, b, k], y=[k]}");
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM y WHERE c > 5 UNION SELECT k FROM x WHERE b > 2)", "{x=[a, b, k], y=[c, k]}");
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM (SELECT k, count() n FROM y SAMPLE BY 1h))", "{x=[a, k], y=[k, ts]}");
            // LATEST ON reads the designated timestamp as the order of the rows, not as a column, see testLatestOn()
            assertDependencies("SELECT a FROM x WHERE k IN (SELECT k FROM y LATEST ON ts PARTITION BY k)", "{x=[a, k], y=[k]}");
            // a sub-query in a branch of a set operation and in a CTE of the view, a CTE of the view a sub-query reads,
            // and a sub-query a variable of the view holds, which the view reads once and twice
            assertDependencies("SELECT a FROM x UNION ALL SELECT c FROM y WHERE k IN (SELECT k FROM x WHERE b > 2)", "{x=[a, b, k], y=[c, k]}");
            assertDependencies("WITH s AS (SELECT a, k FROM x WHERE k IN (SELECT k FROM y WHERE c > 0)) SELECT a FROM s", "{x=[a, k], y=[c, k]}");
            assertDependencies("WITH s AS (SELECT k, c FROM y) SELECT a FROM x WHERE k IN (SELECT k FROM s WHERE c > 0)", "{x=[a, k], y=[c, k]}");
            assertDependencies("DECLARE @s := (SELECT k FROM y WHERE d > 0) SELECT a FROM x WHERE k IN @s", "{x=[a, k], y=[d, k]}");
            assertDependencies("DECLARE @s := (SELECT k FROM y WHERE d > 0) SELECT a, k IN @s f FROM x WHERE k IN @s", "{x=[a, k], y=[d, k]}");
            // a sub-query a variable of the view holds and no read takes lends nothing
            assertDependencies("DECLARE @s := (SELECT d FROM y) SELECT a FROM x", "{x=[a]}");
            // A sub-query in an argument of a table function the view reads, in its FROM clause or in a join, where
            // only a BOOLEAN one cast to a number compiles: generate_series() runs it as its cursor opens. The
            // largest c of y is 7, so the end of the series is 2.
            assertViewResult("SELECT * FROM generate_series(1, (SELECT max(c) > 5 FROM y)::long + 1, 1)", "{y=[c]}", "generate_series\n1\n2\n");
            assertDependencies("SELECT x.a, g.generate_series FROM x CROSS JOIN generate_series(1, (SELECT max(c) > 5 FROM y)::long + 1, 1) g", "{x=[a], y=[c]}");
            // A sub-query whose values a scan looks up in the index of a symbol reads its tables through the view as
            // well, also for a read that requires the timestamp of the view.
            execute("CREATE TABLE xi (ts TIMESTAMP, k SYMBOL INDEX, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO xi VALUES (0, 'k1', 1), (3_600_000_000, 'k2', 2), (7_200_000_000, 'k1', 3)");
            drainWalQueue();
            final String indexedViewSql = "SELECT ts, a FROM xi WHERE k IN (SELECT k FROM y WHERE c > 5)";
            assertQuery(indexedViewSql).noLeakCheck().assertsPlanContaining("FilterOnSubQuery");
            assertReads(indexedViewSql, "{xi=[a, k, ts], y=[c, k]}", "SELECT count() FROM v SAMPLE BY 1h");
            final String latestViewSql = "SELECT ts, a FROM xi WHERE k IN (SELECT k FROM y WHERE c > 5) LATEST ON ts PARTITION BY k";
            assertQuery(latestViewSql).noLeakCheck().assertsPlanContaining("LatestBySubQuery");
            assertReads(latestViewSql, "{xi=[a, k, ts], y=[c, k]}", "SELECT count() FROM v SAMPLE BY 1h");
            // The sub-query of a PIVOT IN list runs while the SELECT compiles and leaves its plan, so the view lends
            // none of the columns it reads, and a reader reads them with its own permission.
            assertDependencies(
                    "SELECT * FROM x PIVOT (sum(a) FOR k IN (SELECT DISTINCT k FROM y))",
                    "{x=[a, k]}",
                    "permission denied [table=y, columns=k]"
            );
        });
    }

    @Test
    public void testSubQueryInExpressionOfInnerViewReadsThroughOuterView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The view reads v_sub in its FROM clause, so the sub-queries in the filter and the SELECT list of v_sub read
            // y through the view, as the scans of v_sub do: the view lends the columns of y they read, and a principal
            // without permission on y or on v_sub reads the view. min(c) is 5, so the filter keeps the row of x whose a
            // is 3, and the row of y whose d is above 6 has the k of that row.
            execute("CREATE VIEW v_sub AS (SELECT a, k IN (SELECT k FROM y WHERE d > 6) f FROM x WHERE a * 2 > (SELECT min(c) FROM y))");
            drainWalAndViewQueues();
            final String viewSql = "SELECT a, f FROM v_sub";
            assertViewResult(viewSql, "{v_sub=[], x=[a, k], y=[c, d, k]}", """
                    a\tf
                    3\ttrue
                    """, "v_sub");
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_sub")) {
                assertQuery("SELECT * FROM v_sub").withContext(context).noLeakCheck().failsWith("permission denied [view=v_sub]");
            }
        });
    }

    @Test
    public void testSubQueryInExpressionOfStatementReadsAsReader() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Only the text of the view reads through the view. A sub-query the statement writes reads its tables as
            // the reader, also one the optimiser moves into the view with the filter that holds it, and so does a
            // sub-query a value the statement declares holds, which the view reads in place of its own variable in an
            // expression, the first time it reads the variable and every time after, although the view lends the
            // columns it reads. A value the view reads as a table reads through the view, see
            // testStatementValueReadInPlaceOfTableInSubQueryOfView().
            final String viewSql = "DECLARE OVERRIDABLE @s := (SELECT k FROM y WHERE c > 0) SELECT a, k IN @s f FROM x WHERE k IN @s OR b > 0";
            assertReads(viewSql, "{x=[a, b, k], y=[c, k]}", "SELECT a FROM v", "SELECT a FROM v WHERE f");
            assertReadDenied(viewSql, "SELECT * FROM v WHERE a < (SELECT max(c) FROM y)", "permission denied [table=y, columns=c]");
            assertReadDenied(viewSql, "DECLARE @s := (SELECT k FROM y WHERE c > 0) SELECT * FROM v", "permission denied [table=y, columns=k,c]");
            // the view reads the value in its SELECT list first, and the filter reads a copy of the sub-query
            assertReadDenied(viewSql, "DECLARE @s := (SELECT k FROM y WHERE c > 0) SELECT a FROM v", "permission denied [table=y, columns=k,c]");
            // a value that holds no sub-query reads no table
            forEachViewStatement(viewSql, statement -> {
                try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                    assertQuery("DECLARE @s := ('k1', 'k2') SELECT * FROM v")
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    a\tf
                                    1\ttrue
                                    3\ttrue
                                    """);
                }
            });
        });
    }

    @Test
    public void testSubQueryInExpressionOfViewReadInNestedContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_b AS (SELECT k, b FROM x)");
            drainWalAndViewQueues();
            // The sub-query of the filter of the view reads y through the view wherever the statement reads the view: in
            // a sub-query of the statement, a CTE, a branch of a set operation, a value the statement declares, a join
            // with another view, and on either side of a LATERAL join.
            assertReads(
                    "SELECT a, k FROM x WHERE k IN (SELECT k FROM y WHERE c > 0)",
                    "{x=[a, k], y=[c, k]}",
                    "SELECT * FROM v WHERE k IN (SELECT k FROM v)",
                    "SELECT a, k IN (SELECT k FROM v) f FROM v",
                    "WITH s AS (SELECT * FROM v) SELECT * FROM s",
                    "SELECT a FROM v UNION ALL SELECT a FROM v",
                    "SELECT a FROM v UNION SELECT a FROM v",
                    "SELECT a FROM v EXCEPT SELECT a FROM v WHERE a > 1",
                    "SELECT a FROM v INTERSECT SELECT a FROM v WHERE a > 1",
                    "DECLARE @s := (SELECT k FROM v) SELECT * FROM v WHERE k IN @s",
                    "SELECT v.a, v_b.b FROM v JOIN v_b ON (k)",
                    "SELECT t.a, l.a la FROM v t CROSS JOIN LATERAL (SELECT a FROM v u WHERE u.k = t.k AND u.a > t.a) l",
                    "SELECT t.b, l.a FROM v_b t CROSS JOIN LATERAL (SELECT a FROM v u WHERE u.k = t.k ORDER BY a LIMIT 1) l"
            );
        });
    }

    @Test
    public void testSubQueryInExpressionOnlyReadsPlannedOtherwiseRun() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The new planner prunes unused columns of sub-queries and drops redundant inner ORDER BY clauses across
            // every read of the view, so the dropped sub-queries never execute and the view lends none of their columns.
            assertReads(
                    "SELECT 1 one, c FROM (SELECT c, k IN (SELECT k FROM x WHERE b > 0) f FROM y)",
                    "{x=[], y=[c]}",
                    "SELECT count() FROM v"
            );
            assertReads(
                    "WITH s AS (SELECT c, k IN (SELECT k FROM x WHERE b > 0) f FROM y) SELECT 'a' src, c FROM s UNION ALL SELECT 'b' src, d FROM y",
                    "{x=[], y=[c, d]}",
                    "SELECT count() FROM v"
            );
            assertReads(
                    "SELECT c FROM (SELECT c, k FROM y ORDER BY CASE WHEN k IN (SELECT k FROM x WHERE b > 0) THEN 0 ELSE 1 END) ORDER BY c",
                    "{x=[], y=[c, k]}",
                    "SELECT v.c FROM long_sequence(1) CROSS JOIN v"
            );
            assertReads(
                    "SELECT 1 one, c FROM (SELECT c, k IN (SELECT k FROM y WHERE d > 0) f FROM y)",
                    "{y=[c]}",
                    "SELECT count() FROM v"
            );
        });
    }

    @Test
    public void testSubQueryInExpressionReadsViewThroughTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_inner AS (SELECT k, c, d FROM y)");
            drainWalAndViewQueues();
            // A sub-query in an expression of the view reads v_inner through the view, as the FROM clause of the view
            // does, so the view lends the columns of y that v_inner lends it, and a principal without permission on
            // y or on v_inner reads the view.
            final String viewSql = "SELECT a FROM x WHERE k IN (SELECT k FROM v_inner WHERE c > 0)";
            assertViewResult(viewSql, "{v_inner=[], x=[a, k], y=[c, k]}", """
                    a
                    1
                    3
                    """, "v_inner");
            // a sub-query the statement writes reads v_inner as the reader
            assertReadDenied(viewSql, "SELECT * FROM v WHERE a < (SELECT max(c) FROM v_inner)", "permission denied [view=v_inner]", "v_inner");
            // a sub-query in an argument of a table function in the FROM clause of the view reads v_inner through the
            // view, as the one in the filter of the view does
            assertViewResult("SELECT * FROM generate_series(1, (SELECT max(c) > 5 FROM v_inner)::long + 1, 1)", "{v_inner=[], y=[c]}", """
                    generate_series
                    1
                    2
                    """, "v_inner");
        });
    }

    @Test
    public void testSubQueryInFilterOfTableFunctionArgumentReadsThroughView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The optimiser generates the sub-query in an argument of a table function as it plans the view, which sets
            // the WHERE clause of the sub-query aside, and the sub-query of that WHERE clause reads its tables through
            // the view as well. The only d above 6 has the k of both rows of x, so the series ends at 2.
            final String expected = """
                    generate_series
                    1
                    2
                    """;
            assertViewResult(
                    "SELECT * FROM generate_series(1, (SELECT count() > 0 FROM x WHERE k IN (SELECT k FROM y WHERE d > 6))::long + 1, 1)",
                    "{x=[k], y=[d, k]}",
                    expected
            );
            // also when the scan looks the values of the IN up in the index of k
            execute("CREATE TABLE xi (ts TIMESTAMP, k SYMBOL INDEX, a LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO xi VALUES (0, 'k1', 1), (3_600_000_000, 'k2', 2)");
            drainWalQueue();
            assertViewResult(
                    "SELECT * FROM generate_series(1, (SELECT count() > 0 FROM xi WHERE k IN (SELECT k FROM y WHERE d > 6))::long + 1, 1)",
                    "{xi=[k], y=[d, k]}",
                    expected
            );
            // in a model the sub-query joins, and one it joins laterally
            assertViewResult(
                    "SELECT * FROM generate_series(1, (SELECT count() > 0 FROM y JOIN xi ON (k) WHERE xi.k IN (SELECT k FROM y WHERE d > 6))::long + 1, 1)",
                    "{xi=[k], y=[d, k]}",
                    expected
            );
            assertViewResult(
                    "SELECT * FROM generate_series(1, (SELECT count() > 0 FROM y CROSS JOIN LATERAL (SELECT a FROM xi WHERE xi.k = y.k AND xi.k IN (SELECT k FROM y WHERE d > 6)) l)::long + 1, 1)",
                    "{xi=[k], y=[d, k]}",
                    expected
            );
            // the same through views, which a principal without permission on either of them reads too
            execute("CREATE VIEW v_x AS (SELECT k FROM x)");
            execute("CREATE VIEW v_in AS (SELECT k, c, d FROM y)");
            drainWalAndViewQueues();
            assertViewResult(
                    "SELECT * FROM generate_series(1, (SELECT count() > 0 FROM v_x WHERE k IN (SELECT k FROM v_in WHERE d > 6))::long + 1, 1)",
                    "{v_in=[], v_x=[], x=[k], y=[d, k]}",
                    expected,
                    "v_x",
                    "v_in"
            );
        });
    }

    @Test
    public void testSubQueryInWindowReadingWholeRowsOfViewReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_rows AS (SELECT DISTINCT * FROM x)");
            drainWalAndViewQueues();
            // A sub-query in the window of a window function, where only a variable can put one, reads every column of
            // x through v_rows, whose plan keeps its wildcard whole, as one in the WHERE clause of the view does, see
            // testSubQueryReadingWholeRowsOfViewReadsColumnAddedLater(). So the view records v_rows and lends every
            // column of x, and a principal with SELECT on the view only still reads it once x gains a column: an IN in
            // PARTITION BY, also in a window that orders its rows and under a SELECT that names the output of the
            // window function, and a scalar sub-query.
            final String[] viewSqls = {
                    "DECLARE @s := (SELECT k FROM v_rows WHERE a > 4) SELECT a, sum(a) OVER (PARTITION BY k IN @s) s FROM x",
                    "DECLARE @s := (SELECT k FROM v_rows WHERE a > 4) SELECT a, sum(a) OVER (PARTITION BY k IN @s ORDER BY ts) s FROM x",
                    "DECLARE @s := (SELECT k FROM v_rows WHERE a > 4) SELECT a, s FROM (SELECT a, sum(a) OVER (PARTITION BY k IN @s) s FROM x)",
                    "DECLARE @n := (SELECT count() FROM v_rows) SELECT a, sum(a) OVER (PARTITION BY a > @n) s FROM x"
            };
            final String[] expectedResults = {
                    """
                    a\ts
                    1\t4.0
                    3\t4.0
                    """,
                    """
                    a\ts
                    1\t1.0
                    3\t4.0
                    """,
                    """
                    a\ts
                    1\t4.0
                    3\t4.0
                    """,
                    """
                    a\ts
                    1\t1.0
                    3\t3.0
                    """
            };
            for (int i = 0; i < viewSqls.length; i++) {
                assertViewResult(viewSqls[i], "{v_rows=[], x=[*]}", expectedResults[i], "v_rows");
            }

            for (int i = 0; i < viewSqls.length; i++) {
                execute("CREATE VIEW v" + i + " AS (" + viewSqls[i] + ")");
            }
            drainWalAndViewQueues();
            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            // the sub-queries read the row x gains: @s holds k2, and @n counts 3 rows
            final String[] expectedResultsAfterAdd = {
                    """
                    a\ts
                    1\t4.0
                    3\t4.0
                    5\t5.0
                    """,
                    """
                    a\ts
                    1\t1.0
                    3\t4.0
                    5\t5.0
                    """,
                    """
                    a\ts
                    1\t4.0
                    3\t4.0
                    5\t5.0
                    """,
                    """
                    a\ts
                    1\t4.0
                    3\t4.0
                    5\t5.0
                    """
            };
            for (int i = 0; i < viewSqls.length; i++) {
                try (
                        SqlExecutionContext context = denyBaseTableSelectContext();
                        SqlExecutionContext viewDenyingContext = denyBaseTableAndViewSelectContext("v_rows")
                ) {
                    assertViewReturns("v" + i, context, expectedResultsAfterAdd[i]);
                    assertViewReturns("v" + i, viewDenyingContext, expectedResultsAfterAdd[i]);
                } catch (AssertionError e) {
                    throw new AssertionError(viewSqls[i], e);
                }
            }

            // the views depend on v_rows, so dropping it invalidates them
            execute("DROP VIEW v_rows");
            drainWalAndViewQueues();
            for (int i = 0; i < viewSqls.length; i++) {
                assertViewState("v" + i, "table does not exist [table=v_rows]");
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKey() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO z VALUES (0, 'k1', 9), (3_600_000_000, 'k2', 10)");
            drainWalQueue();
            // The plan of the view keeps only the columns of the sub-query the view selects, but a read that names
            // none of them keeps every column of the sub-query, so the view reads every column the SELECT list of
            // the sub-query reads, and every column of a table a wildcard it keeps whole selects.
            assertReads(
                    "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p",
                    "{x=[a, ts], y=[c]}",
                    "SELECT ts, a FROM v", "SELECT a FROM v WHERE a > 1", "SELECT sum(a) FROM v"
            );
            assertReads("SELECT x.ts, x.a, p.mx FROM x, (SELECT max(c) mx, min(d) mn FROM y) p", "{x=[a, ts], y=[c]}", "SELECT ts, a FROM v");
            assertReads("SELECT ts, a, mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y)", "{x=[a, ts], y=[c]}", "SELECT ts, a FROM v");
            assertReads("SELECT p.mx, y.c FROM (SELECT max(a) mx, min(b) mn FROM x) p CROSS JOIN y", "{x=[a], y=[c]}", "SELECT c FROM v");
            // The view needs the timestamp of the sub-query, which a read that needs no timestamp of the view
            // does not, and then the read keeps every column of the sub-query.
            assertReads(
                    "SELECT x.a FROM (SELECT ts, k, first(c) mx, last(d) mn FROM y SAMPLE BY 1h) p CROSS JOIN x",
                    "{x=[a], y=[k, ts]}",
                    "SELECT count() FROM v", "SELECT a FROM v"
            );
            assertReads(
                    "SELECT x.a FROM (SELECT * FROM (SELECT ts, k, c mx, d mn FROM y) ORDER BY ts) p CROSS JOIN x",
                    "{x=[a], y=[ts]}",
                    "SELECT count() FROM v", "SELECT a FROM v"
            );
            assertReads(
                    "SELECT x.ts, x.a, p.c FROM x CROSS JOIN (SELECT * FROM y LIMIT 1) p",
                    "{x=[a, ts], y=[c]}",
                    "SELECT ts, a FROM v", "SELECT ts, a FROM v LIMIT 1"
            );
            assertReads("SELECT x.ts, x.k, x.a, p.v threshold FROM x CROSS JOIN (z LATEST ON ts PARTITION BY k) p", "{x=[a, k, ts], z=[k, v]}", "SELECT ts, k, a FROM v");
            assertReads("SELECT a, v FROM (SELECT * FROM x) CROSS JOIN (SELECT v FROM z)", "{x=[a], z=[v]}", "SELECT v FROM v");
            assertReads("SELECT x.a, z.v FROM x CROSS JOIN (SELECT * FROM z) z", "{x=[a], z=[v]}", "SELECT a FROM v");
            assertReads(
                    "SELECT x.a, p.c, q.v FROM x CROSS JOIN (SELECT c, d FROM y) p CROSS JOIN (SELECT v, k FROM z) q",
                    "{x=[a], y=[c], z=[v]}",
                    "SELECT a FROM v", "SELECT c FROM v", "SELECT v FROM v"
            );
            // a temporal join without ON joins without a key
            assertReads(
                    "WITH q AS (SELECT * FROM y WHERE k = 'k1') SELECT t.ts, t.a, q.c FROM (SELECT * FROM x WHERE k = 'k1') t ASOF JOIN q",
                    "{x=[a, k, ts], y=[c, k, ts]}",
                    "SELECT ts, a FROM v"
            );
            assertReads("SELECT x.ts, x.a, q.c FROM x LT JOIN (SELECT * FROM y) q", "{x=[a, ts], y=[c, ts]}", "SELECT ts, a FROM v");
            assertReads("SELECT x.ts, x.a, q.c FROM x SPLICE JOIN (SELECT * FROM y) q", "{x=[a, ts], y=[c, ts]}", "SELECT ts, a FROM v");
            // A read names the key of a sub-query a join condition names, and a table keeps only the columns a
            // read names, so neither makes a read of the view read more than the plan of the view.
            assertReads("SELECT x.a, p.mx FROM x JOIN (SELECT k, max(c) mx, min(d) mn FROM y GROUP BY k) p ON (k)", "{x=[a, k], y=[c, k]}", "SELECT a FROM v");
            assertReads(
                    "SELECT t.a, p.mx FROM (SELECT k, a, b FROM x) t JOIN (SELECT k, max(c) mx, min(d) mn FROM y GROUP BY k) p ON (k)",
                    "{x=[a, k], y=[c, k]}",
                    "SELECT a FROM v", "SELECT mx FROM v"
            );
            assertReads(
                    "SELECT t.mb, p.mx FROM (SELECT k, max(a) ma, max(b) mb FROM x GROUP BY k) t JOIN (SELECT k, max(c) mx, min(d) mn FROM y GROUP BY k) p ON (k)",
                    "{x=[b, k], y=[c, k]}",
                    "SELECT mb FROM v", "SELECT mx FROM v"
            );
            assertReads("SELECT x.ts, x.a, y.c FROM x CROSS JOIN y", "{x=[a, ts], y=[c]}", "SELECT ts, a FROM v");
            // the compile of the SELECT creates the cursor function of long_sequence(), and the statement frees it
            // with the plan
            assertReads("SELECT x.a, p.v FROM x CROSS JOIN (SELECT x v, x * 2 w FROM long_sequence(2)) p", "{x=[a]}", "SELECT a FROM v");
            // The sub-query the FROM clause joins without a key reads mx alone of the one it selects from.
            assertReads("SELECT x.a, p.mx FROM x CROSS JOIN (SELECT mx FROM (SELECT max(c) mx, min(d) mn FROM y)) p", "{x=[a], y=[c]}", "SELECT a FROM v");
            // Every column of this view reads the sub-query, so no read of it keeps every column of the
            // sub-query, and none reads d.
            assertReads("SELECT a + mx s FROM (SELECT x.a, p.mx, p.mn FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p)", "{x=[a], y=[c]}", "SELECT s FROM v");
            // A clause of the view that names only columns of other sources leaves the sub-query to the reads.
            assertReads(
                    "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p ORDER BY a LIMIT 1",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v", "SELECT mx FROM v"
            );
            // The view reads no column the SELECT list of the sub-query does not, whatever a read names. A reader that
            // sets @c reads only the columns the plan of the view reads, c of y: a read of a alone scans no column of y,
            // and a read of v scans d as the reader.
            assertReads(
                    "DECLARE OVERRIDABLE @c := c SELECT x.a, p.v FROM x CROSS JOIN (SELECT @c AS v, k FROM y) p",
                    "{x=[a], y=[c]}",
                    "DECLARE @c := d SELECT a FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := c SELECT x.a, p.v FROM x CROSS JOIN (SELECT @c AS v, k FROM y) p",
                    "DECLARE @c := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyGivenColumnsByEveryRead() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Every read of these views gives the sub-query they join without a key the column mx, which an output
            // that some read does not name selects, so no read keeps every column of the sub-query, and none reads
            // d. A read keeps every column of a SELECT DISTINCT and of a set operation other than UNION ALL, those
            // a clause of the SELECT names, and the keys of a branch of a set operation that groups.
            assertReads(
                    "SELECT DISTINCT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v", "SELECT count() FROM v"
            );
            assertReads(
                    "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p UNION SELECT a, b FROM x",
                    "{x=[a, b], y=[c]}",
                    "SELECT a FROM v"
            );
            assertReads(
                    "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p ORDER BY mx, a LIMIT 1",
                    "{x=[a], y=[c]}",
                    "SELECT a FROM v"
            );
            assertReads(
                    "SELECT mx, s FROM (SELECT p.mx, x.a s FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p UNION ALL SELECT a, sum(b) FROM x)",
                    "{x=[a, b], y=[c]}",
                    "SELECT s FROM v", "SELECT mx FROM v"
            );
            // a key that a function computes
            assertReads(
                    "SELECT upper(p.k) uk, sum(x.a) s FROM x CROSS JOIN (SELECT k, c, d FROM y) p",
                    "{x=[a], y=[k]}",
                    "SELECT s FROM v", "SELECT uk FROM v"
            );
            // the key of a SAMPLE BY, which groups the rows by a function of the timestamp
            assertReads(
                    "SELECT p.ts, sum(x.a) s FROM (SELECT ts, c, d FROM y) p CROSS JOIN x SAMPLE BY 1h",
                    "{x=[a], y=[ts]}",
                    "SELECT s FROM v", "SELECT ts FROM v"
            );
            // A HORIZON JOIN that aggregates groups its rows by every other column it selects. One without ON joins
            // its right side without a key.
            final String horizonJoin = "SELECT h.offset o, u.mx, sum(t.a) s FROM x t HORIZON JOIN (SELECT ts, c mx, d mn FROM y) u RANGE FROM 0s TO 1s STEP 1s AS h";
            assertReads(horizonJoin, "{x=[a, ts], y=[c, ts]}", "SELECT s FROM v", "SELECT o FROM v");
            assertReads("SELECT o, mx, s FROM (" + horizonJoin + ")", "{x=[a, ts], y=[c, ts]}", "SELECT s FROM v");
            assertReads(
                    """
                            SELECT o, s FROM (
                                SELECT p.mx o, x.a s FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p
                                UNION ALL
                                SELECT h.offset o, sum(u.c) s FROM x t HORIZON JOIN y u ON (t.k = u.k) RANGE FROM 0s TO 1s STEP 1s AS h
                            )
                            """,
                    "{x=[a, k, ts], y=[c, k, ts]}",
                    "SELECT s FROM v"
            );
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyInAuditedView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The compile of the SELECT parses its text as the parse of the statement does, so the top-level DECLARE
            // block of the view may mark a variable AUDITED. A sub-query cannot declare one, so no read selects from
            // these SELECTs inline, see assertDependenciesScanned().
            assertReads(
                    false,
                    "DECLARE AUDITED @z := 0 SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p WHERE x.a > @z",
                    "{x=[a, ts], y=[c]}",
                    "SELECT ts, a FROM v"
            );
            assertReads(
                    false,
                    "DECLARE OVERRIDABLE AUDITED @z := 0 SELECT x.ts, x.a, q.c FROM x ASOF JOIN (SELECT * FROM y WHERE c > @z) q",
                    "{x=[a, ts], y=[c, ts]}",
                    "SELECT ts, a FROM v"
            );
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyInBareStatement() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Without brackets, the SELECT of a view runs to the end of the statement, a semicolon and an unclosed
            // comment included, and the compile of the SELECT parses it as the parse of the statement does.
            final String viewSql = "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p";
            final String expected = "{x=[a, ts], y=[c]}";
            for (String ending : new String[]{";", "; -- the largest c", " /* the largest c"}) {
                execute("CREATE VIEW v AS " + viewSql + ending);
                drainWalAndViewQueues();
                assertViewDependencies(viewSql, expected, null, "CREATE VIEW" + ending);

                execute("ALTER VIEW v AS SELECT x FROM long_sequence(1)");
                drainWalAndViewQueues();
                execute("ALTER VIEW v AS " + viewSql + ending);
                drainWalAndViewQueues();
                assertViewDependencies(viewSql, expected, null, "ALTER VIEW" + ending);

                execute("ALTER VIEW v AS SELECT x FROM long_sequence(1)");
                drainWalAndViewQueues();
                execute("CREATE OR REPLACE VIEW v AS " + viewSql + ending);
                drainWalAndViewQueues();
                assertViewDependencies(viewSql, expected, null, "CREATE OR REPLACE VIEW" + ending);

                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyInSelectEndingWithComment() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A SELECT may end with a line comment. CREATE VIEW and ALTER VIEW keep the line break their closing
            // parenthesis follows, a caller that compiles the SELECT of a view on its own may not.
            final String viewSql = "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p -- the largest c";
            assertReads(viewSql + "\n", "{x=[a, ts], y=[c]}", "SELECT ts, a FROM v");
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.generateViewExecutionModel(viewSql, sqlExecutionContext, dependencies);
            }
            Assert.assertEquals("{x=[a, ts], y=[c]}", dependenciesOf(dependencies));
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyLosesColumnWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            // y loses d as the statement compiles the SELECT, after the compile read d. Generating the plan finds y
            // out of date, and the compile that follows fails as the statement does when it runs after y lost d,
            // pointing at d in the statement.
            final String viewSql = "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p";
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String statement : new String[]{"CREATE VIEW v", "ALTER VIEW v_altered"}) {
                    final String sql = statement + " AS (" + viewSql + ")";
                    // the statement compiles the SELECT once, see testViewCompiledAgainForReadsPlannedOtherwise()
                    securityContext.alterAtCheck(0, "ALTER TABLE y DROP COLUMN d");
                    final String failure = failureOf(sql, context);
                    Assert.assertFalse(statement, securityContext.isAlterPending());
                    Assert.assertEquals(statement, failureOf(sql, sqlExecutionContext), failure);
                    if (statement.startsWith("CREATE")) {
                        Assert.assertEquals(sql.indexOf("min(d)") + 4 + ": Invalid column: d", failure);
                    }
                    Assert.assertNull(getViewDefinition("v"));
                    Assert.assertEquals("{x=[a]}", dependenciesOf("v_altered"));
                    execute("ALTER TABLE y ADD COLUMN d LONG");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyOfTableReplacedByOneOfSameVersion() throws Exception {
        assertMemoryLeak(() -> {
            createTablesWithTwoTimestamps();
            // x2 takes the name of x as the compile checks whether y is visible, after it read the columns of x. x2 has
            // the metadata version of x, so only its id tells the plan, which reads ts as the timestamp the ASOF JOIN
            // requires, that x changed under it: the statement compiles the SELECT again, and the view lists no column
            // only the plan before the replacement read.
            final String viewSql = "DECLARE OVERRIDABLE @c := a SELECT t.v, p.c FROM (SELECT k, @c AS v FROM x) t ASOF JOIN (SELECT * FROM y) p";
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String statement : new String[]{"CREATE VIEW", "ALTER VIEW"}) {
                    if (statement.equals("ALTER VIEW")) {
                        execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))");
                        drainWalAndViewQueues();
                    }
                    Assert.assertEquals(statement, metadataVersionOf("x"), metadataVersionOf("x2"));
                    securityContext.alterAtCheck(0, "RENAME TABLE x TO x_replaced", "RENAME TABLE x2 TO x");
                    execute(statement + " v AS (" + viewSql + ")", context);
                    drainWalAndViewQueues();
                    Assert.assertFalse(statement, securityContext.isAlterPending());
                    // the compile, and the one after the replacement
                    Assert.assertEquals(statement, 2, securityContext.takeCheckCount());
                    Assert.assertEquals(statement, "{x=[a, ts2], y=[c, ts]}", dependenciesOf("v"));
                    try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                        assertQuery("DECLARE @c := ts SELECT * FROM v")
                                .withContext(denyContext)
                                .noLeakCheck()
                                .failsWith("permission denied [table=x, columns=ts]");
                    }
                    // the next statement starts with x as it was, and x2 of the same metadata version
                    execute("DROP VIEW v");
                    execute("RENAME TABLE x TO x2");
                    execute("RENAME TABLE x_replaced TO x");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyOfTableReplacedWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // x2 takes the name of x as the compile checks whether y is visible, after it read the columns of x and
            // planned a read of ts, the timestamp of x the ASOF JOIN requires. Generating the plan then finds x out of
            // date, and the statement compiles the SELECT again, so the view lists no column of x only the plan
            // before the replacement read, and a reader that overrides @c does not read ts.
            final String viewSql = "DECLARE OVERRIDABLE @c := a SELECT t.v, p.c FROM (SELECT k, @c AS v FROM x) t ASOF JOIN (SELECT * FROM y) p";
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String statement : new String[]{"CREATE VIEW", "ALTER VIEW"}) {
                    // The table that takes the name of x: its designated timestamp is ts2, and ts is another
                    // column. It has a column x does not, so its metadata version differs from that of x, and
                    // a plan of x finds it out of date.
                    execute("CREATE TABLE x2 (ts TIMESTAMP, ts2 TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts2) PARTITION BY DAY WAL");
                    execute("ALTER TABLE x2 ADD COLUMN e INT");
                    execute("INSERT INTO x2 VALUES (10, 0, 'k1', 1, 2, 3), (3_600_000_010, 3_600_000_000, 'k1', 3, 4, 5)");
                    drainWalQueue();
                    if (statement.equals("ALTER VIEW")) {
                        execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))");
                        drainWalAndViewQueues();
                    }
                    // the statement compiles the SELECT once, see testViewCompiledAgainForReadsPlannedOtherwise()
                    securityContext.alterAtCheck(0, "RENAME TABLE x TO x_replaced", "RENAME TABLE x2 TO x");
                    execute(statement + " v AS (" + viewSql + ")", context);
                    drainWalAndViewQueues();
                    Assert.assertFalse(statement, securityContext.isAlterPending());
                    Assert.assertEquals(statement, "{x=[a, ts2], y=[c, ts]}", dependenciesOf("v"));
                    try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                        assertQuery("DECLARE @c := ts SELECT * FROM v")
                                .withContext(denyContext)
                                .noLeakCheck()
                                .failsWith("permission denied [table=x, columns=ts]");
                    }
                    // the next statement starts with x as it was
                    execute("DROP VIEW v");
                    execute("DROP TABLE x");
                    execute("RENAME TABLE x_replaced TO x");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyOfTableSwappedBackBeforeThePlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the table that takes the name of x for a while: its designated timestamp is b, a column of x the view
            // does not read
            execute("CREATE TABLE x2 (b TIMESTAMP, k SYMBOL, a LONG) TIMESTAMP(b) PARTITION BY DAY WAL");
            execute("INSERT INTO x2 VALUES (0, 'k1', 1), (3_600_000_000, 'k1', 3)");
            drainWalQueue();
            // x2 takes the name of x as the compile checks whether y is visible, after it read the columns of x, and
            // gives the name back as the compile after it checks y, after it read the columns of x2, with b as the
            // timestamp the ASOF JOIN requires. Generating each plan finds that the table it was bound on no longer
            // has the name of x, by its id: the statement compiles the SELECT a third time, the view lists no column
            // only x2 read, and a reader that overrides @c does not read b.
            final String viewSql = "DECLARE OVERRIDABLE @c := a SELECT t.v, p.c FROM (SELECT k, @c AS v FROM x) t ASOF JOIN (SELECT * FROM y) p";
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String statement : new String[]{"CREATE VIEW", "ALTER VIEW"}) {
                    if (statement.equals("ALTER VIEW")) {
                        execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))");
                        drainWalAndViewQueues();
                    }
                    securityContext.alterAtCheck(0, "RENAME TABLE x TO x_held", "RENAME TABLE x2 TO x");
                    securityContext.alterAtCheck(1, "RENAME TABLE x TO x2", "RENAME TABLE x_held TO x");
                    execute(statement + " v AS (" + viewSql + ")", context);
                    drainWalAndViewQueues();
                    Assert.assertFalse(statement, securityContext.isAlterPending());
                    // the compile, the one after the replacement, and the one after the swap back
                    Assert.assertEquals(statement, 3, securityContext.takeCheckCount());
                    Assert.assertEquals(statement, "{x=[a, ts], y=[c, ts]}", dependenciesOf("v"));
                    try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                        assertQuery("DECLARE @c := b SELECT * FROM v")
                                .withContext(denyContext)
                                .noLeakCheck()
                                .failsWith("permission denied [table=x, columns=b]");
                    }
                    execute("DROP VIEW v");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyOfViewAlteredWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW vv AS (SELECT ts, k, c, d FROM y)");
            drainWalAndViewQueues();
            // vv changes as the compile checks whether x is visible, after it parsed the old definition of vv. The
            // statement finds vv out of date once it generated the plan, so it compiles the SELECT again: the view
            // lists what vv reads now. In the first change vv reads c of y as d too, so the view no longer lists d. In
            // the second one vv gains a PIVOT IN sub-query, which the compile after the change runs.
            final String viewSql = "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM vv) p";
            final String[][] changes = {
                    {"SELECT ts, k, c, c d FROM y", "{vv=[], x=[a], y=[c]}"},
                    {
                            "SELECT y.ts, y.k, y.c, y.d FROM y CROSS JOIN ((SELECT k, c FROM y) PIVOT (sum(c) FOR k IN (SELECT DISTINCT k FROM y))) pv",
                            "{vv=[], x=[a], y=[c, k]}"
                    }
            };
            final AlteringSecurityContext securityContext = new AlteringSecurityContext("x");
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String[] change : changes) {
                    for (String statement : new String[]{"CREATE VIEW", "ALTER VIEW"}) {
                        final String message = statement + ", vv: " + change[0];
                        if (statement.equals("ALTER VIEW")) {
                            execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))");
                            drainWalAndViewQueues();
                        }
                        securityContext.alterAtCheck(0, "ALTER VIEW vv AS (" + change[0] + ")");
                        execute(statement + " v AS (" + viewSql + ")", context);
                        drainWalAndViewQueues();
                        Assert.assertFalse(message, securityContext.isAlterPending());
                        // the compile, then the one after the change
                        Assert.assertEquals(message, 2, securityContext.takeCheckCount());
                        Assert.assertEquals(message, change[1], dependenciesOf("v"));
                        assertQuery("SELECT * FROM v")
                                .noLeakCheck()
                                .inferTimestamp()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns("""
                                        a\tmx
                                        1\t7
                                        3\t7
                                        """);
                        // the next statement starts with vv as it was
                        execute("DROP VIEW v");
                        execute("ALTER VIEW vv AS (SELECT ts, k, c, d FROM y)");
                        drainWalAndViewQueues();
                    }
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyOverNestedSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that names only w gives p the constant w alone, which reads nothing of the sub-query under p, so
            // the plan computes every column the SELECT list of that sub-query reads. A read that names only a keeps p
            // whole, which reads k of the sub-query.
            assertReads(
                    "SELECT x.a, p.k, p.w FROM x CROSS JOIN (SELECT k, 0 AS w FROM (SELECT k, c, d FROM y)) p",
                    "{x=[a], y=[k]}",
                    "SELECT w FROM v", "SELECT a, w FROM v", "SELECT a FROM v"
            );
            assertReads(
                    "SELECT x.a, p.k, p.w FROM x CROSS JOIN (SELECT k, 0 AS w FROM (SELECT * FROM y)) p",
                    "{x=[a], y=[k]}",
                    "SELECT w FROM v", "SELECT a, w FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @w := 0 SELECT x.a, p.k, p.w FROM x CROSS JOIN (SELECT k, @w AS w FROM (SELECT k, c, d FROM y)) p",
                    "DECLARE @w := c SELECT * FROM v",
                    "permission denied [table=y, columns=c]"
            );
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_cross AS (SELECT x.ts, x.a, p.c FROM x CROSS JOIN (SELECT * FROM y LIMIT 1) p)");
            execute("CREATE VIEW v_asof AS (SELECT x.ts, x.a, q.c FROM x ASOF JOIN (SELECT * FROM y) q)");
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v_altered AS (SELECT x.ts, x.a, p.c FROM x CROSS JOIN (SELECT * FROM y LIMIT 1) p)");
            drainWalAndViewQueues();

            // A read that names none of the columns of the sub-query reads the column y gains. The views differ
            // in size and random access, which the read infers.
            execute("ALTER TABLE y ADD COLUMN e INT");
            execute("INSERT INTO y VALUES (7_200_000_000, 'k2', 9, 10, 42)");
            drainWalAndViewQueues();
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String viewName : new String[]{"v_cross", "v_asof", "v_altered"}) {
                    assertQuery("SELECT ts, a FROM " + viewName)
                            .withContext(context)
                            .noLeakCheck()
                            .timestamp("ts")
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    ts\ta
                                    1970-01-01T00:00:00.000000Z\t1
                                    1970-01-01T01:00:00.000000Z\t3
                                    """);
                }
            }
        });
    }

    @Test
    public void testSubQueryJoinedWithoutKeyWithPivotInSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE z (ts TIMESTAMP, zk SYMBOL, zd LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO z VALUES (0, 'k1', 6), (3_600_000_000, 'k1', 8)");
            drainWalQueue();
            final String expectedRows = """
                    a\tk1
                    1\t12
                    3\t12
                    """;
            // Binding runs the PIVOT IN sub-query once, and the plan keeps the values it returned, so each statement
            // reads z once, and checks the read twice: as it compiles the sub-query, and as binding opens its cursor.
            final String viewSql = "SELECT x.a, pv.* FROM x CROSS JOIN ((SELECT k, c FROM y) PIVOT (sum(c) FOR k IN (SELECT zk FROM z))) pv";
            final ReadCountingSecurityContext securityContext = new ReadCountingSecurityContext("z");
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                forEachViewStatement(viewSql, context, statement -> {
                    // the plan of the view reads the values, not z
                    Assert.assertEquals(statement, "{x=[a], y=[c, k]}", dependenciesOf("v"));
                    Assert.assertEquals(statement, 2, securityContext.takeReadCount());
                    assertQuery("SELECT * FROM v")
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expectedRows);
                });
            }
            // With a PIVOT IN sub-query for each FOR column, and a SELECT that names the columns their values make,
            // which binding makes from the values. A filter the plan of a sub-query compiles to native code reads the
            // table as the plan compiles, see FilterFactoryGenerator.compileJit(), so these have none.
            final String viewSql2 = "SELECT x.a, pv.k1_6, pv.k1_8 FROM x CROSS JOIN ((SELECT k, c, d FROM y) PIVOT (sum(c) FOR k IN (SELECT zk FROM z) d IN (SELECT zd FROM z))) pv";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                forEachViewStatement(viewSql2, context, statement -> {
                    Assert.assertEquals(statement, "{x=[a], y=[c, d, k]}", dependenciesOf("v"));
                    Assert.assertEquals(statement, 4, securityContext.takeReadCount());
                    assertQuery("SELECT * FROM v")
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    a\tk1_6\tk1_8
                                    1\t5\t7
                                    3\t5\t7
                                    """);
                });
            }
            // A PIVOT IN sub-query that joins a sub-query without a key compiles as any query does.
            forEachViewStatement(
                    "SELECT x.a, pv.* FROM x CROSS JOIN ((SELECT k, c FROM y) PIVOT (sum(c) FOR k IN (SELECT p.k FROM x xx CROSS JOIN (SELECT k, c FROM y) p WHERE p.c > xx.a))) pv",
                    statement -> {
                        Assert.assertEquals(statement, "{x=[a], y=[c, k]}", dependenciesOf("v"));
                        assertQuery("SELECT * FROM v")
                                .noLeakCheck()
                                .inferTimestamp()
                                .inferRandomAccess()
                                .sizeMayVary()
                                .returns(expectedRows);
                    }
            );
        });
    }

    @Test
    public void testSubQueryKeptWholeByARead() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW vx AS (SELECT * FROM x)");
            drainWalAndViewQueues();
            // A read that names only outputs that read no column of the sub-query the FROM clause selects from alone,
            // such as count(), gives the sub-query no column, and its plan computes every column of its SELECT list:
            // the view reads those, and every column of a table a wildcard it keeps whole selects.
            assertReads("SELECT count() n, sum(a) s FROM (SELECT * FROM x)", "{x=[a]}", "SELECT n FROM v", "SELECT s FROM v");
            assertReads("SELECT count(*) n, sum(a) s FROM (SELECT * FROM x)", "{x=[a]}", "SELECT n FROM v");
            assertReads("SELECT count() n, sum(a) s FROM (SELECT a, b FROM x)", "{x=[a]}", "SELECT n FROM v", "SELECT s FROM v");
            assertReads("SELECT 1 one, a FROM (SELECT * FROM x)", "{x=[a]}", "SELECT one FROM v", "SELECT a FROM v");
            assertReads("SELECT count() n, sum(a) s FROM vx", "{vx=[], x=[a]}", "SELECT n FROM v");
            assertReads("WITH c AS (SELECT a, b FROM x) SELECT count() n, sum(a) s FROM c", "{x=[a]}", "SELECT n FROM v");
            // through a SELECT whose every column a read of the view can name
            assertReads("SELECT n, s FROM (SELECT count() n, sum(a) s FROM (SELECT * FROM x))", "{x=[a]}", "SELECT n FROM v");
            // The optimiser puts a SELECT of the columns the projection reads under a projection that computes an
            // expression. A read that names only the constant keeps that SELECT whole, and so gives the sub-query mx.
            assertReads("SELECT 1 one, p.mx FROM (SELECT max(c) mx, min(d) mn FROM y) p CROSS JOIN x", "{x=[], y=[c]}", "SELECT one FROM v", "SELECT mx FROM v");
            // a window function that reads no column, and a constant next to the timestamp of the view, which a read
            // that names neither needs
            assertReads("SELECT a, count() OVER () c FROM (SELECT * FROM x)", "{x=[a]}", "SELECT c FROM v", "SELECT a FROM v");
            assertReads("SELECT ts, 1 one, a FROM (SELECT * FROM x)", "{x=[a, ts]}", "SELECT one FROM v");
            // A key, a column every output reads, and the window of a window function, read the sub-query in every read.
            assertReads("SELECT k, count() n, sum(a) s FROM (SELECT * FROM x)", "{x=[a, k]}", "SELECT n FROM v");
            assertReads("SELECT a, b FROM (SELECT * FROM x)", "{x=[a, b]}", "SELECT a FROM v");
            assertReads(
                    "SELECT k, row_number() OVER (PARTITION BY k) rn, rank() OVER (ORDER BY a) r FROM (SELECT * FROM x)",
                    "{x=[a, k]}",
                    "SELECT rn FROM v", "SELECT r FROM v"
            );
            // A read that names only an output that reads a SELECT of the view and not the sub-query the SELECT joins
            // without a key leaves the sub-query without columns.
            assertReads(
                    "SELECT s.c1 o1, s.c2 o2, 1 o3 FROM (SELECT x.a + p.mx c1, x.b c2 FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p) s",
                    "{x=[a, b], y=[c]}",
                    "SELECT o2 FROM v", "SELECT o3 FROM v"
            );
            // A read that names only n keeps the SELECT whole, u included, which gives the sub-query mn, and one that
            // names only t2 gives the SELECT c2 alone, and keeps the sub-query whole, fk included.
            assertReads(
                    "SELECT count() n, sum(s.c1) t1, sum(s.c2) t2 FROM (SELECT x.a + p.mx c1, x.b c2, p.mn u FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn, first(k) fk FROM y) p) s",
                    "{x=[a, b], y=[c]}",
                    "SELECT n FROM v", "SELECT t1 FROM v", "SELECT t2 FROM v"
            );
            // A read that names only outputs that read no column of that SELECT keeps the SELECT whole, and so gives
            // the sub-query the columns its SELECT list reads: no read keeps the sub-query whole, and none reads d.
            assertReads(
                    "SELECT s.o1, 1 o2 FROM (SELECT x.a + p.mx o1 FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p) s",
                    "{x=[a], y=[c]}",
                    "SELECT o2 FROM v", "SELECT o1 FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @m := c SELECT s.o1, 1 o2 FROM (SELECT x.a + p.mx o1 FROM x CROSS JOIN (SELECT max(@m) mx, min(d) mn FROM y) p) s",
                    "DECLARE @m := d SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
            // A read that names only t computes m1, which m2 reads, so every read gives the SELECT * the column v, and
            // no read keeps the SELECT * whole: the view reads a of x, and b for u, which a read that names only n
            // computes as it keeps the SELECT of m1 whole.
            assertReads(
                    "SELECT count() n, sum(m2) t FROM (SELECT v + 1 m1, m1 * 2 m2, w u FROM (SELECT * FROM (SELECT a v, b w, ts, k FROM x) CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y)))",
                    "{x=[a], y=[]}",
                    "SELECT n FROM v", "SELECT t FROM v"
            );
            // and a read that names only t gives no column to the sub-query only u reads
            assertReads(
                    "SELECT count() n, sum(m2) t, sum(u) tu FROM (SELECT x.a + 1 m1, m1 * 2 m2, p.mx u FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p)",
                    "{x=[a], y=[c]}",
                    "SELECT n FROM v", "SELECT t FROM v", "SELECT tu FROM v"
            );
        });
    }

    @Test
    public void testSubQueryKeptWholeByAReadReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The SELECT names every column the wildcard under it selects, and an output that reads no column. A read
            // that names only that output keeps the sub-query whole, which reads the columns x gains later too.
            final String constantSql = "SELECT 'c' src, ts, k, a, b FROM (SELECT * FROM x)";
            execute("CREATE VIEW v_created AS (" + constantSql + ")");
            execute("CREATE VIEW v_cte AS (WITH s AS (SELECT * FROM x) SELECT 'c' src, ts, k, a, b FROM s)");
            execute("CREATE VIEW v_window AS (SELECT ts, k, a, b, row_number() OVER () rn FROM (SELECT * FROM x))");
            execute("CREATE VIEW x_all AS (SELECT * FROM x)");
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            execute("CREATE VIEW v_replaced AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            execute("CREATE VIEW v_inner AS (SELECT 'c' src, ts, k, a, b FROM x_all)");
            execute("ALTER VIEW v_altered AS (" + constantSql + ")");
            execute("CREATE OR REPLACE VIEW v_replaced AS (" + constantSql + ")");
            drainWalAndViewQueues();
            final String[] viewNames = {"v_created", "v_cte", "v_window", "v_inner", "v_altered", "v_replaced"};
            for (String viewName : viewNames) {
                final String expectedDependencies = "v_inner".equals(viewName) ? "{x=[a, b, k, ts], x_all=[]}" : "{x=[a, b, k, ts]}";
                Assert.assertEquals(viewName, expectedDependencies, dependenciesOf(viewName));
            }

            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String viewName : viewNames) {
                    final boolean isWindow = "v_window".equals(viewName);
                    assertQuery(isWindow ? "SELECT max(rn) FROM v_window" : "SELECT DISTINCT src FROM " + viewName)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(isWindow ? "max\n3\n" : "src\nc\n");
                }
            }
        });
    }

    @Test
    public void testSubQueryKeptWholeByAReadThroughFilterThatNamesNoColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW vx AS (SELECT * FROM x)");
            drainWalAndViewQueues();
            // The optimiser keeps a filter that names no column above the sub-query, in a model with no SELECT list. A
            // read that names only outputs that read no column gives that model no column, and so leaves the sub-query
            // without columns too.
            final String flagSql = "DECLARE OVERRIDABLE @f := true SELECT 1 one, a FROM (SELECT * FROM x) WHERE @f";
            assertReads(flagSql, "{x=[a]}", "SELECT one FROM v", "SELECT one, count() FROM v", "SELECT a FROM v");
            assertReads("SELECT 1 one, a FROM (SELECT * FROM x) WHERE 1 = 1", "{x=[a]}", "SELECT one FROM v");
            assertReads("DECLARE OVERRIDABLE @f := true SELECT 1 one, a FROM (SELECT * FROM x) WHERE @f AND b > 2", "{x=[a, b]}", "SELECT one FROM v");
            assertReads("DECLARE OVERRIDABLE @f := true SELECT count() n, sum(a) s FROM (SELECT * FROM x) WHERE @f", "{x=[a]}", "SELECT n FROM v");
            assertReads("DECLARE OVERRIDABLE @f := true WITH c AS (SELECT * FROM x) SELECT 1 one, a FROM c WHERE @f", "{x=[a]}", "SELECT one FROM v");
            assertReads("SELECT 1 one, a FROM vx WHERE 1 = 1", "{vx=[], x=[a]}", "SELECT one FROM v");
            assertReads("SELECT 1 one, a FROM (SELECT a, b FROM x UNION ALL SELECT c, d FROM y) WHERE 1 = 1", "{x=[a], y=[c]}", "SELECT one FROM v");
            // a filter the optimiser cannot move under the LIMIT gives the sub-query the column it names in every read
            assertReads("SELECT 1 one, b FROM (SELECT * FROM x LIMIT 5) WHERE a > 0", "{x=[a, b]}", "SELECT one FROM v");
            // A read that groups by the constant drops the ORDER BY of the sub-query, and so keeps the sub-query whole.
            // The reads assertDependenciesScanned() runs keep the order, so they do not scan what this one does.
            assertReads(false, "SELECT a + 1 ap, 1 one FROM (SELECT * FROM x ORDER BY b) WHERE 1 = 1", "{x=[a, b]}", "SELECT one, count() FROM v");
            // a read that sets the variable and names only one scans no column of x
            assertReads(flagSql, "{x=[a]}", "DECLARE @f := true SELECT one FROM v");
            assertOverrideDenied(flagSql, "DECLARE @f := b > 2 SELECT one FROM v", "permission denied [table=x, columns=b]");
        });
    }

    @Test
    public void testSubQueryKeptWholeByReadOfOutputThatSharesColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that names only s gives the SELECT under the projection a alone, which leaves q without a column
            // and keeps it whole. The outputs t and s both read a, and t reads b too, which only q gives: s does not
            // need b, whatever the column a that t and s share serves.
            assertReads(
                    "SELECT t, s, 1 one FROM (SELECT a + b t, a + a s FROM (SELECT p.a, q.b FROM (SELECT * FROM x) p CROSS JOIN (SELECT * FROM x) q))",
                    "{x=[a, b]}",
                    "SELECT s FROM v", "SELECT t FROM v", "SELECT one FROM v"
            );
        });
    }

    @Test
    public void testSubQueryKeptWholeByReadOfUnionBranchConstant() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that names only four keeps the set operation whole. A read that names only a gives its later
            // branch the constant 1 alone, and so leaves the sub-query of that branch without columns.
            assertReads(
                    "SELECT u.a, u.b, 4 four FROM (SELECT a, b FROM x UNION ALL SELECT 1, c FROM (SELECT c, d FROM y)) u",
                    "{x=[a, b], y=[c]}",
                    "SELECT a FROM v", "SELECT DISTINCT a FROM v", "SELECT four FROM v", "SELECT b FROM v"
            );
            assertReads(
                    "SELECT u.a, u.b, 'src' src FROM (SELECT a, b FROM x UNION ALL SELECT 1, c FROM (SELECT * FROM y)) u",
                    "{x=[a, b], y=[c]}",
                    "SELECT a FROM v", "SELECT src FROM v"
            );
            assertReads(
                    "WITH u AS (SELECT a, b FROM x UNION ALL SELECT 1, c FROM (SELECT * FROM y)) SELECT a, b, lower('T') t FROM u",
                    "{x=[a, b], y=[c]}",
                    "SELECT a FROM v"
            );
        });
    }

    @Test
    public void testSubQueryKeptWholePastWorkLimitByNoRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w_chain (ts TIMESTAMP, c1 LONG, c2 LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w_chain VALUES (0, 1, 2)");
            drainWalQueue();
            // Every read of the view needs every column of the SELECT DISTINCT of the second branch, so it gives the
            // sub-query b1, and no read scans c2, however many columns the first branch chains. The view lends no form
            // of c2. The sub-query names c2, though, which a read of the SELECT itself needs the permission on, so a
            // principal that may not read c2 records neither view.
            final String subQuery = "SELECT c1 b1, c2 + 1 e FROM w_chain";
            final String viewSql5 = chainedColumnsUnion(5, "SELECT DISTINCT", "1", subQuery);
            final String viewSql1000 = chainedColumnsUnion(1000, "SELECT DISTINCT", "1", subQuery);
            assertReads(viewSql5, "{w_chain=[c1]}", "SELECT one FROM v", "SELECT count() FROM v");
            assertReads(false, viewSql1000, "{w_chain=[c1]}", "SELECT one FROM v", "SELECT count() FROM v");
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("w_chain", "c2"), bindVariableService, null, -1, null)) {
                assertViewStatementsDenied(viewSql5, context, "permission denied [table=w_chain, column=c2]");
                assertViewStatementsDenied(viewSql1000, context, "permission denied [table=w_chain, column=c2]");
            }
        });
    }

    @Test
    public void testSubQueryNotKeptWholeByAReadFilteringOutputThatReadsNoColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A filter on an output the SELECT computes without reading a column stays with that SELECT, which applies
            // it to the computed output and gives the model under it no column of the same name. So a read that filters
            // on such an output gives the model under it what a read that names the output gives it: a GROUP BY still
            // computes its aggregate, and the sub-query under it gets the column the aggregate reads.
            assertReads(
                    "SELECT 'all' bucket, max(a) mx FROM (SELECT * FROM x) GROUP BY bucket",
                    "{x=[a]}",
                    "SELECT bucket FROM v WHERE bucket = 'all'", "SELECT count() FROM v WHERE bucket = 'all'", "SELECT bucket FROM v"
            );
            assertReads(
                    "SELECT 'all' bucket, max(a) mx FROM (SELECT a, b FROM x) GROUP BY 1",
                    "{x=[a]}",
                    "SELECT 1 FROM v WHERE bucket IS NOT NULL"
            );
            assertReads(
                    "SELECT bucket, mx FROM (SELECT 'all' bucket, max(a) mx FROM (SELECT * FROM x) GROUP BY bucket)",
                    "{x=[a]}",
                    "SELECT bucket FROM v WHERE bucket = 'all'"
            );
            // A key the GROUP BY computes from no column, unlike a constant, is one a read that names it alone gives
            // the GROUP BY alone, which then computes no aggregate and keeps the sub-query whole: the view lends every
            // column of x to such reads. A filter on the key gives the GROUP BY no more.
            assertReads(
                    "WITH s AS (SELECT * FROM x) SELECT lower('ALL') lc, max(a) mx FROM s GROUP BY lc",
                    "{x=[a]}",
                    "SELECT count() FROM v WHERE lc IS NOT NULL", "SELECT lc FROM v"
            );
            // A read that names only src gives the SELECT under the one that computes it no column, so that SELECT
            // computes each of its columns, b included, and a filter on src does no more.
            assertReads(
                    "SELECT 'k' src, a FROM (SELECT 'k' src, a, b FROM (SELECT * FROM x))",
                    "{x=[a]}",
                    "SELECT src FROM v WHERE src = 'k'", "SELECT src FROM v"
            );
            // a key that reads the sub-query gives it a column in every read
            assertReads(
                    "SELECT 'all' bucket, k, max(a) mx FROM (SELECT * FROM x) GROUP BY bucket, k",
                    "{x=[a, k]}",
                    "SELECT bucket FROM v WHERE bucket = 'all'"
            );
        });
    }

    @Test
    public void testSubQueryOrderedAgainByTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The view orders the rows of the sub-query again, so its plan, and the plan of a read of the view on its
            // own, drops the ORDER BY of the sub-query. A read that joins the view to something before it keeps it,
            // and scans b, which the view lends to the reads that set none of its variables.
            final String viewSql = "SELECT k, a FROM (SELECT * FROM x ORDER BY b) ORDER BY k";
            assertReads(
                    viewSql,
                    "{x=[a, b, k]}",
                    "SELECT count() FROM v u CROSS JOIN v w",
                    "SELECT u.a FROM v u JOIN v w ON (k)",
                    "SELECT u.a, w.a FROM v u LEFT JOIN v w ON (k)",
                    "SELECT count() FROM long_sequence(2) CROSS JOIN v"
            );
            assertReads(
                    "WITH s AS (SELECT k, a FROM x ORDER BY b) SELECT k, a FROM s ORDER BY k",
                    "{x=[a, b, k]}",
                    "SELECT count() FROM v u CROSS JOIN v w"
            );
            // The plan of the view keeps the ORDER BY of the sub-query, and reads b with every value of @a, so the
            // view lends b to a read that sets @a too.
            assertReads(
                    "DECLARE OVERRIDABLE @a := a " + viewSql.replace("SELECT k, a FROM (", "SELECT k, @a AS a FROM ("),
                    "{x=[a, b, k]}",
                    "DECLARE @a := b SELECT * FROM v"
            );
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @a := a " + viewSql.replace("SELECT k, a FROM (", "SELECT k, @a AS a FROM ("),
                    "DECLARE @a := ts SELECT * FROM v",
                    "permission denied [table=x, columns=ts]"
            );
        });
    }

    @Test
    public void testSubQueryReadingWholeRowsOfViewReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_rows AS (SELECT DISTINCT * FROM x)");
            execute("CREATE VIEW v_star AS (SELECT * FROM x)");
            execute("CREATE VIEW v_union AS (SELECT * FROM x UNION SELECT * FROM x)");
            execute("CREATE VIEW v_grouped AS (SELECT *, count() n FROM x)");
            drainWalAndViewQueues();
            // A sub-query of the view reads every column of x through a view whose wildcard its plan keeps whole: one
            // that compares or groups whole rows, or one the sub-query names no column of. So the view lends every
            // column of x, as it does when its FROM clause reads such a view, see
            // testViewReadingWholeRowsReadsColumnAddedLater(), and a principal with SELECT on the view only still reads
            // it once x gains a column.
            final String[] viewSqls = {
                    "SELECT c FROM y WHERE k IN (SELECT k FROM v_rows)",
                    "SELECT c FROM y WHERE (SELECT count() FROM v_star) > 0",
                    "SELECT c FROM y WHERE k IN (SELECT k FROM v_union)",
                    "SELECT c FROM y WHERE k IN (SELECT k FROM v_grouped)"
            };
            final String[] expectedDependencies = {
                    "{v_rows=[], x=[*], y=[c, k]}",
                    "{v_star=[], x=[], y=[c]}",
                    "{v_union=[], x=[*], y=[c, k]}",
                    "{v_grouped=[], x=[*], y=[c, k]}"
            };
            for (int i = 0; i < viewSqls.length; i++) {
                assertDependencies(viewSqls[i], expectedDependencies[i]);
            }
            // a sub-query that names a column of such a view reads only that column
            assertDependencies("SELECT c FROM y WHERE k IN (SELECT k FROM v_star)", "{v_star=[], x=[k], y=[c, k]}");
            // The new planner prunes f across all reads, so neither x nor k of y is scanned.
            assertReads(
                    "SELECT 1 one, c FROM (SELECT c, k IN (SELECT k FROM v_rows) f FROM y)",
                    "{v_rows=[], x=[], y=[c]}",
                    "SELECT count() FROM v"
            );

            for (int i = 0; i < viewSqls.length; i++) {
                execute("CREATE VIEW v" + i + " AS (" + viewSqls[i] + ")");
            }
            drainWalAndViewQueues();
            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (int i = 0; i < viewSqls.length; i++) {
                    assertQuery("SELECT * FROM v" + i)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    c
                                    5
                                    7
                                    """);
                }
            }
        });
    }

    @Test
    public void testTableReplacedByOneOfSameVersionWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTablesWithTwoTimestamps();
            // The SELECT scans x twice, and x2, of the metadata version of x, takes the name of x as the compile checks
            // whether y is visible, between the two scans. The first scan reads ts, the timestamp of x the ASOF JOIN
            // requires, and its id tells the plan that x changed under it, so the statement compiles the SELECT again,
            // where both scans read x2: the view lists no column only the old x had as its timestamp.
            final String viewSql = """
                    DECLARE OVERRIDABLE @c := a
                    SELECT t.v, u.c, w.b FROM (SELECT k, @c AS v FROM x) t ASOF JOIN y u ON (k) ASOF JOIN (SELECT k, b FROM x) w ON (k)
                    """;
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (String statement : new String[]{"CREATE VIEW", "ALTER VIEW"}) {
                    if (statement.equals("ALTER VIEW")) {
                        execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))");
                        drainWalAndViewQueues();
                    }
                    Assert.assertEquals(statement, metadataVersionOf("x"), metadataVersionOf("x2"));
                    securityContext.alterAtCheck(0, "RENAME TABLE x TO x_replaced", "RENAME TABLE x2 TO x");
                    execute(statement + " v AS (" + viewSql + ")", context);
                    drainWalAndViewQueues();
                    Assert.assertFalse(statement, securityContext.isAlterPending());
                    // one compile, twice
                    Assert.assertEquals(statement, 2, securityContext.takeCheckCount());
                    Assert.assertEquals(statement, "{x=[a, b, k, ts2], y=[c, k, ts]}", dependenciesOf("v"));
                    try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                        assertQuery("DECLARE @c := ts SELECT * FROM v")
                                .withContext(denyContext)
                                .noLeakCheck()
                                .failsWith("permission denied [table=x, columns=ts]");
                    }
                    execute("DROP VIEW v");
                    execute("RENAME TABLE x TO x2");
                    execute("RENAME TABLE x_replaced TO x");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testTableReplacedWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the table that takes the name of x: its designated timestamp is ts2, and ts is a plain column
            execute("CREATE TABLE x2 (ts LONG, ts2 TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts2) PARTITION BY DAY WAL");
            execute("INSERT INTO x2 VALUES (1, 0, 'k1', 1, 2), (2, 3_600_000_000, 'k1', 3, 4)");
            drainWalQueue();
            // CREATE VIEW plans a read of ts, the timestamp of x the ASOF JOIN requires, and x2 takes the name
            // of x as the statement authorizes that read. The statement compiles the SELECT again, into a plan
            // that reads ts2 instead, and the view lists no column only the first plan reads, so a reader that
            // overrides @c does not read ts.
            final String viewSql = "DECLARE OVERRIDABLE @c := a SELECT t.v, u.c FROM (SELECT k, @c AS v FROM x) t ASOF JOIN y u ON (k)";
            final TableReplacingSecurityContext securityContext = new TableReplacingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                securityContext.replaceTableOnce();
                execute("CREATE VIEW v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
                Assert.assertFalse(securityContext.isReplacementPending());
            }
            assertViewDependencies(viewSql, "{x=[a, k, ts2], y=[c, k, ts]}", null, "CREATE VIEW");
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("DECLARE @c := ts SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .failsWith("permission denied [table=x, columns=ts]");
            }
        });
    }

    @Test
    public void testTemporalJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a temporal join reads the timestamps of both sides, whether the SELECT names them or not
            assertDependencies("SELECT t.a, u.c FROM x t ASOF JOIN y u ON (k)", "{x=[a, k, ts], y=[c, k, ts]}");
            assertDependencies("SELECT t.a, u.c FROM x t LT JOIN y u ON (k)", "{x=[a, k, ts], y=[c, k, ts]}");
            assertDependencies("SELECT t.a, u.c FROM x t SPLICE JOIN y u ON (k)", "{x=[a, k, ts], y=[c, k, ts]}");
            // a sub-query on either side of a temporal join reads the timestamp its SELECT does not name
            assertDependencies("SELECT t.a, u.c FROM x t ASOF JOIN (SELECT k, c FROM y) u ON (k)", "{x=[a, k, ts], y=[c, k, ts]}");
            assertDependencies("SELECT t.k, t.a FROM x t SPLICE JOIN (SELECT k, c FROM y) u ON (k)", "{x=[a, k, ts], y=[k, ts]}");
            assertDependencies("SELECT t.a, u.c FROM (SELECT k, a FROM x) t ASOF JOIN y u ON (k)", "{x=[a, k, ts], y=[c, k, ts]}");
            // The first table in join order provides the timestamp of a temporal join after an inner one, and
            // the table joined to it by the inner join reads none, whether the temporal join comes after it
            // or before it.
            execute("CREATE TABLE z (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO z VALUES (0, 'k1', 9), (3_600_000_000, 'k1', 10)");
            drainWalQueue();
            assertDependencies(
                    "SELECT t.a, u.c, w.v FROM x t JOIN y u ON (k) ASOF JOIN z w ON (k)",
                    "{x=[a, k, ts], y=[c, k], z=[k, ts, v]}"
            );
            assertDependencies(
                    "SELECT t.a, w.v, u.c FROM x t ASOF JOIN z w ON (k) JOIN y u ON (k)",
                    "{x=[a, k, ts], y=[c, k], z=[k, ts, v]}"
            );
        });
    }

    @Test
    public void testUnionWithLimitReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE y (ts TIMESTAMP, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES (0, 7, 11)");
            execute("INSERT INTO y VALUES (0, 7, 13)");
            drainWalQueue();
            execute("CREATE VIEW v_named AS (SELECT a FROM (SELECT ts, a, b FROM x UNION SELECT ts, a, b FROM y LIMIT 1))");
            drainWalAndViewQueues();
            // Every input has a=7, so the single result does not depend on UNION's iteration order.
            final String expected = "a\n7\n";
            forEachViewStatement("SELECT a FROM (SELECT * FROM x UNION SELECT * FROM y LIMIT 1)", statement -> {
                try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                    assertQuery("SELECT a FROM x").withContext(context).noLeakCheck()
                            .failsWith("permission denied [table=x, columns=a]");
                    assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().noRandomAccess().returns(expected);
                    final int columnCount;
                    try (TableReader reader = engine.getReader("x")) {
                        columnCount = reader.getMetadata().getColumnCount();
                    }
                    final String column = "extra" + columnCount;
                    // Both UNION branches must grow compatibly. Existing rows get NULL in the new column.
                    execute("ALTER TABLE x ADD COLUMN " + column + " INT");
                    execute("ALTER TABLE y ADD COLUMN " + column + " INT");
                    execute("INSERT INTO x (ts, a, b, " + column + ") VALUES (" + columnCount + ", 7, 17, 19)");
                    execute("INSERT INTO y (ts, a, b, " + column + ") VALUES (" + columnCount + ", 7, 23, 29)");
                    drainWalAndViewQueues();
                    assertQuery("SELECT * FROM v").noLeakCheck().noRandomAccess().returns(expected);
                    assertQuery("SELECT * FROM v_named").withContext(context).noLeakCheck().noRandomAccess().returns(expected);
                    assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().noRandomAccess().returns(expected);
                    Assert.assertTrue(statement, getViewDefinition("v").getDependencies().get("x").contains("*"));
                    Assert.assertTrue(statement, getViewDefinition("v").getDependencies().get("y").contains("*"));
                    Assert.assertFalse(getViewDefinition("v_named").getDependencies().get("x").contains("*"));
                    Assert.assertFalse(getViewDefinition("v_named").getDependencies().get("y").contains("*"));
                }
            });
        });
    }

    @Test
    public void testUnnarrowedNestedWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The optimiser keeps every column of a sub-query whose columns the query above it names none of,
            // and of the left side of a LATERAL join, so the view reads every column the wildcard in such a
            // sub-query selects, including one the table gains later.
            assertDependencies("SELECT count() FROM (SELECT * FROM x)", "{x=[]}");
            assertDependencies("SELECT count() FROM (SELECT * FROM (SELECT * FROM x))", "{x=[]}");
            assertDependencies("SELECT count() FROM (SELECT * FROM x) WHERE a > 0", "{x=[a]}");
            assertDependencies("SELECT 1 AS one FROM (SELECT * FROM x)", "{x=[]}");
            assertDependencies("SELECT count() FROM (SELECT *, a + 1 AS a1 FROM x)", "{x=[]}");
            assertDependencies("SELECT count() FROM (SELECT x.* FROM x JOIN y ON (k))", "{x=[k], y=[k]}");
            assertDependencies("WITH c AS (SELECT * FROM x) SELECT count() FROM c", "{x=[]}");
            assertDependencies(
                    "SELECT count() FROM (SELECT * FROM x UNION ALL SELECT * FROM y)",
                    "{x=[], y=[]}"
            );
            assertDependencies("SELECT y.c FROM y CROSS JOIN (SELECT * FROM x)", "{x=[], y=[c]}");
            // The PIVOT filters the rows of the SELECT under it on the values of count, which that SELECT computes from
            // no column of the sub-query under it. The sub-query gives its rows, for which the view reads the
            // designated timestamp of x, and no other column.
            assertDependencies(
                    "SELECT * FROM (SELECT count() FROM (SELECT * FROM x)) PIVOT (sum(count) FOR count IN (1))",
                    "{x=[]}"
            );
            assertDependencies(
                    "SELECT t.a, l.c FROM (SELECT * FROM x) t CROSS JOIN LATERAL (SELECT c, k FROM y u WHERE u.k = t.k LIMIT 1) l",
                    "{x=[a, k], y=[c, k]}"
            );
            execute("CREATE VIEW v_star AS (SELECT * FROM x)");
            drainWalAndViewQueues();
            assertDependencies("SELECT count() FROM v_star", "{v_star=[], x=[]}");

            // a SELECT list that names its columns, every one of them included, reads no column added later
            assertDependencies("SELECT count() FROM (SELECT ts, k, a, b FROM (SELECT * FROM x))", "{x=[]}");
            assertDependencies("SELECT count() FROM (SELECT a, b FROM x)", "{x=[]}");
        });
    }

    @Test
    public void testUnnarrowedNestedWildcardOfSelfJoinedTableAlteredBetweenItsScans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The sub-query scans x twice, and its wildcard selects the first scan only. x gains a column after
            // the optimiser has read the columns of that scan and before it reads those of x2. The attempt checks
            // its "*" against the columns of the scan the wildcard selects, which the plan reads, and not against
            // the columns x has by then; code generation then finds the plan out of date, and the statement
            // compiles the SELECT again on the new metadata.
            assertWildcardKeptWhileTableAltered(
                    "SELECT count() FROM (SELECT x.* FROM x CROSS JOIN y CROSS JOIN x x2)",
                    """
                            count
                            8
                            """
            );
        });
    }

    @Test
    public void testUnnarrowedNestedWildcardOfTableAlteredBetweenItsScans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The view scans x twice. x gains a column after the optimiser has read the columns of the scan
            // under the wildcard and before it reads those of the other scan, which reads none of the added
            // column. The attempt checks its "*" against the columns of the scan under the wildcard, which the
            // plan reads, and not against the columns x has by then; code generation then finds the plan out of
            // date, and the statement compiles the SELECT again on the new metadata.
            assertWildcardKeptWhileTableAltered(
                    "SELECT count() FROM (SELECT * FROM x) CROSS JOIN y CROSS JOIN (SELECT a FROM x)",
                    """
                            count
                            8
                            """
            );
        });
    }

    @Test
    public void testUnnarrowedNestedWildcardOfTableAlteredWhileViewCompiles() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // x gains a column after the optimiser has read its columns and before the statement records the
            // dependencies, as it does when an ALTER TABLE commits while the view compiles. The plan, built
            // again on the new metadata, reads the added column, and the "*" the view records for x covers it.
            assertWildcardKeptWhileTableAltered(
                    "SELECT count() FROM (SELECT * FROM x) CROSS JOIN y",
                    """
                            count
                            4
                            """
            );
        });
    }

    @Test
    public void testUnnarrowedNestedWildcardReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_star AS (SELECT * FROM x)");
            execute("CREATE VIEW v_count AS (SELECT count() FROM (SELECT * FROM x) WHERE a > 1)");
            execute("CREATE VIEW v_cross AS (SELECT y.c FROM y CROSS JOIN (SELECT * FROM x))");
            execute("""
                    CREATE VIEW v_lateral AS (
                        SELECT t.a, l.c
                        FROM (SELECT * FROM x) t
                        CROSS JOIN LATERAL (SELECT c, k FROM y u WHERE u.k = t.k LIMIT 1) l
                    )
                    """);
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v_altered AS (SELECT count() FROM (SELECT * FROM x) WHERE a > 1)");
            execute("CREATE VIEW v_outer AS (SELECT count() FROM v_star)");
            drainWalAndViewQueues();

            // each view reads the column x gains, and a principal with SELECT on the view only still reads it
            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String viewName : new String[]{"v_count", "v_altered"}) {
                    assertQuery("SELECT * FROM " + viewName)
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    2
                                    """);
                }
                assertQuery("SELECT * FROM v_outer")
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                3
                                """);
                assertQuery("SELECT * FROM v_cross ORDER BY c")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c
                                5
                                5
                                5
                                7
                                7
                                7
                                """);
                assertQuery("SELECT * FROM v_lateral ORDER BY a")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tc
                                1\t5
                                3\t5
                                """);
            }
        });
    }

    @Test
    public void testViewCompiledAgainForReadsPlannedOtherwise() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            // Each compile of the SELECT checks once whether y is visible. CREATE VIEW and ALTER VIEW compile it once:
            // no read of the view scans a column the plan of its SELECT does not, as the new planner gives a sub-query
            // a read needs no column of no column and keeps an ORDER BY for every read that keeps it for one, and the
            // plan CREATE VIEW generates is the plan of the SELECT as a query of its own, whose metadata the view
            // records. A sub-query of an expression compiles as a query of its own too.
            final AlteringSecurityContext securityContext = new AlteringSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                final String[] viewSqls = {
                        "SELECT c FROM (SELECT c, d FROM y)",
                        "SELECT x.a, y.c FROM x CROSS JOIN y",
                        "SELECT x.a, p.mx FROM x JOIN (SELECT k, max(c) mx FROM y GROUP BY k) p ON (k)",
                        "SELECT t.mb, p.mx FROM (SELECT k, max(b) mb FROM x GROUP BY k) t JOIN (SELECT k, max(c) mx FROM y GROUP BY k) p ON (k)",
                        "SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx FROM y) p",
                        "SELECT x.a, p.c FROM x ASOF JOIN (SELECT * FROM y) p",
                        "SELECT count() n, max(c) m FROM (SELECT c, d FROM y)",
                        "SELECT 1 one, c FROM (SELECT * FROM y)",
                        "SELECT max(c) m FROM (SELECT c, d FROM y)",
                        "SELECT count() n FROM (SELECT c, d FROM y)",
                        "SELECT count() n, max(c) m FROM y",
                        "SELECT t.a, u.c FROM x t ASOF JOIN (SELECT k, c, ts FROM y ORDER BY ts) u ON (k)",
                        "SELECT t.a, u.c FROM x t ASOF JOIN (SELECT k, c, ts FROM y) u ON (k)",
                        "SELECT c FROM (SELECT c, d FROM y ORDER BY d) ORDER BY c",
                        "SELECT a FROM x WHERE a < (SELECT max(c) FROM (SELECT c, d FROM y ORDER BY d))",
                        "SELECT a FROM x WHERE a < (SELECT max(p.mx) FROM x CROSS JOIN (SELECT max(c) mx FROM y) p)",
                };
                for (int i = 0; i < viewSqls.length; i++) {
                    execute("CREATE VIEW v AS (" + viewSqls[i] + ")", context);
                    Assert.assertEquals(viewSqls[i], 1, securityContext.takeCheckCount());
                    execute("ALTER VIEW v_altered AS (" + viewSqls[i] + ")", context);
                    Assert.assertEquals(viewSqls[i], 1, securityContext.takeCheckCount());
                    execute("DROP VIEW v");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testViewCreatorNeedsColumnOnlyOtherReadsScan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // No read of the view scans d: a read that names outputs of the view but none of the sub-query p gives p
            // no column, and the new planner reads none for it. The SELECT names d, though, and a read of the SELECT
            // itself needs the permission on every column it names. Nothing opens the plan of the view as it is
            // recorded, so the statement checks that the principal that records the view may read d.
            final String viewSql = "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y) p";
            final String accessDenied = "permission denied [table=y, column=d]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("y", "d"), bindVariableService, null, -1, null)) {
                TestUtils.assertContains(denialOf("CREATE VIEW v AS (" + viewSql + ")", context), accessDenied);
                Assert.assertNull(engine.getTableTokenIfExists("v"));
                execute("CREATE VIEW v AS (SELECT c FROM y)", context);
                drainWalAndViewQueues();
                TestUtils.assertContains(denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
                TestUtils.assertContains(denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
                Assert.assertEquals("{y=[c]}", dependenciesOf("v"));
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("y", "c"), bindVariableService, null, -1, null)) {
                TestUtils.assertContains(denialOf("CREATE VIEW v AS (" + viewSql + ")", context), "permission denied [table=y, column=c]");
                Assert.assertNull(engine.getTableTokenIfExists("v"));
            }
            assertReads(viewSql, "{x=[a, ts], y=[c]}", "SELECT ts, a FROM v");
        });
    }

    @Test
    public void testViewCreatorNeedsColumnsItsSelectNames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, secret LONG)");
            execute("INSERT INTO t VALUES ('k1', 7), ('k2', 8)");
            // The count reads no column of the sub-query, so the plan of the SELECT scans no column of t, but the
            // SELECT names secret. A read of the SELECT itself needs the permission on secret, and so does the
            // principal that records it as a view.
            final String viewSql = "SELECT count() n FROM (SELECT secret FROM t)";
            final String accessDenied = "permission denied [table=t, column=secret]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("t", "secret"), bindVariableService, null, -1, null)) {
                assertQuery(viewSql).withContext(context).noLeakCheck().failsWith(accessDenied);
                assertViewStatementsDenied(viewSql, context, accessDenied);
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
            // A principal that may read secret records the view, which lends no column of t: no read of it scans one.
            assertReads(viewSql, "{t=[]}", "SELECT * FROM v");
        });
    }

    @Test
    public void testViewCreatorNeedsColumnsOfSubQueryInExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG)");
            execute("CREATE TABLE s (k SYMBOL, secret SYMBOL)");
            execute("INSERT INTO t VALUES ('k1', 7), ('k2', 8)");
            execute("INSERT INTO s VALUES ('a', 'k1')");
            execute("CREATE VIEW v_secret AS (SELECT secret FROM s)");
            drainWalAndViewQueues();
            // A sub-query of an expression reads its tables as the reader, so the principal that records the view
            // needs the permission on what each level of it reads, as a read of the SELECT itself does.
            final String[] viewSqls = {
                    "SELECT * FROM t WHERE k IN (SELECT secret FROM s)",
                    "WITH c AS (SELECT * FROM t WHERE k IN (SELECT secret FROM s)) SELECT * FROM c",
                    "SELECT * FROM t WHERE k IN (SELECT k FROM s WHERE k IN (SELECT secret FROM s))"
            };
            final String accessDenied = "permission denied [table=s, column=secret]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("s", "secret"), bindVariableService, null, -1, null)) {
                for (String viewSql : viewSqls) {
                    assertQuery(viewSql).withContext(context).noLeakCheck().failsWith(accessDenied);
                    assertViewStatementsDenied(viewSql, context, accessDenied);
                }
            }
            final String viewReadSql = "SELECT * FROM t WHERE k IN (SELECT secret FROM v_secret)";
            try (SqlExecutionContext context = denyViewSelectContext("v_secret")) {
                assertQuery(viewReadSql).withContext(context).noLeakCheck().failsWith("permission denied [view=v_secret]");
                assertViewStatementsDenied(viewReadSql, context, "permission denied [view=v_secret]");
            }
            // A principal that may read s records the view, which lends the columns of s the sub-query reads.
            assertDependencies(viewSqls[0], "{s=[secret], t=[*]}");
            assertReads(false, viewReadSql, "{s=[secret], t=[*], v_secret=[]}", "SELECT * FROM v");
        });
    }

    @Test
    public void testViewCreatorNeedsColumnOnlySubQueryReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A sub-query of an expression of the view reads y through the view, which lends it c, so the principal that
            // records the view has to be allowed to read c. Nothing opens the plan as the view is recorded, so the
            // statement checks it, see SqlUtil.ViewWildcardSources.authorizeOwnReads(). The sub-queries filter no rows,
            // so no filter of the plan opens a scan of y as it compiles.
            final String[] viewSqls = {
                    "SELECT a, a < (SELECT max(c) FROM y) f FROM x",
                    "SELECT a FROM x WHERE a < (SELECT max(c) FROM y)",
                    "WITH s AS (SELECT a, k FROM x WHERE a < (SELECT max(c) FROM y)) SELECT a FROM s",
                    "SELECT * FROM generate_series(1, (SELECT max(c) > 5 FROM y)::long + 1, 1)"
            };
            final String accessDenied = "permission denied [table=y, column=c]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("y", "c"), bindVariableService, null, -1, null)) {
                for (String viewSql : viewSqls) {
                    TestUtils.assertContains(viewSql, denialOf("CREATE VIEW v AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertNull(viewSql, engine.getTableTokenIfExists("v"));
                    execute("CREATE VIEW v AS (SELECT a FROM x)", context);
                    drainWalAndViewQueues();
                    TestUtils.assertContains(viewSql, denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
                    TestUtils.assertContains(viewSql, denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertEquals(viewSql, "{x=[a]}", dependenciesOf("v"));
                    execute("DROP VIEW v");
                    drainWalAndViewQueues();
                }
            }
        });
    }

    @Test
    public void testViewCreatorNeedsColumnsOfPlanThatScansNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_cols AS (SELECT k, a FROM x)");
            drainWalAndViewQueues();
            // The SAMPLE BY and the ASOF JOIN take ts, the designated timestamp of x, which v_cols lends to no read.
            // The filter is false by default, so the plan of the SELECT would scan nothing, while a read that sets @f
            // scans ts. The statement opens no cursor of the plan, and checks that the principal that records the view
            // may read ts, which the view lends to its readers, also when the SELECT reads x itself.
            final String[] viewSqls = {
                    "DECLARE OVERRIDABLE @f := false SELECT k, count() n FROM v_cols WHERE @f SAMPLE BY 1h",
                    "DECLARE OVERRIDABLE @f := false SELECT s.k, s.a, u.c FROM v_cols s ASOF JOIN y u WHERE @f",
                    "DECLARE OVERRIDABLE @f := false SELECT k, count() n FROM x WHERE @f SAMPLE BY 1h"
            };
            final String accessDenied = "permission denied [table=x, column=ts]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("x", "ts"), bindVariableService, null, -1, null)) {
                execute("CREATE VIEW v AS (SELECT k FROM v_cols)", context);
                drainWalAndViewQueues();
                for (String viewSql : viewSqls) {
                    TestUtils.assertContains(denialOf("CREATE VIEW v_empty AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertNull(engine.getTableTokenIfExists("v_empty"));
                    TestUtils.assertContains(denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
                    TestUtils.assertContains(denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertEquals("{v_cols=[], x=[k]}", dependenciesOf("v"));
                }
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            // A principal that may read ts records the view, which lends ts to the reads that set @f.
            assertReads(false, viewSqls[0], "{v_cols=[], x=[k, ts]}", "DECLARE @f := true SELECT * FROM v");
            assertReads(false, viewSqls[1], "{v_cols=[], x=[a, k, ts], y=[c, ts]}", "DECLARE @f := true SELECT * FROM v");
        });
    }

    @Test
    public void testViewCreatorNeedsNoSelectOnViewsOfViewItReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_cols AS (SELECT k, a FROM x)");
            execute("CREATE VIEW v_outer AS (SELECT k, a FROM v_cols)");
            drainWalAndViewQueues();
            // A read of v_outer reads x on the authority of v_outer, the view the read names, which lends the read the
            // columns v_cols lends to v_outer: the read needs no SELECT on v_cols. Neither does the principal that
            // records a view that reads v_outer, also when the plan of its SELECT scans nothing.
            final String viewSql = "DECLARE OVERRIDABLE @f := false SELECT k, a FROM v_outer WHERE @f";
            try (SqlExecutionContext context = denyViewSelectContext("v_cols")) {
                assertQuery("SELECT * FROM v_outer")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ta
                                k1\t1
                                k1\t3
                                """);
                execute("CREATE VIEW v AS (" + viewSql + ")", context);
                execute("ALTER VIEW v AS (" + viewSql + ")", context);
                execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
            }
            // every view the SELECT expands is a dependency of the view, and x the table the reads of the view read
            Assert.assertEquals("{v_cols=[], v_outer=[], x=[a, k]}", dependenciesOf("v"));
            // the reads that set @f read x through v, whose principal may read v_outer
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("DECLARE @f := true SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\ta
                                k1\t1
                                k1\t3
                                """);
            }
        });
    }

    @Test
    public void testViewCreatorNeedsSelectOnTableOfPlanThatReadsNoColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_cols AS (SELECT k, a FROM x)");
            drainWalAndViewQueues();
            // The scan of x counts its rows, and reads no column of it. The filter is false by default, so the plan of
            // the SELECT would scan nothing, while a read that sets @f counts the rows of x. The statement opens no
            // cursor of the plan, and checks that the principal that records the view may read x, as the open of the
            // scan does.
            final String viewSql = "DECLARE OVERRIDABLE @f := false SELECT count() n FROM x WHERE @f";
            final String accessDenied = "permission denied [table=x]";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new TableDenyingSecurityContext("x"), bindVariableService, null, -1, null)) {
                execute("CREATE VIEW v AS (SELECT c FROM y)", context);
                drainWalAndViewQueues();
                TestUtils.assertContains(denialOf("CREATE VIEW v_empty AS (" + viewSql + ")", context), accessDenied);
                Assert.assertNull(engine.getTableTokenIfExists("v_empty"));
                TestUtils.assertContains(denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
                TestUtils.assertContains(denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
                Assert.assertEquals("{y=[c]}", dependenciesOf("v"));
                // A scan of x through v_cols reads x on the authority of v_cols, and needs no permission on x.
                execute("CREATE VIEW v_lent AS (DECLARE OVERRIDABLE @f := false SELECT count() n FROM v_cols WHERE @f)", context);
                assertQuery("DECLARE @f := true SELECT * FROM v_lent")
                        .withContext(context)
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("n\n2\n");
                execute("DROP VIEW v");
                execute("DROP VIEW v_lent");
                drainWalAndViewQueues();
            }
            // A principal that may read x records the view, whose reads that set @f count the rows of x.
            assertReads(false, viewSql, "{x=[]}", "DECLARE @f := true SELECT * FROM v");
        });
    }

    @Test
    public void testViewCreatorNeedsSelectOnViewOfPlanThatScansNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_cols AS (SELECT k, a FROM x)");
            drainWalAndViewQueues();
            // The filter is false by default, so the plan of the SELECT would scan nothing, while a read that sets @f
            // reads x through v_cols, which lends the read its columns. The statement opens no cursor of the plan, and
            // checks that the principal that records the view may read v_cols, as the open of a scan through v_cols
            // does.
            final String[] viewSqls = {
                    "DECLARE OVERRIDABLE @f := false SELECT k, a FROM v_cols WHERE @f",
                    "DECLARE OVERRIDABLE @f := false SELECT k, count() n FROM v_cols WHERE @f",
                    "DECLARE OVERRIDABLE @f := false SELECT count() n FROM v_cols WHERE @f",
                    "DECLARE OVERRIDABLE @f := false WITH c AS (SELECT k, a FROM v_cols) SELECT * FROM c WHERE @f",
                    "DECLARE OVERRIDABLE @f := false SELECT s.k, t.a FROM v_cols s JOIN v_cols t ON (k) WHERE @f",
                    "DECLARE OVERRIDABLE @f := false SELECT x.k, c.a FROM x JOIN v_cols c ON (k) WHERE @f"
            };
            final String accessDenied = "permission denied [view=v_cols]";
            try (SqlExecutionContext context = denyViewSelectContext("v_cols")) {
                execute("CREATE VIEW v AS (SELECT k FROM x)", context);
                drainWalAndViewQueues();
                for (String viewSql : viewSqls) {
                    TestUtils.assertContains(denialOf("CREATE VIEW v_empty AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertNull(engine.getTableTokenIfExists("v_empty"));
                    TestUtils.assertContains(denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
                    TestUtils.assertContains(denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
                    Assert.assertEquals("{x=[k]}", dependenciesOf("v"));
                }
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            // A principal that may read v_cols records the view, which lends the columns of v_cols to the reads that
            // set @f.
            assertReads(false, viewSqls[0], "{v_cols=[], x=[a, k]}", "DECLARE @f := true SELECT * FROM v");
            assertReads(false, viewSqls[4], "{v_cols=[], x=[a, k]}", "DECLARE @f := true SELECT * FROM v");
        });
    }

    @Test
    public void testViewCreatorReadsAreCheckedUnderColumnNamesOfTable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE t (K SYMBOL, V LONG, W LONG)");
            execute("INSERT INTO t VALUES ('k1', 7, 8)");
            drainWalQueue();
            // A read of t checks the principal on its columns as t names them, whatever letter case the SELECT names
            // them in, and a permission on a column names it so. The view statements open no plan of their SELECT and
            // check the reads of the principal themselves, those of the plan of the view and those of the reads that
            // keep the sub-query p whole and read W, see testViewCreatorNeedsColumnOnlyOtherReadsScan().
            final String viewSql = "SELECT y.ts, y.c, p.mv FROM y CROSS JOIN (SELECT max(v) mv, min(w) mw FROM t) p";
            final ScanRecordingSecurityContext securityContext = new ScanRecordingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                execute("CREATE VIEW v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
                execute("ALTER VIEW v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
                execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
            }
            Assert.assertEquals("{t=[V, W], y=[c, ts]}", securityContext.toString());
        });
    }

    @Test
    public void testViewLendsScanColumnsPartlyThroughViewItReads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_in AS (SELECT ts, k, a FROM x)");
            drainWalAndViewQueues();
            execute("CREATE VIEW v AS (SELECT k, a FROM v_in)");
            drainWalAndViewQueues();
            // v_in reads b in place of a after v recorded what it reads through v_in, so a scan of x under v reads k,
            // which v lends itself, and b, which only v_in lends as it is defined now.
            execute("ALTER VIEW v_in AS (SELECT ts, k, b AS a FROM x)");
            drainWalAndViewQueues();
            Assert.assertEquals("{v_in=[], x=[a, k]}", dependenciesOf("v"));
            Assert.assertEquals("{x=[b, k, ts]}", dependenciesOf("v_in"));
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT k, a FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                k\ta
                                k1\t2
                                k1\t4
                                """);
            }
        });
    }

    @Test
    public void testViewOverViewLendsNoColumnThatViewLendsToNoRead() throws Exception {
        assertMemoryLeak(() -> {
            createTablesWithTwoTimestamps();
            // v_cols lends no form of ts2, the designated timestamp of x2
            execute("CREATE VIEW v_cols AS (SELECT k, a, ts FROM x2)");
            drainWalAndViewQueues();
            Assert.assertEquals("{x2=[a, k, ts]}", dependenciesOf("v_cols"));
            // Every read of the view keeps the ORDER BY of the sub-query, a read that counts the rows of the view too,
            // so the ASOF JOIN takes ts, which v_cols lends, and no read reads ts2 through v_cols. The view lends ts2
            // to no read, as v_cols does.
            final String viewSql = "SELECT t.a, u.c FROM (SELECT k, a, ts FROM v_cols ORDER BY ts) t ASOF JOIN y u ON (k)";
            assertReads(viewSql, "{v_cols=[], x2=[a, k, ts], y=[c, k, ts]}", "SELECT * FROM v", "SELECT count() FROM v WHERE c = 5");
        });
    }

    @Test
    public void testViewReadInExpressionIsOverriddenByValuesThatReachIt() throws Exception {
        assertMemoryLeak(() -> {
            createTablesWithTwoTimestamps();
            execute("CREATE TABLE z (ts TIMESTAMP, k2 SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO z VALUES (0, 'k1', 5)");
            drainWalQueue();
            // A read of w that names only k2 keeps the sub-query of x whole, and w lends the columns it scans only to
            // the reads that set none of its variables.
            execute("CREATE VIEW w AS (SELECT a, k2 FROM (SELECT * FROM x) CROSS JOIN (SELECT k2 FROM z))");
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[a], z=[k2]}", dependenciesOf("w"));
            // The new planner prunes unused columns of w in (SELECT k2 FROM w), so v scans no column of x.
            for (String viewSql : new String[]{
                    "DECLARE OVERRIDABLE @p := 0 SELECT a, @p q, k IN (SELECT k2 FROM w) f FROM x2",
                    "DECLARE OVERRIDABLE @p := 0 SELECT a, k IN (SELECT k2 FROM w) f, @p q FROM x2"
            }) {
                assertReads(false, viewSql, "{w=[], x=[], x2=[a, k], z=[k2]}", "SELECT * FROM v", "DECLARE @p := 1 SELECT * FROM v");
            }
            // When w carries a marked column (recorded by an earlier release) that the sub-query reads, the view lends
            // it only to reads that set none of its own variables, whether @p is read before w or after it.
            execute("CREATE VIEW w_marked AS (SELECT a, k2 FROM x CROSS JOIN (SELECT k2 FROM z))");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet wMarkedCols = getViewDefinition("w_marked").getDependencies().get("x");
            Assert.assertTrue(wMarkedCols.remove("a") > -1);
            wMarkedCols.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "a");
            for (String viewSql : new String[]{
                    "DECLARE OVERRIDABLE @p := 0 SELECT a, @p q, k IN (SELECT k2 FROM w_marked WHERE a > 0) f FROM x2",
                    "DECLARE OVERRIDABLE @p := 0 SELECT a, k IN (SELECT k2 FROM w_marked WHERE a > 0) f, @p q FROM x2"
            }) {
                assertReads(false, viewSql, "{w_marked=[], x=[?a], x2=[a, k], z=[k2]}", "SELECT * FROM v");
                assertReadDenied(viewSql, "DECLARE @p := 1 SELECT * FROM v", "permission denied [table=x, columns=a]");
            }
            // A read of a alone scans k of y alone (no c or d) through v_marked, whatever value of @s reaches it.
            execute("CREATE VIEW v_marked AS (DECLARE OVERRIDABLE @s := 'k1' SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y WHERE k = @s) p)");
            drainWalAndViewQueues();
            final String minSql = "SELECT x FROM long_sequence(1) WHERE x = (SELECT min(a) FROM v_marked)";
            assertReads(false, minSql, "{v_marked=[], x=[a], y=[k]}", "SELECT * FROM v");
            assertReads(false, "DECLARE @s := 'k1' " + minSql, "{v_marked=[], x=[a], y=[k]}", "SELECT * FROM v");
        });
    }

    @Test
    public void testViewReadingVariableViewInSetOperationLendsNoMarkedColumnToReadsSettingItsVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, c INT)");
            execute("CREATE TABLE t2 (x INT, secret INT)");
            execute("CREATE TABLE t3 (c INT, a INT)");
            execute("INSERT INTO t1 VALUES (1, 2)");
            execute("INSERT INTO t2 VALUES (100, 9999), (200, 8888)");
            execute("INSERT INTO t3 VALUES (30, 40)");
            execute("CREATE VIEW w_src AS (DECLARE OVERRIDABLE @src := t1 SELECT * FROM @src)");
            execute("CREATE VIEW w_mid AS (SELECT * FROM w_src)");
            drainWalAndViewQueues();
            // The UNION ALL of the view matches its branches by position, so the view returns x of t2 as a and prunes
            // secret. A value of @src decides the columns of the first branch, and with them which column of t2 the
            // view returns as a: a value with the columns of t1 swapped makes the view read secret, which the view does
            // not lend, so the reader needs permission on secret whether reading directly or through w_mid.
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new ColumnDenyingSecurityContext("t2", "secret"), bindVariableService, null, -1, null)) {
                for (String[] shape : new String[][]{
                        {"SELECT 1 one, a FROM (SELECT * FROM w_src UNION ALL SELECT x, secret FROM t2)", "{t1=[a], t2=[x], w_src=[]}"},
                        {"SELECT 1 one, a FROM (SELECT * FROM w_mid UNION ALL SELECT x, secret FROM t2)", "{t1=[a], t2=[x], w_mid=[], w_src=[]}"}
                }) {
                    assertReads(false, shape[0], shape[1], "SELECT a FROM v");
                    assertReadDenied(
                            shape[0],
                            "DECLARE @src := (SELECT 0 c, 0 a FROM long_sequence(1)) SELECT a FROM v",
                            "permission denied [table=t2, columns=secret]"
                    );
                    forEachViewStatement(shape[0], statement -> {
                        assertQuery("DECLARE @src := t3 SELECT a FROM v").withContext(context).noLeakCheck().failsWith("permission denied [table=t2, column=secret]");
                        TestUtils.assertContains(
                                statement,
                                denialOf("CREATE VIEW u_v AS (DECLARE @src := t3 SELECT * FROM v)", context),
                                "permission denied [table=t2, column=secret]"
                        );
                        Assert.assertNull(engine.getTableTokenIfExists("u_v"));
                    });
                }
            }
        });
    }

    @Test
    public void testViewReadingViewMadeOverridableLaterLendsNoMarkedColumnToReadsSettingItsVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String markedSql = "SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y WHERE k = @s) p";
            execute("CREATE VIEW v_marked AS (DECLARE @s := 'k1' " + markedSql + ")");
            drainWalAndViewQueues();
            // Simulate a marked column recorded by an earlier release on v_marked.
            getViewDefinition("v_marked").getDependencies().get("y").add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "d");
            execute("CREATE VIEW v AS (SELECT ts, a, mx FROM v_marked)");
            drainWalAndViewQueues();
            final String dependencies = dependenciesOf("v");
            Assert.assertEquals("{v_marked=[], x=[a, ts], y=[c, k]}", dependencies);
            final String expected = """
                    ts\ta
                    1970-01-01T00:00:00.000000Z\t1
                    1970-01-01T01:00:00.000000Z\t3
                    """;
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT ts, a FROM v").withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
            }
            // Once v_marked_all declares @s OVERRIDABLE, a read of v_all that reads a marked column while setting @s is denied.
            execute("CREATE VIEW v_marked_all AS (DECLARE @s := 'k1' SELECT x.ts, x.a, p.d FROM x CROSS JOIN (SELECT max(d) d FROM y WHERE k = @s) p)");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet markedAllY = getViewDefinition("v_marked_all").getDependencies().get("y");
            Assert.assertTrue(markedAllY.remove("d") > -1);
            markedAllY.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "d");
            execute("CREATE VIEW v_all AS (SELECT ts, a, d FROM v_marked_all)");
            drainWalAndViewQueues();
            final String allDeps = dependenciesOf("v_all");
            Assert.assertEquals("{v_marked_all=[], x=[a, ts], y=[?d, k]}", allDeps);
            execute("ALTER VIEW v_marked_all AS (DECLARE OVERRIDABLE @s := 'k1' SELECT x.ts, x.a, p.d FROM x CROSS JOIN (SELECT max(d) d FROM y WHERE k = @s) p)");
            drainWalAndViewQueues();
            Assert.assertEquals(allDeps, dependenciesOf("v_all"));
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_marked_all")) {
                assertQuery("SELECT ts, a FROM v_all").withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                assertQuery("DECLARE @s := 'k1' SELECT ts, a, d FROM v_all").withContext(context).noLeakCheck().failsWith("permission denied [table=y, columns=d]");
            }
        });
    }

    @Test
    public void testViewReadingViewWithRewrittenSetOperationLendsNoMarkedColumnToReadsSettingItsVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read of v_set that sets @s to d still needs permission on d across every branch of the set operation,
            // directly and through a view between the two.
            final String tail = " UNION ALL SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(@s) mx, min(d) mn FROM y) p";
            final String[][] shapes = {
                    {"SELECT DISTINCT x.ts, x.a, x.b mx FROM x" + tail, "SELECT ts, a, mx FROM v_set", "{v_set=[], x=[a, b, ts], y=[c]}"},
                    {"SELECT DISTINCT x.ts, x.a, x.b mx FROM x UNION ALL SELECT ts, a, b FROM x" + tail, "SELECT ts, a, mx FROM v_set", "{v_set=[], x=[a, b, ts], y=[c]}"},
                    {"SELECT DISTINCT x.ts, x.a, x.b mx FROM x" + tail, "SELECT ts, a, mx FROM v_mid", "{v_mid=[], v_set=[], x=[a, b, ts], y=[c]}"},
                    {
                            "SELECT a, max(b) mx FROM x SAMPLE BY 1h UNION ALL SELECT x.a, p.mx FROM x CROSS JOIN (SELECT max(@s) mx, min(d) mn FROM y) p",
                            "SELECT a, mx FROM v_set",
                            "{v_set=[], x=[a, b, ts], y=[c]}"
                    }
            };
            for (String[] shape : shapes) {
                execute("CREATE OR REPLACE VIEW v_set AS (DECLARE OVERRIDABLE @s := c " + shape[0] + ")");
                execute("CREATE OR REPLACE VIEW v_mid AS (SELECT * FROM v_set)");
                drainWalAndViewQueues();
                final String columns = shape[1].substring("SELECT ".length(), shape[1].indexOf(" FROM"));
                assertReads(false, shape[1], shape[2], "SELECT " + columns + " FROM v");
                assertReadDenied(shape[1], "DECLARE @s := d SELECT " + columns + " FROM v", "permission denied [table=y, columns=d]");
            }
        });
    }

    @Test
    public void testViewReadingWholeRowsReadsColumnAddedLater() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_distinct AS (SELECT a FROM (SELECT DISTINCT * FROM x))");
            execute("CREATE VIEW v_grouped AS (SELECT a FROM (SELECT *, count() AS n FROM x))");
            execute("CREATE VIEW v_union AS (SELECT a FROM (SELECT * FROM x UNION SELECT * FROM x))");
            execute("CREATE VIEW v_altered AS (SELECT a FROM x)");
            execute("CREATE VIEW v_rows AS (SELECT DISTINCT * FROM x)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v_altered AS (SELECT a FROM (SELECT DISTINCT * FROM x))");
            execute("CREATE VIEW v_outer AS (SELECT a FROM v_rows)");
            drainWalAndViewQueues();

            // each view reads the column x gains, and a principal with SELECT on the view only still reads it
            execute("ALTER TABLE x ADD COLUMN e INT");
            execute("INSERT INTO x VALUES (7_200_000_000, 'k2', 5, 6, 42)");
            drainWalAndViewQueues();
            final String expected = """
                    a
                    1
                    3
                    5
                    """;
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String viewName : new String[]{"v_distinct", "v_grouped", "v_altered", "v_outer", "v_union"}) {
                    assertQuery("SELECT * FROM " + viewName + " ORDER BY a")
                            .withContext(context)
                            .noLeakCheck()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testViewRecordedByEarlierReleaseReadsSubQueriesAsReader() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v_inner AS (SELECT k, c, d FROM y)");
            execute("CREATE VIEW v_table AS (SELECT a FROM x WHERE k IN (SELECT k FROM y WHERE c > 0))");
            execute("CREATE VIEW v_view AS (SELECT a FROM x WHERE k IN (SELECT k FROM v_inner WHERE c > 0))");
            drainWalAndViewQueues();
            Assert.assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, getViewDefinition("v_table").getFormatVersion());
            Assert.assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, storedDefinitionOf("v_table").getFormatVersion());

            // An earlier release recorded the views with the columns their sub-queries name, or, later, with none of
            // the columns their sub-queries read. Either way the sub-queries read their tables as the reader, as in
            // that release, until ALTER VIEW records the views again, also once a restart reads the definitions back.
            recordEarlierReleaseViewDefinition("v_table", "x:a,k", "y:c,k");
            recordEarlierReleaseViewDefinition("v_view", "v_inner", "x:a,k", "y");
            for (String viewName : new String[]{"v_table", "v_view"}) {
                Assert.assertFalse(viewName, getViewDefinition(viewName).hasSubQueryReads());
                Assert.assertEquals(viewName, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL, storedDefinitionOf(viewName).getFormatVersion());
            }
            final String rows = """
                    a
                    1
                    3
                    """;
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM v_table").withContext(context).noLeakCheck().failsWith("permission denied [table=y, columns=k,c]");
                // the sub-query reads v_inner on the authority of v_inner
                assertQuery("SELECT * FROM v_view").withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
            }
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_inner")) {
                assertQuery("SELECT * FROM v_view").withContext(context).noLeakCheck().failsWith("permission denied [view=v_inner]");
            }

            for (String viewName : new String[]{"v_table", "v_view"}) {
                execute("ALTER VIEW " + viewName + " AS (" + getViewDefinition(viewName).getViewSql() + ")");
            }
            drainWalAndViewQueues();
            Assert.assertEquals("{x=[a, k], y=[c, k]}", dependenciesOf("v_table"));
            Assert.assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, storedDefinitionOf("v_table").getFormatVersion());
            try (SqlExecutionContext context = denyBaseTableAndViewSelectContext("v_inner")) {
                for (String viewName : new String[]{"v_table", "v_view"}) {
                    assertQuery("SELECT * FROM " + viewName).withContext(context).noLeakCheck().inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
                }
            }
        });
    }

    @Test
    public void testViewSettingVariableOfViewItReadsLendsNoColumnOtherViewsMark() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Simulate a view recorded by an earlier release with a marked column (?d) on y.
            execute("CREATE VIEW v_other AS (SELECT x.ts, x.a, y.d FROM x JOIN y ON (k))");
            execute("CREATE VIEW v_set AS (DECLARE OVERRIDABLE @r := 'k1' SELECT a, k FROM x WHERE k = @r)");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet otherY = getViewDefinition("v_other").getDependencies().get("y");
            Assert.assertTrue(otherY.remove("d") > -1);
            otherY.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "d");
            Assert.assertEquals("{x=[a, k, ts], y=[?d, k]}", dependenciesOf("v_other"));
            // The view gives @r of v_set a value of its own, so every read of the view sets a variable of a view it
            // reads, and the view lends it none of the columns that a view it reads lends only to the reads that set no
            // variable, d of v_other included, whether the view reads v_other in a sub-query of an expression or in its
            // FROM clause.
            for (String viewSql : new String[]{
                    "DECLARE @r := 'k1' SELECT a FROM v_set WHERE a < (SELECT max(d) FROM v_other)",
                    "DECLARE @r := 'k1' SELECT v_set.a, t.m FROM v_set CROSS JOIN (SELECT max(d) m FROM v_other) t"
            }) {
                assertDependencies(viewSql, "{v_other=[], v_set=[], x=[a, k], y=[?d, k]}", "permission denied [table=y, columns=d]");
            }
            // and so does a value of the statement that reaches the view
            assertReadDenied(
                    "DECLARE OVERRIDABLE @r := 'k1' SELECT a FROM v_set WHERE a < (SELECT max(d) FROM v_other)",
                    "DECLARE @r := 'k2' SELECT * FROM v",
                    "permission denied [table=y, columns=d]"
            );
        });
    }

    @Test
    public void testViewSettingVariableOfViewItReadsLendsNoColumnThatViewMarks() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A read that names outputs of the view but none of the sub-query p keeps p whole, so its scan of y reads d,
            // and the view lends d only to the reads that set none of its variables.
            final String markingViewSql = "DECLARE OVERRIDABLE @s := 'k1' SELECT x.ts, x.a, p.mx FROM x CROSS JOIN (SELECT max(c) mx, min(d) mn FROM y WHERE k = @s) p";
            assertReads(markingViewSql, "{x=[a, ts], y=[c, k]}", "SELECT ts, a FROM v");
            // a read of ts and a scans k of y alone, which the plan of the view reads with every value of @s
            assertReads(markingViewSql, "{x=[a, ts], y=[c, k]}", "DECLARE @s := 'k1' SELECT ts, a FROM v");

            // A view that sets @s in its own SELECT is a read that sets @s, whoever reads the view, so v_marked lends it
            // no d. The principal that records it opens no plan that reads d, so the view lends d to no read.
            execute("CREATE VIEW v_marked AS (" + markingViewSql + ")");
            drainWalAndViewQueues();
            final String viewSql = "DECLARE @s := 'k1' SELECT ts, a, mx FROM v_marked";
            assertReads(viewSql, "{v_marked=[], x=[a, ts], y=[c, k]}", "SELECT * FROM v");
            assertReads(viewSql, "{v_marked=[], x=[a, ts], y=[c, k]}", "SELECT ts, a FROM v");
        });
    }

    @Test
    public void testWildcardHolderReachabilityAcrossCompilations() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                recordViewDependencies(
                        compiler,
                        "SELECT count() FROM (SELECT * FROM x) s CROSS JOIN (SELECT * FROM y) t",
                        "{x=[], y=[]}"
                );
                recordViewDependencies(compiler, "SELECT a FROM (SELECT * FROM x)", "{x=[a]}");
                recordViewDependencies(
                        compiler,
                        "SELECT count() FROM (SELECT y.* FROM x JOIN y ON (k))",
                        "{x=[k], y=[k]}"
                );
                recordViewDependencies(
                        compiler,
                        "SELECT count() FROM (SELECT * FROM x UNION ALL SELECT * FROM y)",
                        "{x=[], y=[]}"
                );
                recordViewDependencies(compiler, lateralJoins("SELECT * FROM x", 2), "{x=[a, k], y=[]}");
                recordViewDependencies(
                        compiler,
                        "SELECT count() FROM (SELECT * FROM (SELECT * FROM x) w CROSS JOIN ("
                                + lateralJoins("SELECT k, a FROM x", 2) + ") c)",
                        "{x=[a, k], y=[]}"
                );
                recordViewDependencies(
                        compiler,
                        "SELECT count() FROM (SELECT * FROM y) s CROSS JOIN (SELECT * FROM x) t",
                        "{x=[], y=[]}"
                );
            }
        });
    }

    @Test
    public void testWildcardOfMatViewWithRowExpiryUnderLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM x) EXPIRE ROWS WHEN a < 2");
            drainWalAndMatViewQueues();
            // The row-expiry policy makes every read of mv filter it on a, and LATEST ON reads its partition key: the
            // plan scans those columns of mv alone, whatever the wildcard selects.
            assertReads("SELECT count() n FROM (SELECT * FROM mv LATEST ON ts PARTITION BY k)", "{mv=[a, k]}", "SELECT n FROM v");
            assertReads("SELECT 1 one FROM (SELECT * FROM mv LATEST ON ts PARTITION BY a)", "{mv=[a]}", "SELECT one FROM v");
        });
    }

    @Test
    public void testWildcards() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a wildcard selects every column of its tables, including one they gain later
            assertDependencies("SELECT * FROM x", "{x=[*]}");
            assertDependencies("x WHERE a > 1", "{x=[*]}");
            assertDependencies("SELECT * FROM x JOIN y ON (k)", "{x=[*], y=[*]}");
            assertDependencies("SELECT t.* FROM x t JOIN y u ON (k)", "{x=[*], y=[k]}");
            // the columns of a sub-query are the ones it selects
            assertDependencies("SELECT * FROM (SELECT a FROM x)", "{x=[a]}");
            assertDependencies("SELECT s.* FROM (SELECT t.a, t.k FROM x t) s JOIN y u ON (k)", "{x=[a, k], y=[k]}");
        });
    }

    @Test
    public void testWildcardsOfSelectsReadingWholeRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A SELECT DISTINCT, a SELECT that groups and the branches of a set operation other than UNION ALL
            // read every column their wildcards select, whichever columns the query above them keeps.
            assertDependencies("SELECT a FROM (SELECT DISTINCT * FROM x)", "{x=[*]}");
            assertDependencies("SELECT count() FROM (SELECT DISTINCT * FROM x)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT DISTINCT * FROM (SELECT * FROM x))", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT DISTINCT t.* FROM x t JOIN y u ON (k))", "{x=[*], y=[k]}");
            // a SELECT DISTINCT of a window function, which compares the rows it selects rather than grouping them
            assertDependencies("SELECT a FROM (SELECT DISTINCT *, row_number() OVER () rn FROM x)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT DISTINCT a, b, k, ts, row_number() OVER () rn FROM x)", "{x=[a, b, k, ts]}");
            assertDependencies("SELECT a FROM (SELECT *, count() AS n FROM x)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT *, count() AS n FROM x HAVING count() > 1)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT *, count() AS n FROM x HAVING n > 1 AND max(b) > 0)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT a, count() AS n FROM x GROUP BY a HAVING max(b) > 0)", "{x=[a, b]}");
            // an aggregate groups the rows of its SELECT wherever it sits in an expression
            assertDependencies("SELECT a FROM (SELECT *, CASE WHEN count() > 1 THEN 1 ELSE 0 END AS n FROM x)", "{x=[*]}");
            assertDependencies("SELECT a FROM (SELECT *, coalesce(a, b, count()) AS n FROM x)", "{x=[*]}");
            assertDependencies(
                    "SELECT a FROM (SELECT * FROM x UNION SELECT * FROM y)",
                    "{x=[*], y=[*]}"
            );
            assertDependencies(
                    "SELECT a FROM (SELECT * FROM x EXCEPT SELECT * FROM y)",
                    "{x=[*], y=[*]}"
            );
            assertDependencies(
                    "SELECT a FROM (SELECT * FROM x INTERSECT ALL SELECT * FROM y)",
                    "{x=[*], y=[*]}"
            );
            // an operation other than UNION ALL compares the rows of every branch
            assertDependencies(
                    "SELECT a FROM (SELECT * FROM x UNION ALL SELECT * FROM y UNION SELECT * FROM x)",
                    "{x=[*], y=[*]}"
            );
            execute("CREATE VIEW v_rows AS (SELECT DISTINCT * FROM x)");
            drainWalAndViewQueues();
            assertDependencies("SELECT a FROM v_rows", "{v_rows=[], x=[*]}");

            // such a SELECT reads only the columns a SELECT list names, its own or one under it
            assertDependencies("SELECT a FROM (SELECT DISTINCT * FROM (SELECT a, b FROM x))", "{x=[a, b]}");
            assertDependencies("SELECT a FROM (SELECT DISTINCT a, b FROM (SELECT * FROM x))", "{x=[a, b]}");
            // a window function groups no rows
            assertDependencies("SELECT a FROM (SELECT *, sum(b) OVER () AS s FROM x)", "{x=[a]}");
            // A sub-query in an expression reads through the view the columns the scans of its plan read, every column
            // its wildcard selects among them, but no column the table gains later, which a reader then reads with its
            // own permission.
            final String subQueryViewSql = "SELECT a FROM x WHERE k IN (SELECT k FROM (SELECT DISTINCT * FROM y))";
            assertDependencies(subQueryViewSql, "{x=[a, k], y=[c, d, k, ts]}");
            execute("CREATE VIEW v AS (" + subQueryViewSql + ")");
            drainWalAndViewQueues();
            execute("ALTER TABLE y ADD COLUMN e INT");
            drainWalAndViewQueues();
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().failsWith("permission denied [table=y, columns=e]");
            }
            execute("DROP VIEW v");
            drainWalAndViewQueues();
        });
    }

    @Test
    public void testWindowFunction() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertDependencies("SELECT a, row_number() OVER (PARTITION BY k ORDER BY b) FROM x", "{x=[a, b, k]}");
            assertDependencies(
                    "SELECT t.a, row_number() OVER (PARTITION BY t.k ORDER BY t.b) FROM x t",
                    "{x=[a, b, k]}"
            );
        });
    }

    @Test
    public void testWindowFunctionOverOrderedSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertViewResult(
                    "SELECT a, avg(a) OVER () av FROM (SELECT * FROM x ORDER BY b DESC)",
                    "{x=[a, b]}",
                    "a\tav\n3\t2.0\n1\t2.0\n"
            );
            assertViewResult(
                    "SELECT a, avg(a) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) av FROM (SELECT * FROM x ORDER BY b DESC)",
                    "{x=[a, b]}",
                    "a\tav\n3\t3.0\n1\t2.0\n"
            );
        });
    }

    @Test
    public void testWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String windowJoin = " FROM x t WINDOW JOIN y w ON (t.k = w.k) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING";
            // The aggregates of a WINDOW JOIN group no rows of their SELECT, so a SELECT list above it that
            // names its columns keeps only those of the wildcard, and the view reads no other column of x.
            assertDependencies("SELECT ts, s FROM (SELECT t.*, sum(w.c) s" + windowJoin + ')', "{x=[k, ts], y=[c, k, ts]}");
            // An unqualified wildcard of a SELECT with a WINDOW JOIN selects the columns of its right side too, which
            // the new planner rejects, see WindowJoinTest.testWindowJoinFailsOnWildcard().
            final String wildcardSql = "CREATE VIEW v AS (SELECT ts, s FROM (SELECT *, sum(w.c) s" + windowJoin + "))";
            assertExceptionNoLeakCheck(wildcardSql, wildcardSql.indexOf('*'), "WINDOW join cannot reference right table non-aggregate column: w.ts");
            assertOverrideDenied(
                    "DECLARE OVERRIDABLE @c := ts SELECT @c AS v, s FROM (SELECT t.*, sum(w.c) s" + windowJoin + ')',
                    "DECLARE @c := b SELECT * FROM v",
                    "permission denied [table=x, columns=b]"
            );
            // the SELECT list of the view, and one that names none of the columns under it, keep them all
            assertDependencies("SELECT t.*, sum(w.c) s" + windowJoin, "{x=[*], y=[c, k, ts]}");
            assertDependencies("SELECT count() FROM (SELECT t.*, sum(w.c) s" + windowJoin + ')', "{x=[k, ts], y=[c, k, ts]}");
        });
    }

    // Asserts the dependencies CREATE VIEW records for the SELECT of a view with 8 and with 16 LATERAL joins,
    // and the ones ALTER VIEW and CREATE OR REPLACE VIEW record, and that the walks of the optimised SELECT
    // reach about twice as many models with twice as many joins. A walk of every path to the models reaches
    // 2^8 times as many with 16 joins as with 8.
    private static void assertLateralJoinDependencies(
            SqlCompilerImpl compiler,
            IntFunction<String> viewSql,
            String expectedDependencies
    ) throws Exception {
        final long visits8 = recordViewDependencies(compiler, viewSql.apply(8), expectedDependencies);
        final long visits16 = recordViewDependencies(compiler, viewSql.apply(16), expectedDependencies);
        Assert.assertTrue(visits16 + " visits with 16 LATERAL joins, " + visits8 + " with 8", visits16 < 3 * visits8);
    }

    // Asserts the dependencies CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW record for the SELECT.
    // opens a cursor of the factory in the context and asserts its rows
    // Opens a cursor of the read once, for a principal denied SELECT on the base tables and the views of deniedViews,
    // and asserts the views the open asked the principal about without a throw, and the error, null for none.
    private static void assertLenderProbes(String readSql, String[] deniedViews, String expectedProbes, @Nullable String expectedError) throws Exception {
        try (
                SqlExecutionContext context = denyBaseTableAndViewSelectContext(deniedViews);
                RecordCursorFactory factory = select(readSql, context)
        ) {
            final DenyBaseTableAndViewSelectSecurityContext securityContext = (DenyBaseTableAndViewSelectSecurityContext) context.getSecurityContext();
            securityContext.takeProbedViewNames();
            try (RecordCursor ignore = factory.getCursor(context)) {
                Assert.assertNull(readSql, expectedError);
            } catch (CairoException e) {
                Assert.assertNotNull(readSql + ": " + e.getFlyweightMessage(), expectedError);
                TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
            }
            Assert.assertEquals(readSql, expectedProbes, securityContext.takeProbedViewNames());
        }
    }

    // Creates the table t_<depth>_<columnCount> with the columns c0 to c<columnCount - 1>, and the views v_..._0 to
    // v_..._<depth - 1>, each of which reads every column of the next one, and the innermost every column of the table
    // but the last, or only c0 when isFirstColumnOnly holds. Then alters the innermost view to read every column, and
    // asserts that the walk of a read of every column of the table through the outermost view lends them all in as
    // many steps as the views and the columns, see ViewGraph.getLentLookupCountForTesting().
    private static void assertLentColumnLookups(int depth, int columnCount, boolean isFirstColumnOnly) throws Exception {
        final String tableName = "t_" + depth + '_' + columnCount + (isFirstColumnOnly ? "_f" : "");
        final String viewPrefix = "v_" + depth + '_' + columnCount + (isFirstColumnOnly ? "_f_" : "_");
        final StringSink sql = new StringSink();
        sql.put("CREATE TABLE ").put(tableName).put(" (");
        final StringSink columns = new StringSink();
        final ObjList<CharSequence> columnNames = new ObjList<>();
        for (int i = 0; i < columnCount; i++) {
            sql.put(i > 0 ? ", c" : "c").put(i).put(" LONG");
            if (i < columnCount - 1) {
                columns.put('c').put(i).put(", ");
            }
            columnNames.add("c" + i);
        }
        sql.put(')');
        execute(sql);
        final String innermost = viewPrefix + (depth - 1);
        execute("CREATE VIEW " + innermost + " AS (SELECT " + (isFirstColumnOnly ? "" : columns) + "c0 AS z FROM " + tableName + ')');
        drainWalAndViewQueues();
        for (int i = depth - 2; i >= 0; i--) {
            execute("CREATE VIEW " + viewPrefix + i + " AS (SELECT * FROM " + viewPrefix + (i + 1) + ')');
            drainWalAndViewQueues();
        }
        final String lastColumn = "c" + (columnCount - 1);
        execute("ALTER VIEW " + innermost + " AS (SELECT " + columns + lastColumn + " AS z FROM " + tableName + ')');
        drainWalAndViewQueues();
        final ViewDefinition outermost = getViewDefinition(viewPrefix + 0);
        final int outerColumnCount = isFirstColumnOnly ? 1 : columnCount - 1;
        Assert.assertEquals(outerColumnCount, outermost.getDependencies().get(tableName).size());
        Assert.assertEquals(columnCount, getViewDefinition(innermost).getDependencies().get(tableName).size());

        final LowerCaseCharSequenceHashSet sink = new LowerCaseCharSequenceHashSet();
        final long lookupCount = ViewGraph.getLentLookupCountForTesting();
        engine.getViewGraph().collectLentColumns(engine, outermost, tableName, false, columnNames, sink);
        // The wildcard lookup, then each view lists fewer columns than the names left or more:
        // - a view of the stack, c0 only: copy c0, look up c0 in the sink once and the first unlent name once per view,
        //   then the innermost looks up the other names in its entry;
        // - the outermost view, every column but the last: copy them, look up each name in the sink, then each other
        //   view looks up the last name in its entry.
        final long expectedSteps = isFirstColumnOnly
                ? 1 + (depth - 1) + (1 + depth - 1) + (columnCount - 1)
                : 1 + (columnCount - 1) + columnCount + (depth - 1);
        Assert.assertEquals(expectedSteps, ViewGraph.getLentLookupCountForTesting() - lookupCount);
        Assert.assertEquals(columnCount, sink.size());
        for (int i = 0; i < columnCount; i++) {
            Assert.assertTrue(sink.contains(columnNames.getQuick(i)));
        }
    }

    // Opens the cursor of the read twice in the context, and asserts its rows and that no open looked up a dependency of
    // a view, see ViewGraph.getDependencyLookupCountForTesting().
    private static void assertOpensLookUpNoDependency(String readSql, SqlExecutionContext context, String expected) throws Exception {
        try (RecordCursorFactory factory = select(readSql, context)) {
            for (int i = 0; i < 2; i++) {
                final long lookupCount = ViewGraph.getDependencyLookupCountForTesting();
                assertOverrideCursor(expected, factory, context);
                Assert.assertEquals(readSql, 0, ViewGraph.getDependencyLookupCountForTesting() - lookupCount);
            }
        }
    }

    private static void assertOverrideCursor(String expected, RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        }
    }

    private static void assertRecordedDependencies(String viewSql, String expectedDependencies) throws Exception {
        forEachViewStatement(viewSql, statement -> Assert.assertEquals(statement, expectedDependencies, dependenciesOf("v")));
    }

    // Asserts that CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW of the SELECT as the definition of the view v
    // fail in the context with the denial, and that the view keeps the definition it had.
    private static void assertViewStatementsDenied(String viewSql, SqlExecutionContext context, String accessDenied) throws Exception {
        TestUtils.assertContains(denialOf("CREATE VIEW v AS (" + viewSql + ")", context), accessDenied);
        Assert.assertNull(engine.getTableTokenIfExists("v"));
        execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))", context);
        drainWalAndViewQueues();
        TestUtils.assertContains(denialOf("ALTER VIEW v AS (" + viewSql + ")", context), accessDenied);
        TestUtils.assertContains(denialOf("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context), accessDenied);
        drainWalAndViewQueues();
        Assert.assertEquals("SELECT x FROM long_sequence(1)", getViewDefinition("v").getViewSql());
        Assert.assertEquals("{}", dependenciesOf("v"));
        execute("DROP VIEW v", context);
        drainWalAndViewQueues();
    }

    // the SELECT of the columns a1 to a(n-1) of a sub-query whose column a(i+1) adds the term to ai, and a constant
    private static String chainedColumns(int columnCount, String term) {
        final StringSink viewSql = new StringSink();
        viewSql.put("SELECT ");
        for (int i = 1; i < columnCount; i++) {
            viewSql.put('a').put(i).put(", ");
        }
        viewSql.put("1 one FROM (SELECT c1 a1");
        for (int i = 2; i <= columnCount; i++) {
            viewSql.put(", a").put(i - 1).put(" + ").put(term).put(" a").put(i);
        }
        return viewSql.put(" FROM w_chain)").toString();
    }

    // The SELECT of chainedColumns() with a UNION ALL branch over the sub-query, which the branch's own SELECT, such as
    // "SELECT DISTINCT", reads: its column b1 in place of a1, the constant 0 in place of each other column of the
    // chain, and the expression one in place of the constant one.
    private static String chainedColumnsUnion(int columnCount, String branchSelect, String one, String subQuery) {
        final StringSink viewSql = new StringSink();
        viewSql.put(chainedColumns(columnCount, "c1")).put(" UNION ALL ").put(branchSelect).put(" b1");
        for (int i = 2; i < columnCount; i++) {
            viewSql.put(", 0 z").put(i);
        }
        return viewSql.put(", ").put(one).put(" one FROM (").put(subQuery).put(')').toString();
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE y (ts TIMESTAMP, k SYMBOL, c LONG, d LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO x VALUES (0, 'k1', 1, 2), (3_600_000_000, 'k1', 3, 4)");
        execute("INSERT INTO y VALUES (0, 'k1', 5, 6), (3_600_000_000, 'k1', 7, 8)");
        drainWalQueue();
    }

    // x, y, and x2, which can take the name of x: its designated timestamp is ts2, and ts is another column. It
    // has the metadata version of x, so a plan of x tells x2 from x only by its id.
    private static void createTablesWithTwoTimestamps() throws Exception {
        createTables();
        execute("CREATE TABLE x2 (ts TIMESTAMP, ts2 TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts2) PARTITION BY DAY WAL");
        execute("INSERT INTO x2 VALUES (10, 0, 'k1', 1, 2), (3_600_000_010, 3_600_000_000, 'k1', 3, 4)");
        drainWalQueue();
    }

    // Runs the statement in the context and returns the message of the authorization failure it fails with.
    private static String denialOf(String sql, SqlExecutionContext context) throws Exception {
        try {
            execute(sql, context);
        } catch (CairoException e) {
            Assert.assertTrue(sql + ": " + e.getFlyweightMessage(), e.isAuthorizationError());
            return e.getFlyweightMessage().toString();
        }
        throw new AssertionError("the statement did not fail: " + sql);
    }

    // Runs the statement and returns the position and the message of the error it fails with.
    private static String failureOf(String sql, SqlExecutionContext context) {
        try {
            execute(sql, context);
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        }
        throw new AssertionError("the statement did not fail: " + sql);
    }

    // Records the SELECT as the definition of the view v with CREATE VIEW, ALTER VIEW and CREATE OR REPLACE
    // VIEW in turn, and runs the assertion after each.
    private static void forEachViewStatement(String viewSql, ViewStatementAssertion assertion) throws Exception {
        forEachViewStatement(viewSql, sqlExecutionContext, assertion);
    }

    // runs the statements in the context
    private static void forEachViewStatement(String viewSql, SqlExecutionContext context, ViewStatementAssertion assertion) throws Exception {
        execute("CREATE VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("CREATE VIEW");

        // a definition that reads no table first, so that the statement records every dependency itself
        execute("ALTER VIEW v AS (SELECT x FROM long_sequence(1))", context);
        drainWalAndViewQueues();
        execute("ALTER VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("ALTER VIEW");

        execute("ALTER VIEW v AS (SELECT x FROM long_sequence(1))", context);
        drainWalAndViewQueues();
        execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("CREATE OR REPLACE VIEW");

        execute("DROP VIEW v", context);
        drainWalAndViewQueues();
    }

    // A balanced UNION stays below the model-depth limit while giving each leaf its own wildcard holder.
    private static String independentWildcardHolders(int lo, int hi, boolean isSameTable) {
        if (hi - lo == 1) {
            return "SELECT count() FROM (SELECT * FROM w" + (isSameTable ? 0 : lo) + ")";
        }
        final int mid = (lo + hi) / 2;
        return "SELECT * FROM (" + independentWildcardHolders(lo, mid, isSameTable)
                + ") UNION ALL SELECT * FROM (" + independentWildcardHolders(mid, hi, isSameTable) + ")";
    }

    // The SELECT of count LATERAL joins, each in the left side of the next, the innermost over the SELECT
    // innermost. The number of paths to the models of a LATERAL join doubles with each one around it.
    private static String lateralJoins(String innermost, int count) {
        String sql = innermost;
        for (int i = 0; i < count; i++) {
            sql = "SELECT t.k, t.a, count() n FROM (" + sql + ") t CROSS JOIN LATERAL (SELECT c + t.a v FROM y u LIMIT 1) l";
        }
        return sql;
    }

    // The columns of t that the view lends to a read of the columns of the names, as ViewGraph.collectLentColumns()
    // collects them into a sink that holds "*" before the walk when hasWildcard holds, sorted. Asserts that the sink
    // lends each of the names exactly when the complete set of the columns the view lends does.
    private static String lentColumnsOf(String viewName, boolean hasWildcard, String... columnNames) {
        final ViewGraph viewGraph = engine.getViewGraph();
        final ViewDefinition view = getViewDefinition(viewName);
        final LowerCaseCharSequenceHashSet completeSet = new LowerCaseCharSequenceHashSet();
        final LowerCaseCharSequenceHashSet sink = new LowerCaseCharSequenceHashSet();
        if (hasWildcard) {
            completeSet.add("*");
            sink.add("*");
        }
        viewGraph.collectLentColumns(engine, view, "t", false, completeSet);
        final ObjList<CharSequence> names = new ObjList<>();
        for (String columnName : columnNames) {
            names.add(columnName);
        }
        viewGraph.collectLentColumns(engine, view, "t", false, names, sink);
        for (String columnName : columnNames) {
            Assert.assertEquals(
                    columnName,
                    ViewGraph.isLent(completeSet, columnName),
                    ViewGraph.isLent(sink, columnName)
            );
        }
        final TreeSet<String> sorted = new TreeSet<>();
        for (int i = 0, n = sink.getKeyCount(); i < n; i++) {
            final CharSequence columnName = sink.getKey(i);
            if (columnName != null) {
                sorted.add(columnName.toString());
            }
        }
        return sorted.toString();
    }

    private static long metadataVersionOf(String tableName) {
        try (TableReader reader = engine.getReader(tableName)) {
            return reader.getMetadataVersion();
        }
    }

    private static String print(SqlExecutionContext context, String sql) throws Exception {
        return TestUtils.printSqlToString(engine, context, sql, new StringSink());
    }

    // Records the SELECT as the definition of the view v with CREATE VIEW, and as the definition ALTER VIEW and
    // CREATE OR REPLACE VIEW give a view, both on the compiler, asserts the dependencies they record, and
    // returns the number of times the walks of the optimised SELECT reached a model.
    private static long recordViewDependencies(SqlCompilerImpl compiler, String viewSql, String expectedDependencies) throws Exception {
        final long visitCount = compiler.getViewDependencyVisitCountForTesting();
        try (Operation operation = compiler.compile("CREATE VIEW v AS (" + viewSql + ")", sqlExecutionContext).getOperation()) {
            compiler.execute(operation, sqlExecutionContext);
        }
        drainWalAndViewQueues();
        Assert.assertEquals("CREATE VIEW: " + viewSql, expectedDependencies, dependenciesOf("v"));
        execute("DROP VIEW v");
        drainWalAndViewQueues();

        // the compilation ALTER VIEW and CREATE OR REPLACE VIEW run, see SqlCompilerImpl.alterViewExecution()
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
        compiler.generateViewExecutionModel(viewSql, sqlExecutionContext, dependencies);
        Assert.assertEquals("ALTER VIEW: " + viewSql, expectedDependencies, dependenciesOf(dependencies));
        return compiler.getViewDependencyVisitCountForTesting() - visitCount;
    }

    // The columns the dependencies of the view lend, with the columns of a table a "*" lends listed in its place, and
    // null for a view that reads another view: those the view lends to every read, and, with isOtherReadLent, those it
    // lends only to the reads that set none of its variables, without their mark. A table the view lends no column of
    // is left out: a read through a view that scans no column of a table authorizes nothing of it.
    private static @Nullable String scannedDependenciesOf(String viewName, boolean isOtherReadLent) {
        final ViewDefinition viewDefinition = getViewDefinition(viewName);
        Assert.assertNotNull(viewDefinition);
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = viewDefinition.getDependencies();
        final TreeMap<String, TreeSet<String>> sorted = new TreeMap<>();
        final ObjList<CharSequence> tableNames = dependencies.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final String tableName = tableNames.getQuick(i).toString();
            if (engine.verifyTableName(tableName).isView()) {
                return null;
            }
            final LowerCaseCharSequenceHashSet columnNames = dependencies.get(tableName);
            final TreeSet<String> columns = new TreeSet<>();
            if (columnNames.contains("*") || (isOtherReadLent && columnNames.contains(ViewDefinition.OTHER_READ_WILDCARD))) {
                try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName(tableName))) {
                    for (int j = 0, m = metadata.getColumnCount(); j < m; j++) {
                        columns.add(metadata.getColumnName(j));
                    }
                }
            } else {
                for (int j = 0, m = columnNames.getKeyCount(); j < m; j++) {
                    final CharSequence columnName = columnNames.getKey(j);
                    if (columnName != null) {
                        if (columnName.charAt(0) != ViewDefinition.OTHER_READ_COLUMN_PREFIX) {
                            columns.add(columnName.toString());
                        } else if (isOtherReadLent) {
                            columns.add(columnName.subSequence(1, columnName.length()).toString());
                        }
                    }
                }
                if (columns.isEmpty() && columnNames.size() > 0) {
                    continue;
                }
            }
            if (!columns.isEmpty()) {
                sorted.put(tableName, columns);
            }
        }
        return sorted.toString();
    }

    // the definition file of the view, which a restart reads back
    private static ViewDefinition storedDefinitionOf(String viewName) {
        try (BlockFileReader reader = new BlockFileReader(configuration); Path path = new Path()) {
            path.of(configuration.getDbRoot());
            final ViewDefinition viewDefinition = new ViewDefinition();
            ViewDefinition.readFrom(viewDefinition, reader, path, path.size(), engine.verifyTableName(viewName));
            return viewDefinition;
        }
    }

    // the dependencies in the definition file of the view, which a restart reads back
    private static String storedDependenciesOf(String viewName) {
        return dependenciesOf(storedDefinitionOf(viewName).getDependencies());
    }

    private void assertDependencies(String viewSql, String expectedDependencies) throws Exception {
        assertDependencies(viewSql, expectedDependencies, null);
    }

    // Asserts the dependency map CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW give the SELECT of a view, that
    // it lists the columns the reads of the view scan, see assertDependenciesScanned(), and that a principal with no
    // permission on the columns of the base tables reads the view exactly as a principal with every permission does
    // or, given expectedReadFailure, fails to read it.
    private void assertDependencies(String viewSql, String expectedDependencies, @Nullable String expectedReadFailure) throws Exception {
        // a view the principal fails to read reads a table as the principal, outside its dependencies
        if (expectedReadFailure == null) {
            assertDependenciesScanned(viewSql);
        }
        forEachViewStatement(
                viewSql,
                statement -> assertViewDependencies(viewSql, expectedDependencies, expectedReadFailure, statement)
        );
    }

    // Asserts that the dependencies CREATE VIEW records for the SELECT of a view list, for each table, the columns
    // the reads of the view scan, with every column of a table a "*" lends: the read that counts the rows of the
    // view, and each read that names one output of it alone, without a filter and with a filter on the output, which
    // between them scan every column a read of the view scans, as a read that names several outputs scans what the
    // reads of each of them scan, or less. A filter on an output the SELECT computes stays with the SELECT, which
    // filters the computed output. Each of the reads runs on its own and on a side of a join after the first. The
    // reads go through a view of the same SELECT that lends no column, so that each authorizes every column it scans
    // as the reader. They do not select from the SELECT inline: the new planner authorizes an inline read of a table
    // by the columns its text references too, see ScanPlan.markReferencedColumns(), such as every column of x for
    // SELECT a FROM (SELECT * FROM x), while a read through the view authorizes only the columns it scans. A view
    // that reads another one authorizes the columns of the tables that view reads through it, and passes.
    // The columns the view lends to every read, a reader that sets a variable of the view included, are those the read
    // of every output scans, as the plan of the view's own SELECT does.
    private void assertDependenciesScanned(String viewSql) throws Exception {
        execute("CREATE VIEW v_scanned AS (" + viewSql + ")");
        drainWalAndViewQueues();
        try {
            final String expectedScans = scannedDependenciesOf("v_scanned", true);
            final String expectedPlanScans = scannedDependenciesOf("v_scanned", false);
            if (expectedScans == null) {
                return;
            }
            // the view lends no column of the tables it reads
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getViewDefinition("v_scanned").getDependencies();
            final ObjList<CharSequence> tableNames = dependencies.keys();
            for (int i = 0, n = tableNames.size(); i < n; i++) {
                dependencies.put(tableNames.getQuick(i), new LowerCaseCharSequenceHashSet());
            }
            final ScanRecordingSecurityContext planSecurityContext = new ScanRecordingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(planSecurityContext, bindVariableService, null, -1, null)) {
                print(context, "SELECT * FROM v_scanned");
            }
            Assert.assertEquals(viewSql, expectedPlanScans, planSecurityContext.toString());
            final ObjList<String> reads = new ObjList<>();
            reads.add("SELECT count() FROM v_scanned");
            reads.add("SELECT count() FROM long_sequence(1) CROSS JOIN v_scanned");
            try (RecordCursorFactory factory = select(viewSql)) {
                final RecordMetadata metadata = factory.getMetadata();
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    reads.add("SELECT \"" + metadata.getColumnName(i) + "\" FROM v_scanned");
                    reads.add("SELECT v.\"" + metadata.getColumnName(i) + "\" FROM long_sequence(1) CROSS JOIN v_scanned v");
                    // an array has no IS NOT NULL
                    if (!ColumnType.isArray(metadata.getColumnType(i))) {
                        reads.add("SELECT \"" + metadata.getColumnName(i) + "\" FROM v_scanned WHERE \"" + metadata.getColumnName(i) + "\" IS NOT NULL");
                        reads.add("SELECT v.\"" + metadata.getColumnName(i) + "\" FROM long_sequence(1) CROSS JOIN v_scanned v WHERE v.\"" + metadata.getColumnName(i) + "\" IS NOT NULL");
                    }
                }
            }
            final ScanRecordingSecurityContext securityContext = new ScanRecordingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (int i = 0, n = reads.size(); i < n; i++) {
                    print(context, reads.getQuick(i));
                }
            }
            Assert.assertEquals(viewSql, expectedScans, securityContext.toString());
        } finally {
            execute("DROP VIEW v_scanned");
            drainWalAndViewQueues();
        }
    }

    private void assertIndependentWildcardHolders(boolean isSameTable) throws Exception {
        final int maxHolders = 64;
        for (int i = 0, n = isSameTable ? 1 : maxHolders; i < n; i++) {
            execute("CREATE TABLE w" + i + " (a LONG)");
        }
        final TreeMap<String, String> expectedDependencies = new TreeMap<>();
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            long previousVisits = 0;
            for (int holderCount : new int[]{1, maxHolders / 2, maxHolders}) {
                expectedDependencies.clear();
                for (int i = 0, n = isSameTable ? 1 : holderCount; i < n; i++) {
                    expectedDependencies.put("w" + i, "[]");
                }
                final long visits = recordViewDependencies(
                        compiler,
                        independentWildcardHolders(0, holderCount, isSameTable),
                        expectedDependencies.toString()
                );
                if (holderCount == maxHolders) {
                    Assert.assertTrue(
                            visits + " visits with " + maxHolders + " holders, " + previousVisits + " with " + maxHolders / 2,
                            visits < 3 * previousVisits
                    );
                }
                previousVisits = visits;
            }
        }
        forEachViewStatement(independentWildcardHolders(0, maxHolders, isSameTable), statement -> {
            Assert.assertEquals(statement, expectedDependencies.toString(), dependenciesOf("v"));
            assertQuery("SELECT * FROM v")
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .returns("count\n" + "0\n".repeat(maxHolders));
        });
    }

    // Asserts that a principal with no permission on the columns of the base tables cannot read through
    // the view, by overriding a variable the view declares OVERRIDABLE, a column the view does not read.
    private void assertOverrideDenied(String viewSql, String readSql, String expectedFailure) throws Exception {
        assertReadDenied(viewSql, readSql, expectedFailure);
    }

    // Asserts the dependencies of the view, that a principal with no permission on the columns of the base tables
    // reads o through it, and that the read that sets a variable of the view, whose plan scans the table as the
    // fragments of expectedPlanScan name it, fails.
    private void assertOverrideDeniedInScan(
            String viewSql,
            String expectedDependencies,
            String overrideReadSql,
            String expectedFailure,
            String... expectedPlanScan
    ) throws Exception {
        assertReads(viewSql, expectedDependencies, "SELECT o FROM v");
        assertOverrideDenied(viewSql, overrideReadSql, expectedFailure);
        execute("CREATE VIEW v AS (" + viewSql + ")");
        drainWalAndViewQueues();
        assertQuery(overrideReadSql).noLeakCheck().assertsPlanContaining(expectedPlanScan);
        execute("DROP VIEW v");
        drainWalAndViewQueues();
    }

    private void assertReadDenied(String viewSql, String readSql, String expectedFailure) throws Exception {
        assertReadDenied(viewSql, readSql, expectedFailure, null);
    }

    // Asserts that the read of the view fails for a principal with no permission on the columns of the base tables,
    // nor, given deniedView, on that view, whether CREATE VIEW, ALTER VIEW or CREATE OR REPLACE VIEW records the view.
    private void assertReadDenied(String viewSql, String readSql, String expectedFailure, @Nullable String deniedView) throws Exception {
        forEachViewStatement(viewSql, statement -> {
            try (SqlExecutionContext context = deniedView == null ? denyBaseTableSelectContext() : denyBaseTableAndViewSelectContext(deniedView)) {
                assertQuery(readSql).withContext(context).noLeakCheck().failsWith(expectedFailure);
            } catch (AssertionError e) {
                throw new AssertionError(statement + ": " + viewSql, e);
            }
        });
    }

    private void assertReads(String viewSql, String expectedDependencies, String... reads) throws Exception {
        assertReads(true, viewSql, expectedDependencies, reads);
    }

    // Asserts the dependency map CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW give the SELECT of a view, that,
    // when isScanned holds, it lists the columns the reads of the view scan, see assertDependenciesScanned(), and that
    // a principal with no permission on the columns of the base tables runs each of the reads of the view as a
    // principal with every permission does.
    private void assertReads(boolean isScanned, String viewSql, String expectedDependencies, String... reads) throws Exception {
        if (isScanned) {
            assertDependenciesScanned(viewSql);
        }
        forEachViewStatement(viewSql, statement -> {
            assertViewDependencies(viewSql, expectedDependencies, null, statement);
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String read : reads) {
                    final String expected = print(sqlExecutionContext, read);
                    assertQuery(read)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected);
                }
            } catch (AssertionError e) {
                throw new AssertionError(statement + ": " + viewSql, e);
            }
        });
    }

    private void assertViewDependencies(String viewSql, String expectedDependencies, @Nullable String expectedReadFailure, String statement) throws Exception {
        Assert.assertEquals(statement + ": " + viewSql, expectedDependencies, dependenciesOf("v"));
        Assert.assertEquals(statement + ": " + viewSql, expectedDependencies, storedDependenciesOf("v"));
        try (SqlExecutionContext context = denyBaseTableSelectContext()) {
            if (expectedReadFailure == null) {
                // The views differ in timestamp, size and random access, which the read infers. It returns the
                // rows a principal with every permission reads.
                final String expected = print(sqlExecutionContext, "SELECT * FROM v");
                assertQuery("SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().failsWith(expectedReadFailure);
            }
        } catch (AssertionError e) {
            throw new AssertionError(statement + ": " + viewSql, e);
        }
    }

    // Asserts the dependency map CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW give the SELECT of a view, and that
    // a principal with no permission on the columns of the base tables reads the view as expectedResult shows, and so
    // does one that may read none of deniedViews either: the view reads them through itself.
    private void assertViewResult(String viewSql, String expectedDependencies, String expectedResult, String... deniedViews) throws Exception {
        assertDependenciesScanned(viewSql);
        forEachViewStatement(viewSql, statement -> {
            assertViewDependencies(viewSql, expectedDependencies, null, statement);
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertViewReturns(context, expectedResult);
            }
            for (String deniedView : deniedViews) {
                try (SqlExecutionContext context = denyBaseTableAndViewSelectContext(deniedView)) {
                    assertViewReturns(context, expectedResult);
                } catch (AssertionError e) {
                    throw new AssertionError(statement + " without " + deniedView + ": " + viewSql, e);
                }
            }
        });
    }

    // Asserts that the principal of the context reads the view as expectedResult shows.
    private void assertViewReturns(SqlExecutionContext context, String expectedResult) throws Exception {
        assertViewReturns("v", context, expectedResult);
    }

    // Asserts that the principal of the context reads the view of the name as expectedResult shows.
    private void assertViewReturns(String viewName, SqlExecutionContext context, String expectedResult) throws Exception {
        assertQuery("SELECT * FROM " + viewName)
                .withContext(context)
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expectedResult);
    }

    // Records the SELECT as the definition of the view v with CREATE VIEW, then with ALTER VIEW, while x gains
    // a column after the optimiser has read the columns of x, and asserts that the view records the columns the plan
    // built on the new metadata reads, none of x, as no read of the view needs a column of x, and that a principal
    // with no permission on the columns of the base tables reads it.
    private void assertWildcardKeptWhileTableAltered(String viewSql, String expectedResult) throws Exception {
        final ColumnAddingSecurityContext securityContext = new ColumnAddingSecurityContext();
        try (
                SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null);
                SqlExecutionContext denyContext = denyBaseTableSelectContext()
        ) {
            final ObjList<String> statements = new ObjList<>();
            statements.add("CREATE VIEW");
            statements.add("ALTER VIEW");
            for (int i = 0; i < statements.size(); i++) {
                final String statement = statements.getQuick(i);
                securityContext.addColumnOnce("e" + (i + 1));
                execute(statement + " v AS (" + viewSql + ")", context);
                drainWalAndViewQueues();
                Assert.assertFalse(statement, securityContext.isColumnPending());
                Assert.assertEquals(statement, "{x=[], y=[]}", dependenciesOf("v"));
                assertQuery("SELECT * FROM v")
                        .withContext(denyContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expectedResult);
            }
        }
    }

    @FunctionalInterface
    private interface ViewStatementAssertion {
        void assertView(String statement) throws Exception;
    }

    /**
     * Grants everything, counts the checks of whether a table, y unless named otherwise, is visible, and runs the
     * statements each {@link #alterAtCheck(int, String...)} names at the check it names, counted from that call.
     * A compile checks a table its SELECT names before it reads the columns of the table, and after it parsed the
     * SELECT and read the columns of the tables its FROM clause reads before it.
     */
    private static final class AlteringSecurityContext extends AllowAllSecurityContext {
        // the number of checks each pending alter waits for, and its statements, at the same index
        private final IntList checksToSkip = new IntList();
        private final ObjList<String[]> statements = new ObjList<>();
        private final String tableName;
        private int checkCount;

        private AlteringSecurityContext() {
            this("y");
        }

        private AlteringSecurityContext(String tableName) {
            this.tableName = tableName;
        }

        @Override
        public boolean isTableVisible(TableToken tableToken) {
            if (tableName.equals(tableToken.getTableName())) {
                checkCount++;
                for (int i = 0; i < checksToSkip.size(); i++) {
                    final int checks = checksToSkip.getQuick(i);
                    if (checks > 0) {
                        checksToSkip.setQuick(i, checks - 1);
                        continue;
                    }
                    final String[] alters = statements.getQuick(i);
                    checksToSkip.removeIndex(i);
                    statements.remove(i);
                    i--;
                    try {
                        for (String statement : alters) {
                            execute(statement);
                        }
                    } catch (SqlException e) {
                        throw new AssertionError(e);
                    }
                    drainWalQueue();
                }
            }
            return true;
        }

        private void alterAtCheck(int checksToSkip, String... statements) {
            this.checksToSkip.add(checksToSkip);
            this.statements.add(statements);
        }

        private boolean isAlterPending() {
            return checksToSkip.size() > 0;
        }

        private int takeCheckCount() {
            final int count = checkCount;
            checkCount = 0;
            return count;
        }
    }

    /**
     * Grants everything, and adds a column to x the first time a statement checks whether y is visible
     * after {@link #addColumnOnce(String)}. The optimiser checks that once it has read the columns of x
     * when the FROM clause reads x before y, so x gains the column while the statement compiles.
     */
    private static final class ColumnAddingSecurityContext extends AllowAllSecurityContext {
        private String pendingColumnName;

        @Override
        public boolean isTableVisible(TableToken tableToken) {
            if (pendingColumnName != null && "y".equals(tableToken.getTableName())) {
                final String columnName = pendingColumnName;
                pendingColumnName = null;
                try {
                    execute("ALTER TABLE x ADD COLUMN " + columnName + " INT");
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                drainWalQueue();
            }
            return true;
        }

        private void addColumnOnce(String columnName) {
            pendingColumnName = columnName;
        }

        private boolean isColumnPending() {
            return pendingColumnName != null;
        }
    }

    /**
     * Grants everything but the read of one column of one table, which it denies as to a principal with no
     * permission on the column.
     */
    private static final class ColumnDenyingSecurityContext extends AllowAllSecurityContext {
        private final String columnName;
        private final String tableName;

        private ColumnDenyingSecurityContext(String tableName, String columnName) {
            this.tableName = tableName;
            this.columnName = columnName;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if (tableName.equals(tableToken.getTableName())) {
                for (int i = 0, n = columnNames.size(); i < n; i++) {
                    if (Chars.equalsIgnoreCase(columnName, columnNames.getQuick(i))) {
                        throw CairoException.authorization().put("permission denied [table=").put(tableName)
                                .put(", column=").put(columnName).put(']');
                    }
                }
            }
        }
    }

    /**
     * Grants everything, and records the columns of each table a read authorizes: a read that selects from a table
     * itself authorizes every column its scan reads, see {@code AbstractPartitionFrameCursorFactory.authorizeSelect()}.
     */
    private static final class ScanRecordingSecurityContext extends AllowAllSecurityContext {
        private final TreeMap<String, TreeSet<String>> scannedColumns = new TreeMap<>();

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            final TreeSet<String> columns = scannedColumns.computeIfAbsent(tableToken.getTableName(), tableName -> new TreeSet<>());
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                columns.add(columnNames.getQuick(i).toString());
            }
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            scannedColumns.computeIfAbsent(tableToken.getTableName(), tableName -> new TreeSet<>());
        }

        @Override
        public String toString() {
            return scannedColumns.toString();
        }
    }

    // Grants everything but reads of the table of the name, of any of its columns.
    private static final class TableDenyingSecurityContext extends AllowAllSecurityContext {
        private final String tableName;

        private TableDenyingSecurityContext(String tableName) {
            this.tableName = tableName;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            authorizeSelectOnAnyColumn(tableToken);
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            if (tableName.equals(tableToken.getTableName())) {
                throw CairoException.authorization().put("permission denied [table=").put(tableName).put(']');
            }
        }
    }

    /**
     * Grants everything, and gives the name of x to x2 the first time a statement authorizes a read of x
     * after {@link #replaceTableOnce()}. A view statement authorizes the read once it has optimised its SELECT,
     * and the rest of the statement then finds that x is no longer the table it planned to read.
     */
    private static final class TableReplacingSecurityContext extends AllowAllSecurityContext {
        private boolean isReplacementPending;

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if (isReplacementPending && "x".equals(tableToken.getTableName())) {
                isReplacementPending = false;
                try {
                    execute("RENAME TABLE x TO x_replaced");
                    execute("RENAME TABLE x2 TO x");
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
            }
        }

        private boolean isReplacementPending() {
            return isReplacementPending;
        }

        private void replaceTableOnce() {
            isReplacementPending = true;
        }
    }
}
