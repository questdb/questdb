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

import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.str.Sinkable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * A column alias list after the alias of a source, FROM (...) alias (c1, c2), names the first columns of the source in
 * turn, as in PostgreSQL and DuckDB: on a sub-query, a table, a table function, a join input, a PIVOT and a CTE, whose
 * definition can carry one too, WITH name (c1, c2) AS (...).
 */
public class ColumnAliasListTest extends AbstractCairoTest {
    private static final String TABLE = """
            CREATE TABLE t AS (
                SELECT x::INT k, x * 10 v, (x * 3_600_000_000L)::TIMESTAMP ts FROM long_sequence(3)
            ) TIMESTAMP(ts) PARTITION BY DAY""";

    @Test
    public void testAliasRepeatsKeptName() throws Exception {
        // the first column takes the name b, which the second keeps
        assertException("SELECT * FROM (SELECT 1 a, 2 b) x (b)", 35, "Duplicate column [name=b]");
    }

    @Test
    public void testAliasWithoutList() throws Exception {
        assertQuery("WITH c AS (SELECT 1 a) SELECT * FROM c y")
                .onBothEngines()
                .expectSize()
                .returns("""
                        a
                        1
                        """);
        assertException("WITH c", 6, "'as' expected");
    }

    @Test
    public void testCaseOfAliasIsKept() throws Exception {
        assertQuery("SELECT * FROM (SELECT 1 a) x (Big)")
                .onBothEngines()
                .expectSize()
                .returns("""
                        Big
                        1
                        """);
    }

    @Test
    public void testCte() throws Exception {
        assertQuery("WITH c (p, q) AS (SELECT 1 a, 2 b) SELECT q, p FROM c")
                .onBothEngines()
                .expectSize()
                .returns("""
                        q\tp
                        2\t1
                        """);
    }

    @Test
    public void testCteReferenceRenamesAgain() throws Exception {
        // the list of the reference renames the first name of the CTE's list, the other reference keeps both
        assertQuery("WITH c (p, q) AS (SELECT 1 a, 2 b) SELECT x.r, x.q, c.p FROM c x (r) CROSS JOIN c")
                .onBothEngines()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        r\tq\tp
                        1\t2\t1
                        """);
    }

    @Test
    public void testCteTooManyAliases() throws Exception {
        assertException("WITH c (p, q) AS (SELECT 1 a) SELECT * FROM c", 11, "c has 1 columns available but 2 columns specified");
    }

    @Test
    public void testCteWithoutAs() throws Exception {
        assertException("WITH c (p) (SELECT 1 a) SELECT * FROM c", 11, "'as' expected");
    }

    @Test
    public void testDerivedTableGroupedByRenamedColumn() throws Exception {
        // the shape of TPC-H q13: count of keys by their row count, the keys of no row included
        assertQuery("""
                SELECT cnt, count(*) n
                FROM (SELECT k, count(v) FROM c GROUP BY k) AS x (key, cnt)
                GROUP BY cnt
                ORDER BY n DESC, cnt DESC""")
                .onBothEngines()
                .ddl("CREATE TABLE c (k INT, v INT)", "INSERT INTO c VALUES (1, 10), (1, 20), (2, 30), (3, NULL), (4, 40), (5, NULL)")
                .expectSize()
                .returns("""
                        cnt\tn
                        1\t2
                        0\t2
                        2\t1
                        """);
    }

    @Test
    public void testDesignatedTimestampKeepsItsDesignation() throws Exception {
        assertQuery("SELECT * FROM t x (a, b, c)")
                .onBothEngines()
                .ddl(TABLE)
                .timestamp("c")
                .expectSize()
                .returns("""
                        a\tb\tc
                        1\t10\t1970-01-01T01:00:00.000000Z
                        2\t20\t1970-01-01T02:00:00.000000Z
                        3\t30\t1970-01-01T03:00:00.000000Z
                        """);
    }

    @Test
    public void testDuplicateAlias() throws Exception {
        assertException("SELECT * FROM (SELECT 1 a, 2 b) x (p, p)", 38, "Duplicate column [name=p]");
    }

    @Test
    public void testExecutionModelPrintsTheList() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel("SELECT * FROM (SELECT 1 a, 2 b, 3 c) x (p, q)", sqlExecutionContext);
                sink.clear();
                ((Sinkable) model).toSink(sink);
                TestUtils.assertContains(sink, ") x (p, q)");
            }
        });
    }

    @Test
    public void testFewerAliasesThanColumns() throws Exception {
        assertQuery("SELECT * FROM (SELECT 1 a, 2 b, 3 c) x (p, q)")
                .onBothEngines()
                .expectSize()
                .returns("""
                        p\tq\tc
                        1\t2\t3
                        """);
    }

    @Test
    public void testFilterOnRenamedTableColumn() throws Exception {
        assertQuery("SELECT b FROM t x (a, b) WHERE a > 1")
                .onBothEngines()
                .ddl(TABLE)
                .returns("""
                        b
                        20
                        30
                        """);
    }

    @Test
    public void testFunctionSource() throws Exception {
        assertQuery("SELECT n * 2 d FROM long_sequence(3) s (n)")
                .onBothEngines()
                .expectSize()
                .returns("""
                        d
                        2
                        4
                        6
                        """);
    }

    @Test
    public void testJoinInput() throws Exception {
        assertQuery("""
                SELECT x.k, y.total
                FROM t x
                JOIN (SELECT k, sum(v) FROM t GROUP BY k) y (key, total) ON x.k = y.key
                ORDER BY x.k""")
                .onBothEngines()
                .ddl(TABLE)
                .returns("""
                        k\ttotal
                        1\t10
                        2\t20
                        3\t30
                        """);
    }

    @Test
    public void testKeywordAlias() throws Exception {
        assertException(
                "SELECT * FROM (SELECT 1 a) x (select)",
                30,
                "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"select\""
        );
        assertQuery("SELECT \"select\" FROM (SELECT 1 a) x (\"select\")")
                .onBothEngines()
                .expectSize()
                .returns("""
                        select
                        1
                        """);
    }

    @Test
    public void testListSyntaxErrors() throws Exception {
        assertException("SELECT * FROM (SELECT 1 a) x ()", 30, "column alias expected");
        assertException("SELECT * FROM (SELECT 1 a) x (p,)", 32, "column alias expected");
        assertException("SELECT * FROM (SELECT 1 a, 2 b) x (p,, q)", 37, "column alias expected");
        assertException("SELECT * FROM (SELECT 1 a) x (p q)", 32, "',' or ')' expected");
        assertException("SELECT * FROM (SELECT 1 a) x (p", 31, "',' or ')' expected");
        assertException("SELECT * FROM (SELECT 1 a) x (''", 30, "Empty column alias");
        assertException("WITH c (p AS (SELECT 1 a) SELECT * FROM c", 10, "',' or ')' expected");
    }

    @Test
    public void testOldNameIsGone() throws Exception {
        assertException("SELECT a FROM (SELECT 1 a) x (p)", 7, "Invalid column: a");
    }

    @Test
    public void testOrderedSubqueryKeepsItsOrder() throws Exception {
        // the sub-query sorts by a column it does not select
        assertQuery("SELECT * FROM (SELECT k FROM t ORDER BY v DESC) x (p)")
                .onBothEngines()
                .ddl(TABLE)
                .expectSize()
                .returns("""
                        p
                        3
                        2
                        1
                        """);
    }

    @Test
    public void testSampleByOverRenamedSubquery() throws Exception {
        // the sub-query keeps the designated timestamp it does not select, and the renaming keeps it too
        assertQuery("SELECT count() c, sum(a) s FROM (SELECT v FROM t WHERE k > 1) x (a) SAMPLE BY 1h")
                .onBothEngines()
                .ddl(TABLE)
                .noRandomAccess()
                .returns("""
                        c\ts
                        1\t20
                        1\t30
                        """);
    }

    @Test
    public void testSampleByGroupingSetsFill() throws Exception {
        // the fill of grouping sets keeps a hidden key column the list skips: each hour, the total, then each key,
        // the key of the hour counting its row and the others filled with 0
        assertQuery("SELECT * FROM (SELECT ts, k, count() c FROM t SAMPLE BY 1h GROUPING SETS ((k), ()) FILL(0)) x (a, b, n) ORDER BY a, b")
                .onBothEngines()
                .ddl(TABLE)
                .timestamp("a")
                .returns("""
                        a\tb\tn
                        1970-01-01T01:00:00.000000Z\tnull\t1
                        1970-01-01T01:00:00.000000Z\t1\t1
                        1970-01-01T01:00:00.000000Z\t2\t0
                        1970-01-01T01:00:00.000000Z\t3\t0
                        1970-01-01T02:00:00.000000Z\tnull\t1
                        1970-01-01T02:00:00.000000Z\t1\t0
                        1970-01-01T02:00:00.000000Z\t2\t1
                        1970-01-01T02:00:00.000000Z\t3\t0
                        1970-01-01T03:00:00.000000Z\tnull\t1
                        1970-01-01T03:00:00.000000Z\t1\t0
                        1970-01-01T03:00:00.000000Z\t2\t0
                        1970-01-01T03:00:00.000000Z\t3\t1
                        """);
    }

    @Test
    public void testPivot() throws Exception {
        assertQuery("SELECT * FROM t PIVOT (sum(v) FOR k IN ('x', 'y') GROUP BY grp) p (g, xs, ys) ORDER BY g")
                .onBothEngines()
                .ddl("CREATE TABLE t (grp SYMBOL, k SYMBOL, v INT)", "INSERT INTO t VALUES ('g1', 'x', 1), ('g1', 'y', 2), ('g2', 'x', 3)")
                .expectSize()
                .returns("""
                        g\txs\tys
                        g1\t1\t2
                        g2\t3\tnull
                        """);
    }

    @Test
    public void testJoinWildcardSubquery() throws Exception {
        // the wildcard over a join names the second input's columns apart, so the list renames one column of six
        assertQuery("SELECT * FROM (SELECT * FROM t x JOIN t y ON x.k = y.k) z (a)")
                .onBothEngines()
                .ddl(TABLE)
                .noRandomAccess()
                .returns("""
                        a\tv\tts\tk1\tv1\tts1
                        1\t10\t1970-01-01T01:00:00.000000Z\t1\t10\t1970-01-01T01:00:00.000000Z
                        2\t20\t1970-01-01T02:00:00.000000Z\t2\t20\t1970-01-01T02:00:00.000000Z
                        3\t30\t1970-01-01T03:00:00.000000Z\t3\t30\t1970-01-01T03:00:00.000000Z
                        """);
    }

    @Test
    public void testQualifiedReference() throws Exception {
        assertQuery("SELECT x.q, x.p FROM (SELECT 1 a, 2 b) x (p, q)")
                .onBothEngines()
                .expectSize()
                .returns("""
                        q\tp
                        2\t1
                        """);
    }

    @Test
    public void testTimestampClauseNamesAlias() throws Exception {
        assertQuery("SELECT * FROM (SELECT ts, v FROM t) x (t2, v2) TIMESTAMP(t2)")
                .onBothEngines()
                .ddl(TABLE)
                .timestamp("t2")
                .expectSize()
                .returns("""
                        t2\tv2
                        1970-01-01T01:00:00.000000Z\t10
                        1970-01-01T02:00:00.000000Z\t20
                        1970-01-01T03:00:00.000000Z\t30
                        """);
    }

    @Test
    public void testTooManyAliases() throws Exception {
        assertException("SELECT * FROM (SELECT 1 a) x (p, q)", 33, "x has 1 columns available but 2 columns specified");
    }

    @Test
    public void testView() throws Exception {
        // a view stores its text and parses it again on every read
        assertQuery("SELECT * FROM v")
                .onBothEngines()
                .ddl("CREATE VIEW v AS (SELECT * FROM (SELECT 1 a, 2 b) x (p, q))")
                .expectSize()
                .returns("""
                        p\tq
                        1\t2
                        """);
    }
}
