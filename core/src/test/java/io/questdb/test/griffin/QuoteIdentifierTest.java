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

import io.questdb.PropertyKey;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class QuoteIdentifierTest extends AbstractCairoTest {
    private static final String DOTTED_SOURCE = "((SELECT ts AS \"t.s\", v FROM x) TIMESTAMP(\"t.s\"))";

    @Test
    public void testCreteTableWithQuotedNameAndColumns() throws Exception {
        assertQuery("quoted_table")
                .ddl("create table \"quoted_table\"(\"id\" long,\"name\" string)")
                .expectSize()
                .returns("id\tname\n");
    }

    @Test
    public void testQuotedDottedAliasInGroupBy() throws Exception {
        assertQuery("SELECT x % 2 AS \"a.b\", count() c FROM long_sequence(4) GROUP BY \"a.b\" ORDER BY 1")
                .expectSize()
                .returns("""
                        a.b\tc
                        0\t2
                        1\t2
                        """);
    }

    @Test
    public void testQuotedDottedAliasInOrderBy() throws Exception {
        assertQuery("SELECT x AS \"a.b\" FROM long_sequence(3) ORDER BY \"a.b\" DESC")
                .expectSize()
                .returns("""
                        a.b
                        3
                        2
                        1
                        """);
    }

    @Test
    public void testQuotedDottedAliasInSampleBy() throws Exception {
        assertQuery("""
                SELECT ts, x % 2 AS "a.b", count() c
                FROM (SELECT timestamp_sequence(0, 1_800_000_000) ts, x FROM long_sequence(4)) TIMESTAMP(ts)
                SAMPLE BY 1h
                ORDER BY ts, "a.b"
                """)
                .timestamp("ts")
                .expectSize()
                .returns("""
                        ts\ta.b\tc
                        1970-01-01T00:00:00.000000Z\t0\t1
                        1970-01-01T00:00:00.000000Z\t1\t1
                        1970-01-01T01:00:00.000000Z\t0\t1
                        1970-01-01T01:00:00.000000Z\t1\t1
                        """);
    }

    @Test
    public void testQuotedDottedAliasOfSelectListCursorCall() throws Exception {
        assertMemoryLeak(() -> {
            final String select = "SELECT information_schema._pg_expandarray(ARRAY[1.0, 2.0]) AS \"r.c\" FROM long_sequence(1)";
            assertQuery(select)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("r.c\n");
            assertQuery("SELECT \"r.c\" FROM (" + select + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("r.c\n");
            assertQuery("SELECT long_sequence(2) AS \"r.c\" FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "cursor function cannot be used as a column [column=r.c]");
        });
    }

    @Test
    public void testQuotedDottedColumnAsJoinKey() throws Exception {
        assertQuery("""
                SELECT t1.x, t2.y
                FROM (SELECT x, x AS "a.b" FROM long_sequence(3)) t1
                JOIN (SELECT x y, x + 1 AS "t1.x" FROM long_sequence(3)) t2 ON "a.b" = "t1.x"
                ORDER BY t1.x""")
                .noRandomAccess()
                .returns("""
                        x\ty
                        2\t1
                        3\t2
                        """);
    }

    @Test
    public void testQuotedDottedColumnGivesItsParsedNameBack() throws Exception {
        assertQuotedDottedColumnGivesItsParsedNameBack("s1");
    }

    @Test
    public void testQuotedDottedColumnGivesItsParsedNameBackUnderExpressionAliases() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertQuotedDottedColumnGivesItsParsedNameBack("s_2");
    }

    @Test
    public void testQuotedDottedColumnInDistinct() throws Exception {
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            assertQuery("SELECT DISTINCT \"t.s\" FROM " + DOTTED_SOURCE + " ORDER BY 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t.s")
                    .returns("""
                            t.s
                            2024-01-01T00:00:00.000000Z
                            2024-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT DISTINCT \"t.s\", count() c FROM " + DOTTED_SOURCE + " GROUP BY \"t.s\" ORDER BY 1")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Stream Group By |       |       1 |
                            |  1 | └─Projection    |       |       1 |
                            |  2 |   └─Table Scan  | x     |       1 |
                            ------------------------------------------
                            
                              0 - keys: [t.s]
                                  values: [count() AS c]
                              1 - columns: [ts AS t.s]
                            
                            Note
                              - output ordered by t.s
                            """)
                    .withPlan("""
                            SelectedRecord
                                Distinct
                                  keys: t.s,c
                                    Async Stream Group By workers: 1
                                      keys: [t.s]
                                      values: [count(*)]
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                            """)
                    .noRandomAccess()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("""
                            t.s\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnInOrderByOverAliases() throws Exception {
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            assertQuery("SELECT \"t.s\", v w FROM " + DOTTED_SOURCE + " ORDER BY w * -1, \"t.s\"")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            t.s\tw
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-01T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnInWindowJoin() throws Exception {
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            assertQuery("SELECT \"t.s\", sum(p.v) pv FROM " + DOTTED_SOURCE + " a WINDOW JOIN x p RANGE BETWEEN 1 day PRECEDING AND CURRENT ROW")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t.s")
                    .returns("""
                            t.s\tpv
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnNameIsNoStoredColumnName() throws Exception {
        // the whole name a quoted dotted column keeps is no name a table or a view can store, and an alias renames it;
        // a materialized view requires the alias first, and names the column in full
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            final String select = "SELECT \"t.s\", v FROM " + DOTTED_SOURCE;
            final String message = "invalid column name [name=t.s, position=0]";
            final String createTable = "CREATE TABLE t2 AS (" + select + ")";
            assertExceptionNoLeakCheck(createTable, createTable.indexOf("\"t.s\""), message);
            final String createView = "CREATE VIEW v2 AS (" + select + ")";
            assertExceptionNoLeakCheck(createView, createView.indexOf("\"t.s\""), message);
            final String createMatView = "CREATE MATERIALIZED VIEW mv AS (SELECT \"t.s\", sum(v) s FROM " + DOTTED_SOURCE + " SAMPLE BY 1d)";
            assertExceptionNoLeakCheck(createMatView, createMatView.indexOf("\"t.s\""), "column 't.s' requires an explicit alias. Use: \"t.s\" AS your_column_name");
            execute("CREATE TABLE t2 AS (SELECT \"t.s\" ts2, v FROM " + DOTTED_SOURCE + ")");
            assertQuery("t2")
                    .noLeakCheck()
                    .timestamp("ts2")
                    .expectSize()
                    .returns("""
                            ts2\tv
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnStaysDesignatedInComputedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            final String computed = "SELECT \"t.s\", v + 1 w FROM " + DOTTED_SOURCE;
            assertQuery(computed)
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("""
                            t.s\tw
                            2024-01-01T00:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t3
                            """);
            assertQuery("SELECT \"t.s\", sum(w) s FROM (" + computed + ") SAMPLE BY 1d")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t.s")
                    .returns("""
                            t.s\ts
                            2024-01-01T00:00:00.000000Z\t2
                            2024-01-02T00:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnTwiceKeepsTheParsedNameOfTheSecond() throws Exception {
        // the first column takes the whole name, so the second keeps the name SqlParser gives a dotted column, the
        // part after its last dot
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
            assertQuery("SELECT \"t.s\", \"t.s\", v FROM ((SELECT ts AS \"t.s\", v FROM x) TIMESTAMP(\"t.s\"))")
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("""
                            t.s\ts\tv
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testQuotedDottedColumnKeepsItsNameInEveryOutput() throws Exception {
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            final String source = DOTTED_SOURCE;
            assertQuery("SELECT \"t.s\", v FROM " + source)
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("""
                            t.s\tv
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            """);
            assertQuery("SELECT \"t.s\", sum(v) FROM " + source + " SAMPLE BY 1d")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t.s")
                    .returns("""
                            t.s\tsum
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            """);
            assertQuery("SELECT \"t.s\", count() c FROM " + source + " GROUP BY \"t.s\" ORDER BY 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("t.s")
                    .returns("""
                            t.s\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
            assertQuery("SELECT \"t.s\", v FROM " + source + " ORDER BY \"t.s\" DESC")
                    .noLeakCheck()
                    .timestampDesc("t.s")
                    .expectSize()
                    .returns("""
                            t.s\tv
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-01T00:00:00.000000Z\t1
                            """);
        });
    }

    private static void createDottedSourceTable() throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO x VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
    }

    private void assertQuotedDottedColumnGivesItsParsedNameBack(String numberedName) throws Exception {
        // SqlParser names "t.s" after its last dot and the column s after it apart; the quoted column takes its whole
        // name, and the columns after it take the names SqlParser gives them where the quoted column has its whole name
        assertMemoryLeak(() -> {
            createDottedSourceTable();
            final String source = "(SELECT ts AS \"t.s\", v AS s FROM x)";
            assertQuery("SELECT \"t.s\", s FROM " + source)
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("""
                            t.s\ts
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            """);
            assertQuery("SELECT \"t.s\", s, s FROM " + source)
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("t.s\ts\t" + numberedName + "\n"
                            + "2024-01-01T00:00:00.000000Z\t1\t1\n"
                            + "2024-01-02T00:00:00.000000Z\t2\t2\n");
            assertQuery("SELECT s, \"t.s\", s FROM " + source)
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("s\tt.s\t" + numberedName + "\n"
                            + "1\t2024-01-01T00:00:00.000000Z\t1\n"
                            + "2\t2024-01-02T00:00:00.000000Z\t2\n");
            assertQuery("SELECT \"t.s\", s, " + numberedName + " FROM (SELECT ts AS \"t.s\", v AS s, v + 10 AS " + numberedName + " FROM x)")
                    .noLeakCheck()
                    .timestamp("t.s")
                    .expectSize()
                    .returns("t.s\ts\t" + numberedName + "\n"
                            + "2024-01-01T00:00:00.000000Z\t1\t11\n"
                            + "2024-01-02T00:00:00.000000Z\t2\t12\n");
        });
    }
}
