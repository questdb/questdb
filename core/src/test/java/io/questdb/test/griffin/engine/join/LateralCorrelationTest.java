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

import io.questdb.ParanoiaState;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class LateralCorrelationTest extends AbstractCairoTest {
    private static final String COMMA_FULL_FROM = " FROM a, LATERAL (SELECT a.k AS k FROM long_sequence(1)) b FULL JOIN c ON b.k=c.k";
    private static final String COMMA_FULL_ROWS = "k\tbk\tck\n7\tnull\t1\n7\tnull\t2\n7\t7\tnull\n";
    private static final String FULL_JOIN_CARRIER_ROWS = """
            id\taid\tbid
            1\tnull\t21
            1\t10\t20
            2\tnull\t20
            2\tnull\t21
            2\t10\tnull
            """;
    private static final String PER_OUTER_ROW_RIGHT_JOIN = """
            id\ttid\trid
            1\tnull\t101
            1\t10\t100
            2\tnull\t100
            2\tnull\t101
            """;

    @Test
    public void testAggregateAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.c, d.s FROM o JOIN LATERAL (SELECT count() c, sum(x) s FROM t WHERE k = o.k) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tc\ts
                            1\t3\t10
                            2\t3\t15
                            3\t2\t11
                            4\t0\tnull
                            """);
            assertQuery("SELECT o.id, d.s FROM o JOIN LATERAL (SELECT s FROM (SELECT k, sum(x) s FROM t) d WHERE d.k = o.k) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t10
                            2\t15
                            3\t11
                            """);
        });
    }

    @Test
    public void testBodyReadsOuterTableOnce() throws Exception {
        // Each body correlates on an equality, or on one besides filters that run after the join with the outer table,
        // so the query reads o once and joins no distinct outer values, whatever outer columns the body returns.
        assertMemoryLeak(() -> {
            createOuterOfAllKinds();
            for (String body : new String[]{
                    "SELECT a.id, o.m w FROM a WHERE a.k = o.k",
                    "SELECT a.id, o.s w FROM a WHERE a.k = o.k",
                    "SELECT a.id, o.m + a.v w FROM a WHERE a.k = o.k",
                    "SELECT a.id, o.m w FROM a JOIN b ON b.k = a.k WHERE a.k = o.k",
                    "SELECT a.id, a.v w FROM a WHERE a.k = o.k AND a.v > o.m",
                    // the filters of derived tables, and the filters over them
                    "SELECT id, w FROM (SELECT a.id, a.v w FROM a WHERE a.k = o.k AND a.v > o.m)",
                    "SELECT id, v w FROM (SELECT * FROM a WHERE a.k = o.k AND v > o.m) s WHERE v < o.m + 100",
                    "SELECT id, w FROM (SELECT id, v + 1 w, k FROM (SELECT * FROM a ORDER BY v) WHERE v > o.m) s WHERE k = o.k AND w < o.m + 100",
                    "SELECT id, w FROM (SELECT id, v * 2 w FROM a WHERE k = o.k AND v > o.m) WHERE w < 250",
                    "SELECT id, w FROM (SELECT id, v * 2 x, v + 1 w FROM a WHERE k = o.k AND v > o.m) WHERE x < 250",
                    "SELECT id, w FROM (SELECT id, v + 10 w FROM a WHERE k = o.k) WHERE w = o.m",
                    "SELECT id, w FROM (SELECT id, v * 2 x, v + 1 w FROM a WHERE k = o.k) WHERE x > o.m",
                    // a filter of the first input of a join
                    "SELECT a.id, b.id w FROM a JOIN b ON b.k = a.k WHERE a.k = o.k AND a.v > o.m",
                    "SELECT a.id, CASE WHEN b.v > o.m THEN b.id ELSE 0 END w FROM a JOIN b ON b.k = a.k WHERE a.k = o.k AND a.v > o.m",
                    "SELECT a.id, b.id w FROM a LEFT JOIN b ON b.k = a.k AND b.v > 20 WHERE a.k = o.k AND a.v > o.m",
                    // outer joins that the filter reduces
                    "SELECT a.id, b.id w FROM a RIGHT JOIN b ON b.k = a.k WHERE a.k = o.k",
                    "SELECT id, w FROM (SELECT a.id, b.id w, a.k FROM a FULL JOIN b ON b.k = a.k) WHERE k = o.k",
            }) {
                assertBodyPerOuterRow(body, 1);
            }
            // the derived table computes x from its w, and a value from a value that the derived table computes: the distinct
            // outer values join a on the key
            assertBodyPerOuterRow("SELECT id, x w FROM (SELECT id, v + 1 w, w * 2 x FROM a WHERE k = o.k AND v > o.m) WHERE x < 250", 2);
            assertBodyPerOuterRow("SELECT id, w - 1 w FROM (SELECT id, v + o.m w, v FROM a WHERE k = o.k AND v > o.m) WHERE w < 250 AND v > 20", 2);
        });
    }

    @Test
    public void testBodySortsByOuterColumn() throws Exception {
        // An outer column is one value for the rows of each outer row, so it orders none of them.
        assertMemoryLeak(() -> {
            createOuterOfAllKinds();
            assertBodyPerOuterRow("SELECT a.id, a.v w FROM a WHERE a.k = o.k ORDER BY o.m", 1);
            assertBodyPerOuterRow("SELECT a.id, o.m w FROM a WHERE a.k = o.k ORDER BY o.m DESC, a.id", 1);
            assertBodyPerOuterRow("SELECT a.id, o.m w FROM a WHERE a.k = o.k ORDER BY w, a.id DESC LIMIT 1", 2);
            assertBodyPerOuterRow("SELECT a.id, a.v w FROM a WHERE a.k = o.k ORDER BY o.s DESC, a.v DESC, a.id LIMIT 2", 1);
            assertBodyPerOuterRow("SELECT a.id, a.v w FROM a WHERE a.v > o.m ORDER BY o.m, o.s, a.id DESC LIMIT 2", 2);
        });
    }

    @Test
    public void testBodyReturnsOuterArray() throws Exception {
        // no constant holds the NULL of an array that an unmatched row of a LEFT join returns, so the body returns it
        assertMemoryLeak(() -> {
            createOuterOfAllKinds();
            assertBodyPerOuterRow("SELECT a.id, o.arr w FROM a WHERE a.k = o.k", 1, 2);
            assertBodyPerOuterRow("SELECT a.id, o.arr w FROM a JOIN b ON b.id = a.id + 50 WHERE b.k = o.k", 1, 2);
        });
    }

    @Test
    public void testCorrelationKeyAcrossTypes() throws Exception {
        // {type of o.k, type of a.k, v1, v2, the value only o holds, the value only a holds}: a value that only one side
        // holds is out of the range of the other type, or between two of its values, where the types differ that way.
        final String[][] cases = {
                {"INT", "INT", "1", "2", "3", "4"},
                {"INT", "LONG", "1", "2", "3", "4_294_967_297"},
                {"LONG", "INT", "1", "2", "4_294_967_297", "4"},
                {"SHORT", "INT", "1", "2", "3", "65_537"},
                {"INT", "DOUBLE", "1", "2", "3", "1.5"},
                {"STRING", "VARCHAR", "'a'", "'b'", "'c'", "'d'"},
                {"SYMBOL", "STRING", "'a'", "'b'", "'c'", "'d'"},
                {"VARCHAR", "SYMBOL", "'a'", "'b'", "'c'", "'d'"},
                {"TIMESTAMP", "TIMESTAMP_NS", "'2024-01-01'", "'2024-01-02'", "'2400-01-01'", "'2024-01-01T00:00:00.000000001Z'"},
                {"TIMESTAMP_NS", "TIMESTAMP", "'2024-01-01'", "'2024-01-02'", "'2024-01-01T00:00:00.000000001Z'", "'2400-01-01'"},
                {"DATE", "TIMESTAMP", "'2024-01-01'", "'2024-01-02'", "'2400-01-01'", "'2024-01-01T00:00:00.000001Z'"},
                {"TIMESTAMP", "DATE", "'2024-01-01'", "'2024-01-02'", "'2024-01-01T00:00:00.000001Z'", "'2400-01-01'"},
        };
        assertMemoryLeak(() -> {
            for (String[] c : cases) {
                final boolean hasNull = !c[0].equals("SHORT");
                execute("CREATE TABLE o (id INT, k " + c[0] + ")");
                execute("CREATE TABLE a (id INT, k " + c[1] + ")");
                execute("CREATE TABLE one (x INT)");
                execute("INSERT INTO o VALUES (1, " + c[2] + "), (2, " + c[3] + "), (4, " + c[4] + ")" + (hasNull ? ", (3, NULL)" : ""));
                execute("INSERT INTO a VALUES (10, " + c[2] + "), (11, " + c[2] + "), (12, " + c[3] + "), (14, " + c[5] + ")" + (hasNull ? ", (13, NULL)" : ""));
                execute("INSERT INTO one VALUES (0)");
                final String matches = "id\taid\n1\t10\n1\t11\n2\t12\n" + (hasNull ? "3\t13\n" : "");
                for (String body : new String[]{
                        "SELECT a.id aid FROM a WHERE a.k = o.k",
                        "SELECT a.id aid, o.k FROM a WHERE a.k = o.k",
                        "SELECT a.id aid, a.k FROM a WHERE a.k = o.k",
                        "SELECT a.id aid FROM one JOIN a ON a.k = o.k",
                        "SELECT DISTINCT a.id aid, a.k FROM a WHERE o.k = a.k",
                        "SELECT aid FROM (SELECT a.id aid, a.k FROM a) WHERE k = o.k",
                }) {
                    assertRowsOf("SELECT o.id, l.aid FROM o JOIN LATERAL (" + body + ") l ORDER BY 1, 2", matches);
                    assertRowsOf("SELECT o.id, l.aid FROM o LEFT JOIN LATERAL (" + body + ") l ON true ORDER BY 1, 2", matches + "4\tnull\n");
                }
                assertRowsOf(
                        "SELECT o.id, l.aid FROM o JOIN LATERAL (SELECT a.id aid FROM a WHERE a.k = o.k ORDER BY a.id DESC LIMIT 1) l ORDER BY 1",
                        "id\taid\n1\t11\n2\t12\n" + (hasNull ? "3\t13\n" : "")
                );
                assertRowsOf(
                        "SELECT o.id, l.n FROM o JOIN LATERAL (SELECT count(*) n FROM a WHERE a.k = o.k) l ORDER BY 1",
                        "id\tn\n1\t2\n2\t1\n" + (hasNull ? "3\t1\n" : "") + "4\t0\n"
                );
                execute("DROP TABLE o");
                execute("DROP TABLE a");
                execute("DROP TABLE one");
            }
        });
    }

    @Test
    public void testLeftLateralProjectedSymbolCastPreservesSymbolTypeAndMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 99)");
            execute("CREATE TABLE i (k INT, v INT)");
            execute("INSERT INTO i VALUES (1, 10), (1, 20), (2, 30)");

            final String sql = "SELECT o.id, lat.v, lat.x FROM o LEFT JOIN LATERAL (SELECT i.v, ('p_' || o.id)::SYMBOL x FROM i WHERE i.k = o.k) lat ON true ORDER BY o.id, lat.v";
            final String oracle = "SELECT o.id, lat.v, lat.x FROM o LEFT JOIN LATERAL (SELECT i.v, ('p_' || o.id)::VARCHAR x FROM i WHERE i.k = o.k) lat ON true ORDER BY o.id, lat.v";
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(2));
            }
            assertSqlCursors(oracle, "SELECT id, v, x::VARCHAR x FROM (" + sql + ")");
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tx
                            1\t10\tp_1
                            1\t20\tp_1
                            2\t30\tp_2
                            3\tnull\t
                            """);

            final String groupedSql = "SELECT lat.x, count() c FROM o LEFT JOIN LATERAL (SELECT i.v, ('p_' || o.id)::SYMBOL x FROM i WHERE i.k = o.k) lat ON true GROUP BY lat.x ORDER BY lat.x";
            final String groupedOracle = "SELECT lat.x, count() c FROM o LEFT JOIN LATERAL (SELECT i.v, ('p_' || o.id)::VARCHAR x FROM i WHERE i.k = o.k) lat ON true GROUP BY lat.x ORDER BY lat.x";
            assertSqlCursors(groupedOracle, "SELECT x::VARCHAR x, c FROM (" + groupedSql + ")");
            assertQuery(groupedSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            \t1
                            p_1\t2
                            p_2\t1
                            """);
        });
    }

    @Test
    public void testScalarLateralConstantInConstantSensitiveFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, d DECIMAL(10,3), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                    (1, 1, 1.234m, '2024-01-01T00:00:00Z'),
                    (2, 2, 2.345m, '2024-01-01T01:00:00Z'),
                    (3, 99, 3.456m, '2024-01-01T02:00:00Z')
                    """);
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20)");

            final String roundSql = """
                    SELECT o.id, round(o.d, lat.s) r, typeOf(round(o.d, lat.s)) t
                    FROM o
                    JOIN LATERAL (SELECT count() c, 2 AS s FROM t WHERE t.k = o.k) lat
                    ORDER BY o.id
                    """;
            assertQuery(roundSql)
                    .noLeakCheck()
                    .returns("""
                            id\tr\tt
                            1\t1.230\tDECIMAL(11,3)
                            2\t2.350\tDECIMAL(11,3)
                            3\t3.460\tDECIMAL(11,3)
                            """);

            final String datediffSql = """
                    SELECT o.id, datediff(lat.p, o.ts, o.ts) diff
                    FROM o
                    JOIN LATERAL (SELECT count() c, '!' AS p FROM t WHERE t.k = o.k) lat
                    ORDER BY o.id
                    """;
            assertQuery(datediffSql)
                    .noLeakCheck()
                    .returns("""
                            id\tdiff
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
        });
    }

    @Test
    public void testAggregateProjectionAliases() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT m.a AS outer_a, l.*
                    FROM (SELECT 100 AS a, 200 AS b, 300 AS c) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, a+1 AS b, count() AS n FROM long_sequence(2)
                    ) l ORDER BY 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            outer_a\ta\tb\tn
                            100\t1\t2\t1
                            100\t2\t3\t1
                            """);
            assertQuery("SELECT x AS a, a+1 AS b, count() AS n FROM long_sequence(2) ORDER BY a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a\tb\tn
                            1\t2\t1
                            2\t3\t1
                            """);
            assertQuery("SELECT s.x AS a, a+s.x AS b, count() AS n FROM long_sequence(2) s ORDER BY a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a\tb\tn
                            1\t2\t1
                            2\t4\t1
                            """);
            assertQuery("""
                    SELECT m.a AS outer_a, l.*
                    FROM (SELECT 100 AS a, 200 AS b, 300 AS c) m
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT x AS a, a+1 AS b, count() AS n FROM long_sequence(2)
                    ) l ORDER BY 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            outer_a\ta\tb\tn
                            100\t1\t2\t1
                            100\t2\t3\t1
                            """);
        });
    }

    @Test
    public void testAggregateProjectionAliasesInOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT DISTINCT x AS a, a+1 AS b, count() AS n
                    FROM long_sequence(2) ORDER BY a+2 DESC
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tn
                            2\t3\t1
                            1\t2\t1
                            """);
            assertQuery("""
                    SELECT l.* FROM (SELECT 100 AS a) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, count()+1 AS n FROM long_sequence(2)
                        ORDER BY a+1 DESC LIMIT 1
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tn
                            2\t2
                            """);
            assertQuery("""
                    SELECT x AS a, count()+1 AS n
                    FROM (SELECT x, 3-x AS a FROM long_sequence(2)) ORDER BY a+1
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tn
                            2\t2
                            1\t2
                            """);
        });
    }

    @Test
    public void testAggregateProjectionAliasesHideOuterColumns() throws Exception {
        // the alias a and the outer column m.a are different values, although both can be read as a
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alias_values (x LONG, y LONG)");
            execute("INSERT INTO alias_values VALUES (1, 9), (1, 9), (2, 5), (3, 3)");
            // a later select expression reads the alias
            assertQuery("""
                    SELECT m.a, l.b, l.c, l.n FROM (SELECT 10 AS a) m
                    CROSS JOIN LATERAL (SELECT x AS a, a+1 AS b, m.a+1 AS c, count() AS n FROM alias_values) l ORDER BY l.b
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tc\tn
                            10\t2\t11\t2
                            10\t3\t11\t1
                            10\t4\t11\t1
                            """);
            // so does ORDER BY: a+y is -y, where m.a+y would return the smallest y
            assertQuery("""
                    SELECT l.y, l.n FROM (SELECT 10 AS a) m
                    CROSS JOIN LATERAL (SELECT -2*y AS a, y, count() AS n FROM alias_values GROUP BY y, m.a+y ORDER BY a+y LIMIT 1) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            y\tn
                            9\t2
                            """);
            // without the alias the unqualified name reads the outer column
            assertQuery("""
                    SELECT l.y, l.n FROM (SELECT 10 AS a) m
                    CROSS JOIN LATERAL (SELECT y, count() AS n FROM alias_values GROUP BY y, m.a+y ORDER BY a+y LIMIT 1) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            y\tn
                            3\t1
                            """);
        });
    }

    @Test
    public void testAggregateProjectionAliasesPreserveNullsAndSourcePrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alias_values (x LONG)");
            execute("INSERT INTO alias_values VALUES (1), (1), (2), (NULL), (NULL)");
            assertQuery("""
                    SELECT l.* FROM (SELECT 100 AS a) m
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT x AS a, a+1 AS b, coalesce(a, 99) AS c, m.a+1 AS outer_a, count() AS n
                        FROM alias_values
                    ) l ORDER BY a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\touter_a\tn
                            null\tnull\t99\t101\t2
                            1\t2\t1\t101\t2
                            2\t3\t2\t101\t1
                            """);
            execute("ALTER TABLE alias_values ADD COLUMN a LONG");
            execute("INSERT INTO alias_values VALUES (3, 30)");
            assertQuery("""
                    SELECT l.* FROM (SELECT 100 AS a) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, a+1 AS b, m.a+1 AS outer_a, count() AS n FROM alias_values
                    ) l ORDER BY a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\touter_a\tn
                            null\tnull\t101\t2
                            1\tnull\t101\t2
                            2\tnull\t101\t1
                            3\t31\t101\t1
                            """);
        });
    }

    @Test
    public void testAggregateProjectionAliasesPreserveValidation() throws Exception {
        assertMemoryLeak(() -> {
            assertException("SELECT x AS a, sum(a) FROM long_sequence(2)", 19, "Invalid column: a");
            assertException("SELECT count() AS a, a+1 AS b FROM long_sequence(2)", 21, "Invalid column: a");
            assertException("SELECT x+1 AS a, a+1 AS b, count() FROM long_sequence(2)", 17, "Invalid column: a");
            assertException("SELECT s.x AS a, s.a+1 AS b, count() FROM long_sequence(2) s", 17, "Invalid column: s.a");
            assertException(
                    "SELECT x AS a, a+1 AS b, count() FROM long_sequence(2) GROUP BY x",
                    15,
                    "Invalid column: a"
            );
            assertException(
                    "SELECT x AS a, x+1 AS b, count() FROM long_sequence(2) GROUP BY x+1",
                    7,
                    "column must appear in GROUP BY clause or aggregate function"
            );
        });
    }

    @Test
    public void testAsofAndLtJoinOverCorrelatedSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalJoinTables();
            assertOverCorrelatedSlaveAndPerKeyUnion("SELECT b.id, c.x FROM b ASOF JOIN (SELECT * FROM c WHERE k = %s) c", """
                    k\tid\tx
                    null\t1\tnull
                    null\t2\t30
                    null\t3\t31
                    null\t4\t31
                    1\t1\t10
                    1\t2\t10
                    1\t3\t12
                    1\t4\t12
                    2\t1\tnull
                    2\t2\t20
                    2\t3\t21
                    2\t4\t21
                    3\t1\tnull
                    3\t2\tnull
                    3\t3\tnull
                    3\t4\tnull
                    """);
            assertOverCorrelatedSlaveAndPerKeyUnion("SELECT b.id, c.x FROM b LT JOIN (SELECT * FROM c WHERE k = %s) c", """
                    k\tid\tx
                    null\t1\tnull
                    null\t2\t30
                    null\t3\t30
                    null\t4\t30
                    1\t1\t10
                    1\t2\t10
                    1\t3\t11
                    1\t4\t11
                    2\t1\tnull
                    2\t2\t20
                    2\t3\t21
                    2\t4\t21
                    3\t1\tnull
                    3\t2\tnull
                    3\t3\tnull
                    3\t4\tnull
                    """);
            assertOverCorrelatedSlaveAndPerKeyUnion("SELECT b.id, c.x FROM b ASOF JOIN (SELECT * FROM c WHERE k = %s) c ON (k)", """
                    k\tid\tx
                    null\t1\tnull
                    null\t2\tnull
                    null\t3\tnull
                    null\t4\t31
                    1\t1\t10
                    1\t2\tnull
                    1\t3\t12
                    1\t4\tnull
                    2\t1\tnull
                    2\t2\t20
                    2\t3\tnull
                    2\t4\tnull
                    3\t1\tnull
                    3\t2\tnull
                    3\t3\tnull
                    3\t4\tnull
                    """);
        });
    }

    @Test
    public void testAsofJoinBeforeCorrelatedRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (10, 1, '2024-01-01T00:00:01.000000Z'), (11, 2, '2024-01-01T00:00:03.000000Z')");
            execute("CREATE TABLE q (qid INT, qk INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO q VALUES
                    (50, 1, '2024-01-01T00:00:00.000000Z'),
                    (51, 2, '2024-01-01T00:00:02.000000Z'),
                    (52, 1, '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (100, 1), (101, 2)");
            assertQuery("""
                    SELECT o.id, l.aid, l.qid, l.rid FROM o JOIN LATERAL (
                        SELECT a.id aid, q.qid, r.id rid
                        FROM a ASOF JOIN (SELECT qid, ts FROM q WHERE qk = o.k) q
                        RIGHT JOIN r ON r.k = a.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tqid\trid
                            1\t10\t50\t100
                            1\t11\t50\t101
                            2\t10\tnull\t100
                            2\t11\t51\t101
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.qid, l.rid FROM o JOIN LATERAL (
                        SELECT a.id aid, q.qid, r.id rid
                        FROM a ASOF JOIN q RIGHT JOIN r ON r.k = a.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tqid\trid
                            1\tnull\tnull\t101
                            1\t10\t50\t100
                            2\tnull\tnull\t100
                            2\t11\t51\t101
                            """);
        });
    }

    @Test
    public void testCorrelationOverRecordSourceCopiesItsFields() throws Exception {
        assertMemoryLeak(() -> {
            // the OID of pg_class is 1259 in PostgreSQL
            for (String[] c : new String[][]{{"3", "0"}, {"1259", "1"}}) {
                assertQuery("""
                        SELECT t.v, q.c
                        FROM (SELECT (pg_catalog.pg_class()).oid v) t
                        JOIN LATERAL (
                            SELECT count() c FROM long_sequence(%s) l WHERE l.x::INT = t.v
                        ) q
                        """.formatted(c[0])
                ).noLeakCheck().noRandomAccess().sizeMayVary().returns("v\tc\n1259\t" + c[1] + "\n");
            }
        });
    }

    @Test
    public void testCommaGroupLateralFirstInput() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("INSERT INTO c VALUES (7)");
            assertQuery("""
                    SELECT a.k, b.k bk, c.k ck
                    FROM a, LATERAL (SELECT a.k AS k FROM long_sequence(1)) b
                    RIGHT JOIN c ON b.k=c.k ORDER BY a.k, b.k, c.k
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tbk\tck
                            7\tnull\t1
                            7\tnull\t2
                            7\t7\t7
                            """);
            execute("CREATE TABLE d (q INT)");
            execute("INSERT INTO d VALUES (10), (20)");
            assertQuery("""
                    SELECT a.k, d.q, b.k bk, c.k ck, s.v
                    FROM a, d, LATERAL (SELECT a.k AS k FROM long_sequence(1)) b
                    RIGHT JOIN c ON b.k=c.k AND d.q>0
                    CROSS JOIN LATERAL (SELECT a.k+d.q+b.k+c.k AS v FROM long_sequence(1)) s
                    ORDER BY a.k, d.q, b.k, c.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tq\tbk\tck\tv
                            null\tnull\tnull\t1\tnull
                            null\tnull\tnull\t2\tnull
                            7\t10\t7\t7\t31
                            7\t20\t7\t7\t41
                            """);
        });
    }

    @Test
    public void testCommaGroupLateralFullOutputIdentity() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            final String original = "SELECT a.k,b.k bk,c.k ck FROM a, LATERAL (SELECT a.k AS k FROM long_sequence(1)) b FULL JOIN c ON b.k=c.k";
            final boolean isParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
            ParanoiaState.PLAN_PARANOIA_MODE = false;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Compile the verbatim production reproducer without assuming unordered row order.
                try (RecordCursorFactory factory = compiler.compile(original, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(3, factory.getMetadata().getColumnCount());
                }
            } finally {
                ParanoiaState.PLAN_PARANOIA_MODE = isParanoia;
            }
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = 0; mode < 4; mode++) {
                    sqlExecutionContext.setJitMode(mode < 2 ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        compiler.setFullFatJoins((mode & 1) != 0);
                        assertFullOutput(compiler, original + " ORDER BY bk,ck", COMMA_FULL_ROWS);
                        assertFullOutput(compiler, original.replace("FULL JOIN", "RIGHT JOIN") + " ORDER BY ck", "k\tbk\tck\n7\tnull\t1\n7\tnull\t2\n");
                        assertFullOutput(compiler, original.replace("SELECT a.k AS k", "SELECT 7 AS k") + " ORDER BY bk,ck", COMMA_FULL_ROWS);
                        assertFullOutput(compiler, original.replace("FROM a,", "FROM a CROSS JOIN") + " ORDER BY bk,ck", "k\tbk\tck\nnull\tnull\t1\nnull\tnull\t2\n7\t7\tnull\n");
                        assertFullOutput(compiler, "SELECT b.k" + COMMA_FULL_FROM + " ORDER BY b.k", "k\nnull\nnull\n7\n");
                        assertFullOutput(compiler, "SELECT c.k" + COMMA_FULL_FROM + " ORDER BY c.k", "k\nnull\n1\n2\n");
                        assertFullOutput(compiler, "SELECT a.k+0 k,b.k+0 bk,c.k+0 ck" + COMMA_FULL_FROM + " ORDER BY bk,ck", COMMA_FULL_ROWS);
                        assertFullOutput(compiler, "SELECT *" + COMMA_FULL_FROM + " ORDER BY b.k,c.k", "k\tk1\tk2\n7\tnull\t1\n7\tnull\t2\n7\t7\tnull\n");
                        assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck" + COMMA_FULL_FROM + " WHERE c.k=1", "k\tbk\tck\n7\tnull\t1\n");
                        assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck" + COMMA_FULL_FROM + " WHERE b.k IS NULL ORDER BY ck", "k\tbk\tck\n7\tnull\t1\n7\tnull\t2\n");
                        assertFullOutput(compiler, "SELECT a.k,COUNT(*) n,COUNT(b.k) nb,COUNT(c.k) nc,SUM(coalesce(b.k,0)+coalesce(c.k,0)) total" + COMMA_FULL_FROM,
                                "k\tn\tnb\tnc\ttotal\n7\t3\t1\t2\t10\n");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testCommaGroupLateralFullDeferredEqualityCarrierWidths() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("INSERT INTO c VALUES (7)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (2),(3)");
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final boolean isFullFat = mode == 1;
                    compiler.setFullFatJoins(isFullFat);
                    for (int alias = 0; alias < 2; alias++) {
                        final String key = alias == 0 ? "k" : "exposed";
                        final String slave = "(SELECT k AS " + key + " FROM c WHERE k=a.k) s";
                        final String body = " FROM (SELECT a.k k FROM long_sequence(1)) b FULL JOIN " + slave + " ON b.k=s." + key;
                        final String wrapper = " FROM a CROSS JOIN LATERAL (SELECT b.k bk,s." + key + " ck" + body + ") l";
                        assertFullOutput(compiler, "SELECT a.k,l.bk,l.ck" + wrapper, "k\tbk\tck\n7\t7\t7\n");
                        assertCarrierWidths(compiler, "SELECT COUNT(*) n" + wrapper, "n\n1\n", 1, true, false, isFullFat);
                        assertCarrierWidths(compiler, "SELECT a.k" + wrapper, "k\n7\n", 1, true, false, isFullFat);
                        final String rightThenFull = " FROM a CROSS JOIN LATERAL (SELECT b.k bk,s." + key + " ck,d.k dk"
                                + body.replace("FULL JOIN", "RIGHT JOIN") + " FULL JOIN d ON s." + key + "=d.k) l";
                        assertCarrierWidths(compiler, "SELECT COUNT(*) n" + rightThenFull, "n\n3\n", 1, true, false, isFullFat);
                        assertFullOutput(compiler, "SELECT a.k,l.bk,l.ck,l.dk" + rightThenFull + " ORDER BY bk,ck,dk",
                                "k\tbk\tck\tdk\n7\tnull\tnull\t2\n7\tnull\tnull\t3\n7\t7\t7\tnull\n");
                        assertFullOutput(compiler, "SELECT a.k,l.bk,l.ck,l.dk FROM a CROSS JOIN LATERAL (SELECT b.k bk,s." + key + " ck,d.k dk"
                                        + body + " RIGHT JOIN d ON s." + key + "=d.k) l ORDER BY dk",
                                "k\tbk\tck\tdk\n7\tnull\tnull\t2\n7\tnull\tnull\t3\n");
                    }
                    assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck" + COMMA_FULL_FROM + " WHERE c.k=a.k", "k\tbk\tck\n7\t7\t7\n");
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralFullLaterReferences() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("CREATE TABLE d AS (SELECT 2 k)");
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(mode == 1);
                    assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck,d.k dk,s.v" + COMMA_FULL_FROM + """
                             LEFT JOIN d ON d.k=c.k,
                             LATERAL (SELECT a.k+coalesce(b.k,0)+coalesce(c.k,0) v FROM long_sequence(1)) s
                             ORDER BY bk,ck
                            """, "k\tbk\tck\tdk\tv\n7\tnull\t1\tnull\t8\n7\tnull\t2\t2\t9\n7\t7\tnull\tnull\t14\n");
                    assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck,s.v" + COMMA_FULL_FROM + """
                            , LATERAL (SELECT a.k+coalesce(b.k,0)+coalesce(c.k,0) v FROM (SELECT 99 k) a) s
                             ORDER BY bk,ck
                            """, "k\tbk\tck\tv\n7\tnull\t1\t100\n7\tnull\t2\t101\n7\t7\tnull\t106\n");
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralFullNullsAndDuplicates() throws Exception {
        assertMemoryLeak(() -> {
            createAKeyOnly("(1,7),(2,7),(3,NULL),(4,8)");
            execute("CREATE TABLE c (id INT,k INT)");
            execute("INSERT INTO c VALUES (10,7),(11,7),(12,1),(13,NULL)");
            final String sql = """
                    SELECT a.id,b.k bk,b.present,c.id cid,c.k ck
                    FROM a, LATERAL (SELECT a.k k,1 present FROM long_sequence(1)) b
                    FULL JOIN c ON b.k=c.k ORDER BY a.id,c.id
                    """;
            final String expected = """
                    id\tbk\tpresent\tcid\tck
                    1\t7\t1\t10\t7
                    1\t7\t1\t11\t7
                    1\tnull\tnull\t12\t1
                    1\tnull\tnull\t13\tnull
                    2\t7\t1\t10\t7
                    2\t7\t1\t11\t7
                    2\tnull\tnull\t12\t1
                    2\tnull\tnull\t13\tnull
                    3\tnull\tnull\t10\t7
                    3\tnull\tnull\t11\t7
                    3\tnull\tnull\t12\t1
                    3\tnull\t1\t13\tnull
                    4\t8\t1\tnull\tnull
                    4\tnull\tnull\t10\t7
                    4\tnull\tnull\t11\t7
                    4\tnull\tnull\t12\t1
                    4\tnull\tnull\t13\tnull
                    """;
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(mode == 1);
                    assertFullOutput(compiler, sql, expected);
                    assertFullOutput(compiler, sql.replace("FROM a,", "FROM (SELECT * FROM a WHERE k<0) a,"), "id\tbk\tpresent\tcid\tck\n");
                    assertFullOutput(compiler, "SELECT COUNT(*) n" + COMMA_FULL_FROM.replace("long_sequence(1)", "long_sequence(1) WHERE a.k<0"), "n\n16\n");
                    assertFullOutput(compiler, sql.replace("FULL JOIN c", "FULL JOIN (SELECT * FROM c WHERE id<0) c"),
                            "id\tbk\tpresent\tcid\tck\n1\t7\t1\tnull\tnull\n2\t7\t1\tnull\tnull\n3\tnull\t1\tnull\tnull\n4\t8\t1\tnull\tnull\n");
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralMultipleFullOutputIdentity() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (2),(3)");
            final String from = COMMA_FULL_FROM + " FULL JOIN d ON c.k=d.k";
            final String expected = "k\tbk\tck\tdk\n7\tnull\tnull\t3\n7\tnull\t1\tnull\n7\tnull\t2\t2\n7\t7\tnull\tnull\n";
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(mode == 1);
                    assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck,d.k dk" + from + " ORDER BY bk,ck,dk", expected);
                    assertFullOutput(compiler, "SELECT a.k,b.k bk,c.k ck,d.k dk" + COMMA_FULL_FROM + " RIGHT JOIN d ON c.k=d.k ORDER BY dk",
                            "k\tbk\tck\tdk\n7\tnull\t2\t2\n7\tnull\tnull\t3\n");
                    assertFullOutput(compiler, "SELECT z.k,l.bk,l.ck,l.dk FROM a z CROSS JOIN LATERAL (SELECT b.k bk,c.k ck,d.k dk"
                            + from.replace("FROM a,", "FROM (SELECT z.k k) a,") + ") l ORDER BY bk,ck,dk", expected);
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralFullMetadataAndTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT,s SYMBOL,v STRING,ts TIMESTAMP,d DOUBLE) TIMESTAMP(ts)");
            execute("CREATE TABLE c (k INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (7,'tag','value','2020-01-01',1.5)");
            execute("INSERT INTO c VALUES (1,'2020-01-02')");
            final String from = " FROM a, LATERAL (SELECT a.k k,a.s s,a.v v,a.ts ts,a.d d FROM long_sequence(1)) b FULL JOIN c ON b.k=c.k";
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(mode == 1);
                    final String sql = "SELECT a.ts,b.s,b.v,b.ts bts,b.d,c.ts cts" + from + " ORDER BY a.ts,b.k";
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(1));
                        Assert.assertEquals(ColumnType.STRING, factory.getMetadata().getColumnType(2));
                        Assert.assertEquals(ColumnType.TIMESTAMP, factory.getMetadata().getColumnType(3));
                        Assert.assertEquals(ColumnType.DOUBLE, factory.getMetadata().getColumnType(4));
                        assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").inferRandomAccess().sizeMayVary().returns("""
                                ts\ts\tv\tbts\td\tcts
                                2020-01-01T00:00:00.000000Z\t\t\t\tnull\t2020-01-02T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z\ttag\tvalue\t2020-01-01T00:00:00.000000Z\t1.5\t
                                """);
                    }
                    try (RecordCursorFactory factory = compiler.compile("SELECT c.ts" + from, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
                    }
                    try (RecordCursorFactory factory = compiler.compile("SELECT l.ts FROM a CROSS JOIN LATERAL (SELECT c.ts FROM (SELECT a.k k) b FULL JOIN c ON b.k=c.k) l", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
                    }
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralFullCompilerReuse() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("CREATE TABLE d AS (SELECT 2 k)");
            final String sql = "SELECT a.k,b.k bk,c.k ck" + COMMA_FULL_FROM + " ORDER BY bk,ck";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertFullOutput(compiler, sql, COMMA_FULL_ROWS);
                assertFullOutput(compiler, "SELECT COUNT(*) n" + COMMA_FULL_FROM + " FULL JOIN d ON c.k=d.k", "n\n3\n");
                assertQuery("SELECT missing FROM a").withCompiler(compiler).noLeakCheck().fails(7, "Invalid column: missing");
                assertFullOutput(compiler, sql, COMMA_FULL_ROWS);
            }
            assertQuery(sql).noLeakCheck().expectSize()
                    .mutateWith("INSERT INTO c VALUES (7)")
                    .returns(COMMA_FULL_ROWS, "k\tbk\tck\n7\tnull\t1\n7\tnull\t2\n7\t7\t7\n");
        });
    }

    @Test
    public void testCommaGroupLateralFullCarrierWidths() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (2),(3)");
            for (int mode = 0; mode < 2; mode++) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    final boolean isFullFat = mode == 1;
                    compiler.setFullFatJoins(isFullFat);
                    for (int fullCount = 1; fullCount <= 2; fullCount++) {
                        final String tail = fullCount == 1 ? "" : " FULL JOIN d ON c.k=d.k";
                        final String columns = fullCount == 1 ? "b.k bk,c.k ck" : "b.k bk,c.k ck,d.k dk";
                        final String wrapper = " FROM a CROSS JOIN LATERAL (SELECT " + columns
                                + " FROM (SELECT a.k AS k FROM long_sequence(1)) b FULL JOIN c ON b.k=c.k" + tail + ") l";
                        final String prefixRows = fullCount == 1 ? "k\n7\n7\n7\n" : "k\n7\n7\n7\n7\n";
                        final String countRows = "n\n" + (fullCount + 2) + "\n";
                        assertCarrierWidths(compiler, "SELECT a.k" + COMMA_FULL_FROM + tail, prefixRows, fullCount, false, false, isFullFat);
                        assertCarrierWidths(compiler, "SELECT COUNT(*) n" + COMMA_FULL_FROM + tail, countRows, fullCount, false, false, isFullFat);
                        assertCarrierWidths(compiler, "SELECT a.k" + wrapper, prefixRows, fullCount, true, false, isFullFat);
                        assertCarrierWidths(compiler, "SELECT COUNT(*) n" + wrapper, countRows, fullCount, true, false, isFullFat);
                        final String rows = fullCount == 1 ? COMMA_FULL_ROWS : "k\tbk\tck\tdk\n7\tnull\tnull\t3\n7\tnull\t1\tnull\n7\tnull\t2\t2\n7\t7\tnull\tnull\n";
                        final String order = fullCount == 1 ? " ORDER BY bk,ck" : " ORDER BY bk,ck,dk";
                        assertCarrierWidths(compiler, "SELECT a.k," + columns + COMMA_FULL_FROM + tail + order, rows, fullCount, false, true, isFullFat);
                        assertCarrierWidths(compiler, "SELECT a.k,l.bk,l.ck" + (fullCount == 1 ? "" : ",l.dk") + wrapper + order, rows, fullCount, true, true, isFullFat);
                    }
                }
            }
        });
    }

    @Test
    public void testCommaGroupLateralNestedMultiplePrefix() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            execute("CREATE TABLE d (q INT)");
            execute("INSERT INTO d VALUES (10), (20)");
            assertQuery("""
                    SELECT a.k, d.q, s.v FROM a, d, b RIGHT JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (
                        SELECT t.v FROM long_sequence(1) n
                        CROSS JOIN LATERAL (SELECT a.k+d.q+c.k AS v FROM long_sequence(1)) t
                    ) s ORDER BY a.k, d.q, s.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tq\tv
                            7\t10\t18
                            7\t10\t19
                            7\t20\t28
                            7\t20\t29
                            """);
        });
    }

    @Test
    public void testCommaGroupLateralPreservesNullsAndDuplicates() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            assertQuery("""
                    SELECT a.k, s.v FROM a, b RIGHT JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (SELECT a.k AS v FROM long_sequence(1)) s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            k\tv
                            7\t7
                            7\t7
                            """);
            execute("INSERT INTO a VALUES (8), (7), (NULL)");
            execute("INSERT INTO b VALUES (3)");
            assertQuery("""
                    SELECT a.k, b.k bk, c.k ck, s.v FROM a, b RIGHT JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (SELECT a.k+coalesce(b.k,0)+c.k AS v FROM long_sequence(1)) s
                    ORDER BY a.k, b.k, c.k, s.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tbk\tck\tv
                            null\tnull\t2\tnull
                            null\t1\t1\tnull
                            7\tnull\t2\t9
                            7\tnull\t2\t9
                            7\t1\t1\t9
                            7\t1\t1\t9
                            8\tnull\t2\t10
                            8\t1\t1\t10
                            """);
            assertQuery("""
                    SELECT a.k, b.k bk, c.k ck, s.v FROM a, b FULL JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (SELECT a.k+coalesce(b.k,0)+coalesce(c.k,0) AS v FROM long_sequence(1)) s
                    ORDER BY a.k, b.k, c.k, s.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tbk\tck\tv
                            null\tnull\t2\tnull
                            null\t1\t1\tnull
                            null\t3\tnull\tnull
                            7\tnull\t2\t9
                            7\tnull\t2\t9
                            7\t1\t1\t9
                            7\t1\t1\t9
                            7\t3\tnull\t10
                            7\t3\tnull\t10
                            8\tnull\t2\t10
                            8\t1\t1\t10
                            8\t3\tnull\t11
                            """);
            assertQuery("""
                    SELECT a.k, s.v FROM (SELECT * FROM a WHERE k<0) a, b RIGHT JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (SELECT a.k AS v FROM long_sequence(1)) s
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tv\n");
        });
    }

    @Test
    public void testCommaGroupLateralScope() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            assertQuery("""
                    SELECT a.k, s.v FROM a, b RIGHT JOIN c ON b.k=c.k
                    CROSS JOIN LATERAL (SELECT a.k AS v FROM (SELECT 99 AS k) a) s
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tv
                            7\t99
                            7\t99
                            """);
            assertException(
                    "SELECT a.k FROM a, (SELECT a.k AS k FROM long_sequence(1)) b RIGHT JOIN c ON b.k=c.k",
                    27,
                    "Invalid table name or alias"
            );
            final String ambiguous = """
                    SELECT s.v FROM a, b RIGHT JOIN (SELECT 1 AS j) c ON b.k=c.j
                    CROSS JOIN LATERAL (SELECT k AS v FROM long_sequence(1)) s
                    """;
            assertException(ambiguous, ambiguous.indexOf("k AS v"), "Invalid column: k");
        });
    }

    @Test
    public void testConsecutiveRightAndFullJoinsAfterCorrelatedOn() throws Exception {
        // #7723
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            execute("INSERT INTO xs VALUES (3, 300)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid, l.xk FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid, x.k xk FROM trades t
                        RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        RIGHT JOIN xs x ON x.k = r.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid\txk
                            1\tnull\tnull\t3
                            1\t10\t100\t1
                            2\tnull\tnull\t3
                            2\tnull\t100\t1
                            """);
            execute("INSERT INTO xs VALUES (2, 200)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid, l.xk FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid, x.k xk FROM trades t
                        FULL JOIN refunds r ON t.x = r.k AND r.k = o.k
                        RIGHT JOIN xs x ON x.k = r.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid\txk
                            1\tnull\tnull\t3
                            1\tnull\t101\t2
                            1\t10\t100\t1
                            2\tnull\tnull\t3
                            2\tnull\t100\t1
                            2\tnull\t101\t2
                            """);
        });
    }

    @Test
    public void testCorrelatedFromSubQueryWithWhereEquality() throws Exception {
        // #7727
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            assertQuery("""
                    SELECT o.id, l.sx FROM o JOIN LATERAL (
                        SELECT s.x sx FROM (SELECT id, k, x FROM a WHERE k = o.k) s WHERE s.x = o.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tsx
                            1\t1
                            2\t2
                            """);
            assertQuery("""
                    SELECT o.id, l.sx FROM o JOIN LATERAL (
                        SELECT s.x sx FROM (SELECT id, k, x FROM a WHERE k = o.k) s WHERE s.x = o.k
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tsx
                            1\t1
                            2\t2
                            """);
        });
    }

    @Test
    public void testCorrelatedLimitWithNullBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("INSERT INTO a VALUES (1), (2), (null)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (6, null), (7, null)");
            assertQuery("SELECT a.k, l.id FROM a JOIN LATERAL (SELECT id FROM b WHERE b.k = a.k ORDER BY id LIMIT a.k) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            k\tid
                            null\t6
                            null\t7
                            1\t1
                            2\t4
                            2\t5
                            """);
            assertQuery("SELECT a.k, l.id FROM a JOIN LATERAL (SELECT id FROM b ORDER BY id LIMIT a.k) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            k\tid
                            null\t1
                            null\t2
                            null\t3
                            null\t4
                            null\t5
                            null\t6
                            null\t7
                            1\t1
                            2\t1
                            2\t2
                            """);
            assertQuery("SELECT a.k, l.id FROM a JOIN LATERAL (SELECT id FROM b ORDER BY id LIMIT a.k, 3) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            k\tid
                            null\t1
                            null\t2
                            null\t3
                            1\t2
                            1\t3
                            2\t3
                            """);
            assertQuery("SELECT a.k, l.id FROM a LEFT JOIN LATERAL (SELECT id FROM b ORDER BY id LIMIT 1, a.k) l ON true ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            k\tid
                            null\tnull
                            1\tnull
                            2\t2
                            """);
            assertQuery("SELECT a.k, l.m FROM a LEFT JOIN LATERAL (SELECT max(id) m FROM b WHERE b.k = a.k LIMIT a.k) l ON true ORDER BY 1")
                    .noLeakCheck()
                    .returns("""
                            k\tm
                            null\t7
                            1\t3
                            2\t5
                            """);
            assertQuery("SELECT a.k, l.m FROM a JOIN LATERAL (SELECT max(id) m FROM b WHERE b.k = a.k LIMIT 1, a.k) l ORDER BY 1")
                    .noLeakCheck()
                    .returns("""
                            k\tm
                            """);
        });
    }

    @Test
    public void testCorrelatedPredicateWithSubQuery() throws Exception {
        // #7803 section 16
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, v INT)");
            execute("INSERT INTO o VALUES (1, 1, 5), (2, 2, 50)");
            execute("CREATE TABLE b (k INT, v INT)");
            execute("INSERT INTO b VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE c (x INT)");
            execute("INSERT INTO c VALUES (1), (2)");
            assertQuery("""
                    SELECT o.id, t.v FROM o CROSS JOIN LATERAL (
                        SELECT b.v FROM b WHERE b.k = o.k AND b.v - o.v > (SELECT count() FROM c)
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            1\t10
                            """);
            assertQuery("""
                    SELECT o.id, t.v FROM o CROSS JOIN LATERAL (
                        SELECT b.v FROM b WHERE b.k = o.k AND o.v > (SELECT count() FROM c)
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            1\t10
                            2\t20
                            """);
            assertQuery("""
                    SELECT o.id, t.v FROM o LEFT JOIN LATERAL (
                        SELECT b.v FROM b WHERE b.k = o.k AND b.v - o.v > (SELECT count() FROM c)
                    ) t ON true ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            2\tnull
                            """);
        });
    }

    @Test
    public void testCorrelatedSourceKinds() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT a.x FROM t a JOIN t b ON a.x = b.x AND b.k = o.k ORDER BY a.x LIMIT 1
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t1
                            2\t3
                            3\t5
                            """);
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM t WHERE k = o.k UNION SELECT x FROM t WHERE x = o.id) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t1
                            1\t2
                            1\t7
                            2\t2
                            2\t3
                            2\t4
                            2\t8
                            3\t3
                            3\t5
                            3\t6
                            4\t4
                            """);
            assertQuery("""
                    SELECT o.id, d.x, d.b FROM o JOIN LATERAL (
                        SELECT e.x, sum(q.bid) b FROM e WINDOW JOIN q ON (s) RANGE BETWEEN 1 hour PRECEDING AND CURRENT ROW WHERE e.k = o.k
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx\tb
                            1\t1\tnull
                            1\t2\tnull
                            1\t7\t30.0
                            2\t3\t10.0
                            2\t4\t20.0
                            2\t8\t40.0
                            3\t5\t40.0
                            3\t6\t20.0
                            """);
            assertQuery("""
                    SELECT o.id, d.n, d.b FROM o JOIN LATERAL (
                        SELECT count() n, sum(q.bid) b FROM e HORIZON JOIN q ON (s) LIST (0) AS h WHERE e.k = o.k
                    ) d ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tn\tb
                            1\t3\t30.0
                            2\t3\t70.0
                            3\t2\t50.0
                            4\t0\tnull
                            """);
            execute("CREATE TABLE arrs (id INT, arr DOUBLE[])");
            execute("INSERT INTO arrs VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[3.0])");
            assertQuery("""
                    SELECT o.id, d.x, d.v FROM arrs o JOIN LATERAL (
                        SELECT t.x, u.v FROM t CROSS JOIN UNNEST(o.arr) u(v) WHERE t.x = o.id
                    ) d ORDER BY o.id, d.x, d.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx\tv
                            1\t1\t1.0
                            1\t1\t2.0
                            2\t2\t3.0
                            """);
            final String functionSource = "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM long_sequence(o.id)) d";
            assertQuery(functionSource).noLeakCheck().fails(functionSource.indexOf("o.id)"), "constant expected");
            final String unknownSource = "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM long_sequence(o.nosuch)) d";
            assertQuery(unknownSource).noLeakCheck().fails(unknownSource.indexOf("o.nosuch"), "Invalid column: o.nosuch");
        });
    }

    @Test
    public void testCorrelatedStandaloneClauseArgumentsAreNoConstants() throws Exception {
        // A frame bound, a SUBSAMPLE argument and a SAMPLE BY time zone evaluate once, over no columns, so a column of
        // the enclosing query is no constant there, as in the arguments of a FROM call. The time zone reports this
        // as it reports any time zone that is no constant; an unknown name stays unknown.
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            execute("CREATE TABLE z (id INT, back INT, points INT, tz STRING)");
            execute("INSERT INTO z VALUES (1, 1, 2, 'Europe/London')");
            final String[] sqls = {
                    "SELECT z.id, d.s FROM z JOIN LATERAL (SELECT sum(x) OVER (ORDER BY ts ROWS BETWEEN %s PRECEDING AND CURRENT ROW) s FROM e) d",
                    "SELECT z.id, d.x FROM z JOIN LATERAL (SELECT ts, x FROM e SUBSAMPLE uniform(%s + 0)) d",
                    "SELECT z.id, d.c FROM z JOIN LATERAL (SELECT ts, count() c FROM e SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE %s) d"
            };
            final String[] outerColumns = {"z.back", "z.points", "z.tz"};
            final String[] errors = {"constant expected", "constant expected", "timezone must be a constant expression of STRING or CHAR type"};
            for (int i = 0; i < sqls.length; i++) {
                final String correlated = sqls[i].formatted(outerColumns[i]);
                assertQuery(correlated).noLeakCheck().fails(correlated.indexOf(outerColumns[i]), errors[i]);
                final String unknown = sqls[i].formatted("z.nosuch");
                assertQuery(unknown).noLeakCheck().fails(unknown.indexOf("z.nosuch"), "Invalid column: z.nosuch");
            }
        });
    }

    @Test
    public void testCorrelatedSubQueriesJoinedInAnyOrder() throws Exception {
        // #7803
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, k2 INT)");
            execute("CREATE TABLE d (id INT, x INT)");
            execute("CREATE TABLE c (id INT, x INT, y INT)");
            execute("INSERT INTO o VALUES (1, 1, 5), (2, 1, 2), (3, 2, 5), (4, 2, 1)");
            execute("INSERT INTO d VALUES (40, 1), (41, 2)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 1, 5), (32, 2, 2), (33, 2, 5)");
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id FROM d
                    CROSS JOIN (SELECT * FROM c WHERE x = o.k) s1
                    JOIN (SELECT * FROM c WHERE x = o.k) s2 ON s2.x = d.x
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id FROM d
                    JOIN (SELECT * FROM c WHERE x = o.k) s1 ON s1.y < o.k2
                    CROSS JOIN (SELECT * FROM c WHERE y = o.k2) s2
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id FROM d
                    LEFT JOIN (SELECT * FROM c WHERE x = o.k) s1 ON s1.y < o.k2
                    JOIN (SELECT * FROM c WHERE y = o.k2) s2 ON true
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id FROM d
                    LEFT JOIN (SELECT * FROM c WHERE x = o.k) s1 ON true
                    JOIN (SELECT * FROM c WHERE x = o.k AND y = o.k2) s2 ON s2.x = s1.x
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id FROM (SELECT * FROM c WHERE x = o.k) s1
                    JOIN d ON d.x <= s1.x AND s1.y < o.k2
                    JOIN (SELECT * FROM c WHERE x = o.k) s2 ON s2.x = d.x
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, t.id tid FROM d
                    CROSS JOIN c t
                    CROSS JOIN (SELECT * FROM c WHERE y = o.k2) s1
                    WHERE t.y = o.k2
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, t.id tid FROM d
                    LEFT JOIN (SELECT * FROM c WHERE y = o.k2) s1 ON s1.x = d.x
                    LEFT JOIN c t ON t.x = s1.x
                    WHERE t.y = o.k2
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id, s3.id s3id FROM d
                    CROSS JOIN (SELECT * FROM c WHERE x = o.k) s1
                    CROSS JOIN (SELECT * FROM c WHERE x = o.k) s2
                    LEFT JOIN (SELECT * FROM c WHERE x = o.k) s3 ON s2.y < o.k2
                    """);
            assertPerOuterRow("""
                    SELECT d.id did, s1.id s1id, s2.id s2id, s3.id s3id FROM (SELECT * FROM c WHERE x = o.k) s1
                    JOIN d ON d.x <= s1.x
                    JOIN (SELECT * FROM c WHERE x = o.k) s2 ON s2.x = d.x
                    CROSS JOIN (SELECT * FROM c WHERE y = o.k2) s3
                    """);
        });
    }

    @Test
    public void testCorrelatedSubQueryAroundRightOrFullJoin() throws Exception {
        // #7724
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid, l.xk FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid, x.k xk
                        FROM trades t FULL JOIN refunds r ON r.k = t.x
                        LEFT JOIN (SELECT k, v FROM xs WHERE k = o.k) x ON x.v > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid\txk
                            1\tnull\t101\t1
                            1\t10\t100\t1
                            2\tnull\t101\tnull
                            2\t10\t100\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid
                        FROM trades t FULL JOIN (SELECT id, k FROM refunds WHERE k = o.k) r ON r.k = t.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\tnull\t101
                            2\t10\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid
                        FROM (SELECT id, x FROM trades WHERE x = o.k) t RIGHT JOIN refunds r ON t.x = r.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid
                        FROM trades t JOIN (SELECT k, v FROM xs WHERE k = o.k) x ON x.k = t.x
                        RIGHT JOIN refunds r ON r.k = t.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid
                        FROM (SELECT id, x FROM trades WHERE x = o.k) t
                        FULL JOIN (SELECT id, k FROM refunds WHERE k = o.k) r ON r.k = t.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\tnull\t101
                            """);
        });
    }

    @Test
    public void testCorrelatedUnionAllOnLeftJoinSlave() throws Exception {
        // #7803 section 5
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createAKeyOnly("(10, 1), (11, 2)");
            createB("(20, 1, 1), (21, 2, 2)");
            execute("CREATE TABLE c (id INT, k INT, x INT)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 2, 2)");
            assertQuery("""
                    SELECT o.id, t.aid, t.rid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid FROM a
                        LEFT JOIN (
                            SELECT id, k FROM b WHERE x = o.x
                            UNION ALL
                            SELECT id, k FROM c WHERE x = o.x
                        ) r ON r.k = a.k
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid
                            1\t10\t20
                            1\t10\t30
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t21
                            2\t11\t31
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.rid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid FROM a
                        JOIN (
                            SELECT id, k FROM b WHERE x = o.x
                            UNION ALL
                            SELECT id, k FROM c WHERE x = o.x
                        ) r ON r.k = a.k
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid
                            1\t10\t20
                            1\t10\t30
                            2\t11\t21
                            2\t11\t31
                            """);
        });
    }

    @Test
    public void testCorrelationAtOrBeforeSpliceJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, g GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE a (id INT, g GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE b (id INT, g GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO o VALUES (1, #u33d8, '2024-01-01T00:00:01.000000Z'), (2, #v33d8, '2024-01-01T00:00:02.000000Z')");
            execute("INSERT INTO a VALUES (10, #u33d8, '2024-01-01T00:00:01.000000Z'), (11, #v33d8, '2024-01-01T00:00:03.000000Z')");
            execute("INSERT INTO b VALUES (20, #u33d8, '2024-01-01T00:00:02.000000Z'), (21, #w33d8, '2024-01-01T00:00:04.000000Z')");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM (SELECT * FROM a WHERE id > o.id + 8) a SPLICE JOIN b
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\tnull
                            1\t10\t20
                            1\t11\t20
                            1\t11\t21
                            2\tnull\t20
                            2\t11\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a SPLICE JOIN (SELECT * FROM b WHERE id > o.id + 18) b
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\tnull
                            1\t10\t20
                            1\t11\t20
                            1\t11\t21
                            2\t10\tnull
                            2\t11\tnull
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a JOIN b ON b.id = o.id + 19 SPLICE JOIN b b2
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            1\t10\t20
                            1\t11\t20
                            1\t11\t20
                            2\t10\t21
                            2\t10\t21
                            2\t11\t21
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a SPLICE JOIN b WHERE b.g = o.g
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            1\t11\t20
                            """);
        });
    }

    @Test
    public void testCorrelationEqualityInSpliceMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 3)");
            execute("CREATE TABLE sa (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sa VALUES (1, 3, 1::timestamp), (2, 1, 3::timestamp), (3, NULL, 6::timestamp)");
            execute("CREATE TABLE sb (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO sb VALUES (20, 3, 2::timestamp), (21, 3, 4::timestamp), (22, 1, 5::timestamp), (23, NULL, 7::timestamp)");
            final String splice = "(SELECT * FROM sa WHERE sa.x = o.x) aa SPLICE JOIN sb";
            final String spliced = """
                    id\taid\tbid
                    1\tnull\t20
                    1\t2\t20
                    1\t2\t21
                    1\t2\t22
                    1\t2\t23
                    2\tnull\t20
                    2\tnull\t21
                    2\tnull\t22
                    2\t3\t22
                    2\t3\t23
                    3\t1\tnull
                    3\t1\t20
                    3\t1\t21
                    3\t1\t22
                    3\t1\t23
                    """;
            for (String join : new String[]{"o JOIN LATERAL", "o CROSS JOIN LATERAL", "o, LATERAL"}) {
                assertQuery("SELECT o.id, l.aid, l.bid FROM " + join + " (SELECT aa.id aid, sb.id bid FROM " + splice + ") l ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .expectSize()
                        .returns(spliced);
            }
            assertQuery("SELECT o.id, l.aid, l.bid FROM o LEFT JOIN LATERAL (SELECT aa.id aid, sb.id bid FROM " + splice + ") l ON true ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .returns(spliced);
            assertQuery("SELECT o.id, l.id aid, l.id1 bid FROM o JOIN LATERAL (SELECT * FROM " + splice + ") l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns(spliced);
            assertQuery("SELECT o.id, l.c FROM o CROSS JOIN LATERAL (SELECT count(*) c FROM " + splice + ") l ORDER BY 1")
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t5
                            2\t5
                            3\t5
                            """);
            assertQuery("SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (SELECT aa.id aid, sb.id bid FROM " + splice + " ON aa.x = sb.k) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\tnull\t20
                            1\tnull\t21
                            1\tnull\t23
                            1\t2\tnull
                            1\t2\t22
                            2\tnull\t20
                            2\tnull\t21
                            2\tnull\t22
                            2\t3\tnull
                            2\t3\t23
                            3\tnull\t22
                            3\tnull\t23
                            3\t1\tnull
                            3\t1\t20
                            3\t1\t21
                            """);
            assertQuery("SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (SELECT sa.id aid, bb.id bid FROM sa SPLICE JOIN (SELECT * FROM sb WHERE sb.k = o.x) bb) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t1\tnull
                            1\t2\tnull
                            1\t2\t22
                            1\t3\t22
                            2\t1\tnull
                            2\t2\tnull
                            2\t3\tnull
                            2\t3\t23
                            3\t1\tnull
                            3\t1\t20
                            3\t2\t20
                            3\t2\t21
                            3\t3\t21
                            """);
            assertQuery("SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (SELECT sa.id aid, sb.id bid FROM sa SPLICE JOIN sb WHERE sa.x = o.x) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t2\t20
                            1\t2\t21
                            1\t2\t22
                            2\t3\t22
                            2\t3\t23
                            3\t1\tnull
                            3\t1\t20
                            """);
        });
    }

    // Each outer row splices only the rows of ts_a its key selects with ts_s, so a SPLICE row of one outer row
    // never pairs with a ts_a row of another
    @Test
    public void testCorrelatedSpliceInputSplicesEachOuterRowAlone() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_sp (k INT, lo INT)");
            execute("INSERT INTO o_sp VALUES (1, 1), (2, 0)");
            execute("CREATE TABLE ts_a (ts TIMESTAMP, x INT, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_a VALUES
                    ('2025-01-01T00:00:00.000000Z', 0, 1),
                    ('2025-01-01T00:00:00.000000Z', 0, 2),
                    ('2025-01-01T00:01:00.000000Z', 2, 1),
                    ('2025-01-01T00:01:00.000000Z', 5, 2),
                    ('2025-01-01T00:02:00.000000Z', 5, 1)
                    """);
            execute("CREATE TABLE ts_s (ts TIMESTAMP, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ts_s VALUES ('2025-01-01T00:00:00.000000Z', 100), ('2025-01-01T00:01:00.000000Z', 200)");
            final String masterBody = "(SELECT ts, x FROM ts_a WHERE ts_a.k = {K}) a SPLICE JOIN ts_s s";
            final String repro = """
                    k\tx\ty
                    1\t0\t100
                    1\t2\t200
                    1\t5\t200
                    2\t0\t100
                    2\t5\t200
                    """;
            assertSplicePerOuterRow(masterBody, "CROSS JOIN LATERAL", "", repro, "(1, 1)", "(2, 0)");
            assertQuery("SELECT o_sp.k, lat.x, lat.y FROM o_sp CROSS JOIN LATERAL (SELECT a.x, s.y FROM " + masterBody.replace("{K}", "o_sp.k") + ") lat ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Splice Join", "condition:", "Materialize")
                    .withBatchPlanContaining("Splice Join", "condition:", "Hash Build")
                    .returns(repro);
            assertSplicePerOuterRow(masterBody, "LEFT JOIN LATERAL", " ON true", repro, "(1, 1)", "(2, 0)");

            // an outer key with no ts_a row splices no ts_a row, and a NULL key equals the NULL key of a ts_a row
            execute("INSERT INTO o_sp VALUES (3, 0), (NULL, 0)");
            execute("INSERT INTO ts_a VALUES ('2025-01-01T00:00:30.000000Z', 7, NULL)");
            execute("INSERT INTO ts_s VALUES ('2025-01-01T00:00:30.000000Z', 150)");
            final String[] outerRows = {"(1, 1)", "(2, 0)", "(3, 0)", "(NULL::INT, 0)"};
            final String spliced = """
                    k\tx\ty
                    null\tnull\t100
                    null\t7\t150
                    null\t7\t200
                    1\t0\t100
                    1\t0\t150
                    1\t2\t200
                    1\t5\t200
                    2\t0\t100
                    2\t0\t150
                    2\t5\t200
                    3\tnull\t100
                    3\tnull\t150
                    3\tnull\t200
                    """;
            assertSplicePerOuterRow(masterBody, "CROSS JOIN LATERAL", "", spliced, outerRows);
            assertSplicePerOuterRow(masterBody, "LEFT JOIN LATERAL", " ON true", spliced, outerRows);

            // two outer columns
            assertSplicePerOuterRow("(SELECT ts, x FROM ts_a WHERE ts_a.k = {K} AND ts_a.x >= {LO}) a SPLICE JOIN ts_s s", "CROSS JOIN LATERAL", "", """
                    k\tx\ty
                    null\tnull\t100
                    null\t7\t150
                    null\t7\t200
                    1\tnull\t100
                    1\tnull\t150
                    1\t2\t200
                    1\t5\t200
                    2\t0\t100
                    2\t0\t150
                    2\t5\t200
                    3\tnull\t100
                    3\tnull\t150
                    3\tnull\t200
                    """, outerRows);

            // both inputs read the outer row
            execute("CREATE TABLE ts_b (ts TIMESTAMP, y INT, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_b VALUES
                    ('2025-01-01T00:00:00.000000Z', 100, 1),
                    ('2025-01-01T00:00:30.000000Z', 150, 2),
                    ('2025-01-01T00:01:00.000000Z', 200, 1),
                    ('2025-01-01T00:01:30.000000Z', 250, NULL)
                    """);
            final String bothBody = "(SELECT ts, x FROM ts_a WHERE ts_a.k = {K}) a SPLICE JOIN (SELECT ts, y FROM ts_b WHERE ts_b.k = {K}) s";
            final String bothSpliced = """
                    k\tx\ty
                    null\t7\tnull
                    null\t7\t250
                    1\t0\t100
                    1\t2\t200
                    1\t5\t200
                    2\t0\tnull
                    2\t0\t150
                    2\t5\t150
                    """;
            assertSplicePerOuterRow(bothBody, "CROSS JOIN LATERAL", "", bothSpliced, outerRows);
            assertQuery("SELECT o_sp.k, lat.x, lat.y FROM o_sp LEFT JOIN LATERAL (SELECT a.x, s.y FROM "
                    + bothBody.replace("{K}", "o_sp.k") + ") lat ON true ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns(bothSpliced + "3\tnull\tnull\n");

            // only the slave reads the outer row
            assertSplicePerOuterRow("ts_a a SPLICE JOIN (SELECT ts, y FROM ts_b WHERE ts_b.k = {K}) s", "CROSS JOIN LATERAL", "", """
                    k\tx\ty
                    null\t0\tnull
                    null\t0\tnull
                    null\t2\tnull
                    null\t5\tnull
                    null\t5\t250
                    null\t5\t250
                    null\t7\tnull
                    1\t0\t100
                    1\t0\t100
                    1\t2\t200
                    1\t5\t200
                    1\t5\t200
                    1\t7\t100
                    2\t0\tnull
                    2\t0\tnull
                    2\t2\t150
                    2\t5\t150
                    2\t5\t150
                    2\t7\t150
                    3\t0\tnull
                    3\t0\tnull
                    3\t2\tnull
                    3\t5\tnull
                    3\t5\tnull
                    3\t7\tnull
                    """, outerRows);
        });
    }

    @Test
    public void testCorrelatedSpliceInputOverLargerOuterTable() throws Exception {
        // more outer keys than input rows, so the join of the input with the outer keys could hash either side, and
        // only hashing the keys keeps the input in the timestamp order the SPLICE join reads
        assertMemoryLeak(() -> {
            for (String type : new String[]{"INT", "SYMBOL"}) {
                execute("CREATE TABLE o_big AS (SELECT x::" + type + " k FROM long_sequence(40))");
                execute("CREATE TABLE ts_a (ts TIMESTAMP, x INT, k " + type + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO ts_a VALUES
                        ('2025-01-01T00:00:00.000000Z', 0, '1'),
                        ('2025-01-01T00:00:00.000000Z', 0, '2'),
                        ('2025-01-01T00:01:00.000000Z', 2, '1'),
                        ('2025-01-01T00:01:00.000000Z', 5, '2'),
                        ('2025-01-01T00:02:00.000000Z', 5, '1'),
                        ('2025-01-01T00:03:00.000000Z', 9, '3')
                        """);
                execute("CREATE TABLE ts_s (ts TIMESTAMP, y INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO ts_s VALUES
                        ('2025-01-01T00:00:00.000000Z', 100),
                        ('2025-01-01T00:00:30.000000Z', 150),
                        ('2025-01-01T00:01:00.000000Z', 200),
                        ('2025-01-01T00:02:30.000000Z', 250)
                        """);
                final StringBuilder oracle = new StringBuilder("SELECT * FROM (");
                for (int k = 1; k <= 40; k++) {
                    if (k > 1) {
                        oracle.append(" UNION ALL ");
                    }
                    oracle.append("SELECT '").append(k).append("'::").append(type)
                            .append(" k, a.x, s.y FROM (SELECT ts, x FROM ts_a WHERE k = '").append(k).append("') a SPLICE JOIN ts_s s");
                }
                oracle.append(") ORDER BY k, x, y");
                final String sql = """
                        SELECT o_big.k, lat.x, lat.y FROM o_big CROSS JOIN LATERAL (
                            SELECT a.x, s.y FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_big.k) a SPLICE JOIN ts_s s
                        ) lat ORDER BY k, x, y
                        """;
                assertSqlCursors(oracle.toString(), sql);
                assertQuery("SELECT * FROM (" + sql + ") WHERE k::VARCHAR IN ('1', '3')")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tx\ty
                                1\t0\t100
                                1\t0\t150
                                1\t2\t200
                                1\t5\t200
                                1\t5\t250
                                3\tnull\t100
                                3\tnull\t150
                                3\tnull\t200
                                3\tnull\t250
                                3\t9\t250
                                """);
                execute("DROP TABLE o_big");
                execute("DROP TABLE ts_a");
                execute("DROP TABLE ts_s");
            }
        });
    }

    @Test
    public void testCorrelatedSpliceInputWithBindVariableAndNewRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_sp (k INT)");
            execute("INSERT INTO o_sp VALUES (1), (2), (3), (NULL)");
            execute("CREATE TABLE ts_a (ts TIMESTAMP, x INT, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_a VALUES
                    ('2025-01-01T00:00:00.000000Z', 0, 1),
                    ('2025-01-01T00:00:00.000000Z', 0, 2),
                    ('2025-01-01T00:00:30.000000Z', 7, NULL),
                    ('2025-01-01T00:01:00.000000Z', 2, 1),
                    ('2025-01-01T00:01:00.000000Z', 5, 2),
                    ('2025-01-01T00:02:00.000000Z', 5, 1)
                    """);
            execute("CREATE TABLE ts_s (ts TIMESTAMP, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_s VALUES
                    ('2025-01-01T00:00:00.000000Z', 100),
                    ('2025-01-01T00:00:30.000000Z', 150),
                    ('2025-01-01T00:01:00.000000Z', 200)
                    """);
            final String sql = """
                    SELECT o_sp.k, lat.x, lat.y FROM o_sp CROSS JOIN LATERAL (
                        SELECT a.x, s.y FROM (SELECT ts, x FROM ts_a WHERE ts_a.k = o_sp.k AND ts_a.x >= $1) a SPLICE JOIN ts_s s
                    ) lat ORDER BY 1, 2, 3
                    """;
            final String allRows = """
                    k\tx\ty
                    null\tnull\t100
                    null\t7\t150
                    null\t7\t200
                    1\t0\t100
                    1\t0\t150
                    1\t2\t200
                    1\t5\t200
                    2\t0\t100
                    2\t0\t150
                    2\t5\t200
                    3\tnull\t100
                    3\tnull\t150
                    3\tnull\t200
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tx\ty
                            null\tnull\t100
                            null\t7\t150
                            null\t7\t200
                            1\tnull\t100
                            1\tnull\t150
                            1\t2\t200
                            1\t5\t200
                            2\tnull\t100
                            2\tnull\t150
                            2\t5\t200
                            3\tnull\t100
                            3\tnull\t150
                            3\tnull\t200
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                bindVariableService.setInt(0, 0);
                assertFactoryRows(factory, allRows);
                execute("INSERT INTO ts_s VALUES ('2025-01-01T00:01:30.000000Z', 250)");
                assertFactoryRows(factory, """
                        k\tx\ty
                        null\tnull\t100
                        null\t7\t150
                        null\t7\t200
                        null\t7\t250
                        1\t0\t100
                        1\t0\t150
                        1\t2\t200
                        1\t2\t250
                        1\t5\t250
                        2\t0\t100
                        2\t0\t150
                        2\t5\t200
                        2\t5\t250
                        3\tnull\t100
                        3\tnull\t150
                        3\tnull\t200
                        3\tnull\t250
                        """);
            }
        });
    }

    @Test
    public void testCountOverRightJoinWithEmptyPreservedSide() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            execute("INSERT INTO orders VALUES (3, 3)");
            assertQuery("""
                    SELECT o.id, l.c FROM orders o LEFT JOIN LATERAL (
                        SELECT count(*) c FROM trades t RIGHT JOIN (SELECT id, k FROM refunds WHERE k = o.k) r ON t.x = r.k
                    ) l ON true ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            2\t1
                            3\t0
                            """);
            assertQuery("""
                    SELECT o.id, l.c FROM orders o JOIN LATERAL (
                        SELECT count(*) c FROM trades t RIGHT JOIN (SELECT id, k FROM refunds WHERE k = o.k) r ON t.x = r.k
                    ) l ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testDeferredInputReadingCarriedOuterColumnJoinsAfterCarrier() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, k2 INT)");
            execute("CREATE TABLE d (id INT, x INT)");
            execute("CREATE TABLE c (id INT, x INT, y INT)");
            execute("INSERT INTO o VALUES (1, 1, 5), (2, 1, 2), (3, 2, 5), (4, 2, 1)");
            execute("INSERT INTO d VALUES (40, 1), (41, 2)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 1, 5), (32, 2, 2), (33, 2, 5)");
            final String body = """
                    SELECT d.id did, s1.id s1id, t.id tid FROM d
                    LEFT JOIN (SELECT * FROM c WHERE y = o.k2) s1 ON s1.x = d.x AND s1.id < o.k2 + 30
                    JOIN c t ON t.x = d.x
                    WHERE t.y = o.k2
                    """;
            assertPerOuterRow(body);
            assertQuery("SELECT o.id, l.* FROM o JOIN LATERAL (" + body + ") l")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            |  Id | Operation                | Table | Workers |
                            ----------------------------------------------------
                            |   0 | Projection               |       |       1 |
                            |*  1 | └─Hash Join              |       |       1 |
                            |   2 |   ├─Table Scan           | o     |       1 |
                            |   3 |   └─Hash Build           |       |       1 |
                            |   4 |     └─Projection         |       |       1 |
                            |*  5 |       └─Hash Left Join   |       |       1 |
                            |*  6 |         ├─Hash Join      |       |       1 |
                            |   7 |         │ ├─Table Scan   | c     |       1 |
                            |   8 |         │ └─Hash Build   |       |       1 |
                            |   9 |         │   └─Table Scan | d     |       1 |
                            |  10 |         └─Hash Build     |       |       1 |
                            |  11 |           └─Projection   |       |       1 |
                            |  12 |             └─Table Scan | c     |       1 |
                            ----------------------------------------------------
                            
                               0 - columns: [o.id, l.did, l.s1id, l.tid]
                               1 - condition: o.k2 = l.__qdb_outer_ref__0_k2
                               4 - columns: [d.id AS did, s1.id AS s1id, t.id AS tid, t.y AS __qdb_outer_ref__0_k2]
                               5 - condition: d.x = s1.x AND t.y = s1.__qdb_outer_ref__0_k2
                                   filter: s1.id < t.y + 30
                               6 - condition: d.x = t.x
                              11 - columns: [id, x, y AS __qdb_outer_ref__0_k2]
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join
                                  condition: l.__qdb_outer_ref__0_k2=o.k2
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: o
                                    Hash
                                        SelectedRecord
                                            Hash Left Outer Join Light
                                              condition: s1.x=d.x and __qdb_outer_ref__0_k2=__qdb_outer_ref__0_k2
                                              filter: s1.id<t.y+30
                                                Hash Join Light
                                                  condition: t.x=d.x
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: c
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: d
                                                Hash
                                                    SelectedRecord
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: c
                            """);
        });
    }

    @Test
    public void testDistinctAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.s FROM o JOIN LATERAL (SELECT DISTINCT sum(x) s FROM t WHERE x > o.id GROUP BY k) d ORDER BY o.id, d.s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\t9
                            1\t11
                            1\t15
                            2\t7
                            2\t11
                            2\t15
                            3\t7
                            3\t11
                            3\t12
                            4\t7
                            4\t8
                            4\t11
                            """);
            assertQuery("SELECT o.id, d.s FROM o JOIN LATERAL (SELECT s FROM (SELECT DISTINCT sum(x) s, k FROM t GROUP BY k) d WHERE d.k = o.k) d ORDER BY o.id, d.s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\t10
                            2\t15
                            3\t11
                            """);
        });
    }

    @Test
    public void testDistinctProjectionAliases() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT m.a, l.a AS la, l.b FROM (SELECT 100 AS a) m
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT x AS a, a+1 AS b FROM long_sequence(2)
                    ) l ORDER BY la
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tla\tb
                            100\t1\t2
                            100\t2\t3
                            """);
            execute("CREATE TABLE alias_values (x LONG)");
            execute("INSERT INTO alias_values VALUES (1), (1), (2), (NULL), (NULL)");
            assertQuery("""
                    SELECT m.a, l.a AS la, l.b, l.c, l.d FROM (SELECT 100 AS a, 200 AS b) m
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT x AS a, a AS b, b+1 AS c, c+1 AS d FROM alias_values
                    ) l ORDER BY la
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tla\tb\tc\td
                            100\tnull\tnull\tnull\tnull
                            100\t1\t1\t2\t3
                            100\t2\t2\t3\t4
                            """);
            assertQuery("""
                    SELECT DISTINCT x AS a, a AS b, b+1 AS c FROM alias_values
                    ORDER BY c+1 DESC LIMIT 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            2\t2\t3
                            1\t1\t2
                            """);
        });
    }

    @Test
    public void testDistinctProjectionAliasesPreserveSourcePrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alias_values (x LONG, a LONG)");
            execute("INSERT INTO alias_values VALUES (1, 10), (1, 10), (2, NULL), (NULL, 30)");
            assertQuery("""
                    SELECT m.a, l.a AS la, l.b, l.c, l.outer_a FROM (SELECT 100 AS a, 200 AS b) m
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT x AS a, a AS b, b+1 AS c, m.a+1 AS outer_a FROM alias_values
                    ) l ORDER BY la
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tla\tb\tc\touter_a
                            100\tnull\t30\t31\t101
                            100\t1\t10\t11\t101
                            100\t2\tnull\tnull\t101
                            """);
        });
    }

    @Test
    public void testDomainKeyedOnEqualityOfLaterInnerStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lo (id INT, k INT, d DOUBLE)");
            execute("INSERT INTO lo VALUES (1, 1, 1.5), (2, 2, 2.5), (3, NULL, 2.5), (4, 5, 9.5), (5, 1, 1.5)");
            execute("CREATE TABLE lt (id INT, x INT, dx DOUBLE)");
            execute("INSERT INTO lt VALUES (1, 1, 1.5), (2, 2, 2.5), (3, NULL, NULL), (4, 1, 1.5), (5, 5, 9.5), (6, NULL, NULL), (7, 3, 3.5)");
            execute("CREATE TABLE lr (id INT, k INT, dk DOUBLE)");
            execute("INSERT INTO lr VALUES (1, 1, 1.5), (2, NULL, NULL), (3, 2, 2.5), (4, 5, 9.5), (5, 1, 1.5), (6, NULL, NULL), (7, 9, 3.5)");
            final String[][] outerRows = {{"1", "1", "1.5"}, {"2", "2", "2.5"}, {"3", "NULL::INT", "2.5"}, {"4", "5", "9.5"}, {"5", "1", "1.5"}};
            // the domain joins lt on the key that lr implies, t.x = r.k = o.k, unless a step between NULL-extends lt, the
            // keys compare other than = does, or lr keys on o.k alone; with no correlated filter on lt, no domain joins it
            final String[] bodies = {
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON t.x = r.k AND r.k = o.k WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON t.x = r.k AND r.k = o.k WHERE t.id <> o.k",
                    "SELECT t.id tid, r.id rid FROM lt t RIGHT JOIN lr r ON t.x = r.k AND r.k = o.k WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t RIGHT JOIN lr r ON t.x = r.k AND r.k = o.k WHERE t.id >= o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON t.dx = r.dk AND r.dk = o.d WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON r.k = o.k WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t LEFT JOIN lr r0 ON r0.id = t.id JOIN lr r ON t.x = r.k AND r.k = o.k WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON t.x = r.k AND r.k = o.k AND r.id = t.id WHERE t.id > o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r1 ON r1.id = t.id AND t.id > o.k RIGHT JOIN lr r0 ON r0.id = t.id"
                            + " JOIN lr r ON t.x = r.k AND r.k = o.k",
                    "SELECT t.id tid, r.id rid FROM lt t JOIN lr r ON t.x = r.k AND r.k = o.k",
            };
            final int keyed = 0, crossed = 1, undomained = 2;
            final int[] domainJoins = {keyed, keyed, keyed, crossed, crossed, crossed, keyed, keyed, crossed, undomained};
            for (int b = 0; b < bodies.length; b++) {
                final StringBuilder reference = new StringBuilder("SELECT * FROM (");
                for (int i = 0; i < outerRows.length; i++) {
                    reference.append(i > 0 ? " UNION ALL " : "").append("SELECT o.oid, l.tid, l.rid FROM (SELECT ").append(outerRows[i][0])
                            .append(" oid FROM long_sequence(1)) o JOIN (").append(bodies[b].replace("o.k", outerRows[i][1]).replace("o.d", outerRows[i][2]))
                            .append(") l ON true");
                }
                final String sql = "SELECT o.id oid, l.tid, l.rid FROM lo o JOIN LATERAL (" + bodies[b] + ") l ORDER BY oid, tid, rid";
                assertSqlCursors(reference.append(") ORDER BY oid, tid, rid").toString(), sql);
                final String plan = getPlanSink(sql).getSink().toString();
                Assert.assertEquals(plan, domainJoins[b] == crossed, plan.contains("Cross Join"));
                if (isBatchEngine()) {
                    // Batch formats equality conditions with spaces and may qualify the transitive outer-ref equality.
                    Assert.assertEquals(plan, domainJoins[b] == keyed,
                            plan.contains("condition: x = __qdb_outer_ref__0_k")
                                    || plan.contains("condition: __qdb_outer_ref__0_k = x")
                                    || plan.contains("condition: t.x = t.__qdb_outer_ref__0_k")
                                    || plan.contains("condition: t.__qdb_outer_ref__0_k = t.x")
                                    || plan.contains("condition: t.x = __qdb_outer_ref__0.__qdb_outer_ref__0_k")
                                    || plan.contains("condition: __qdb_outer_ref__0.__qdb_outer_ref__0_k = t.x"));
                    Assert.assertEquals(plan, domainJoins[b] != undomained, plan.contains("keys: [k AS __qdb_outer_ref__0_k]"));
                } else {
                    Assert.assertEquals(plan, domainJoins[b] == keyed, plan.contains("condition: __qdb_outer_ref__0_k=x"));
                    Assert.assertEquals(plan, domainJoins[b] != undomained, plan.contains("keys: [k]"));
                }
            }

            final String plainSql = "SELECT t.id tid, r.id rid FROM lt t CROSS JOIN (SELECT DISTINCT k FROM lo) dom"
                    + " JOIN lr r ON t.x = r.k AND r.k = dom.k ORDER BY tid, rid";
            assertSqlCursors("SELECT tid, rid FROM (SELECT t.id tid, r.id rid, t.x, r.k rk, dom.k dk FROM lt t CROSS JOIN"
                    + " (SELECT DISTINCT k FROM lo) dom CROSS JOIN lr r LIMIT 1_000_000_000) WHERE x = rk AND rk = dk ORDER BY tid, rid", plainSql);
            final String plainPlan = getPlanSink(plainSql).getSink().toString();
            Assert.assertFalse(plainPlan, plainPlan.contains("Cross Join"));
            Assert.assertTrue(plainPlan, isBatchEngine()
                    ? (plainPlan.contains("condition: t.x = dom.k") || plainPlan.contains("condition: dom.k = t.x"))
                    : plainPlan.contains("condition: dom.k=t.x"));
        });
    }

    @Test
    public void testDomainOfAsofJoinedOuterColumnHoldsNull() throws Exception {
        // #7803 section 11
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO o VALUES (1, 1, '2024-01-01T00:00:01.000000Z'), (2, 2, '2024-01-01T00:00:02.000000Z')");
            execute("CREATE TABLE c (v INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO c VALUES (5, 1, '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE d (v INT)");
            execute("INSERT INTO d VALUES (3), (7)");
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o ASOF JOIN c ON (x) CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(c.v, 0)
                    ) t ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
        });
    }

    @Test
    public void testDomainOfLeftJoinedOuterColumnHoldsNull() throws Exception {
        // #7803 section 11
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE c (v INT, x INT)");
            execute("INSERT INTO c VALUES (5, 1)");
            execute("CREATE TABLE d (v INT)");
            execute("INSERT INTO d VALUES (3), (7)");
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o LEFT JOIN c ON c.x = o.x CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(c.v, 0)
                    ) t ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
            assertQuery("""
                    SELECT o.id, t1.v cv, t2.dv FROM o LEFT JOIN LATERAL (
                        SELECT v FROM c WHERE x = o.x
                    ) t1 ON true CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(t1.v, 0)
                    ) t2 ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o LEFT JOIN (SELECT v, x FROM c) c ON c.x = o.x CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(c.v, 0)
                    ) t ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o LEFT JOIN c ON c.x = o.x LEFT JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(c.v, 0)
                    ) t ON true ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
            assertQuery("""
                    SELECT o.id, t1.v cv, t2.dv FROM o LEFT JOIN LATERAL (
                        SELECT v FROM c WHERE x = o.x
                    ) t1 ON true LEFT JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(t1.v, 0)
                    ) t2 ON true ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t7
                            2\tnull\t3
                            2\tnull\t7
                            """);
            assertQuery("""
                    SELECT o.id, c.v cv, t.n FROM o LEFT JOIN c ON c.x = o.x CROSS JOIN LATERAL (
                        SELECT count(*) n FROM d WHERE v > coalesce(c.v, 0)
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcv\tn
                            1\t5\t1
                            2\tnull\t2
                            """);
            assertQuery("""
                    SELECT o.id, t1.v cv, t2.n FROM o LEFT JOIN LATERAL (
                        SELECT v FROM c WHERE x = o.x
                    ) t1 ON true CROSS JOIN LATERAL (
                        SELECT count(*) n FROM d WHERE v > coalesce(t1.v, 0)
                    ) t2 ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcv\tn
                            1\t5\t1
                            2\tnull\t2
                            """);
        });
    }

    @Test
    public void testDomainOfLeftJoinedOuterColumnHoldsNullForEveryKeyType() throws Exception {
        // #7803 section 11
        assertMemoryLeak(() -> {
            assertNullOuterValueFindsDomainRow("INT", "1", "2");
            assertNullOuterValueFindsDomainRow("LONG", "1", "2");
            assertNullOuterValueFindsDomainRow("DOUBLE", "1.5", "2.5");
            assertNullOuterValueFindsDomainRow("FLOAT", "1.5", "2.5");
            assertNullOuterValueFindsDomainRow("STRING", "'a'", "'b'");
            assertNullOuterValueFindsDomainRow("VARCHAR", "'a'", "'b'");
            assertNullOuterValueFindsDomainRow("SYMBOL", "'a'", "'b'");
            assertNullOuterValueFindsDomainRow("CHAR", "'a'", "'b'");
            assertNullOuterValueFindsDomainRow("UUID", "'11111111-1111-1111-1111-111111111111'", "'22222222-2222-2222-2222-222222222222'");
            assertNullOuterValueFindsDomainRow("IPV4", "'1.1.1.1'", "'2.2.2.2'");
            assertNullOuterValueFindsDomainRow("LONG256", "'0x01'", "'0x02'");
            assertNullOuterValueFindsDomainRow("DATE", "'2024-01-01T00:00:00.000Z'", "'2024-01-02T00:00:00.000Z'");
            assertNullOuterValueFindsDomainRow("TIMESTAMP", "'2024-01-01T00:00:00.000000Z'", "'2024-01-02T00:00:00.000000Z'");
            assertNullOuterValueFindsDomainRow("TIMESTAMP_NS", "'2024-01-01T00:00:00.000000000Z'", "'2024-01-02T00:00:00.000000000Z'");
        });
    }

    @Test
    public void testDomainOfOuterColumnNulledByRightOrFullJoin() throws Exception {
        // #7803 section 11
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE c (v INT, x INT)");
            execute("INSERT INTO c VALUES (5, 1), (6, 9)");
            execute("CREATE TABLE d (v INT)");
            execute("INSERT INTO d VALUES (3), (7)");
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o RIGHT JOIN c ON c.x = o.x CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(o.x, 0) + 1
                    ) t ORDER BY 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcv\tdv
                            1\t5\t3
                            1\t5\t7
                            null\t6\t3
                            null\t6\t7
                            """);
            assertQuery("""
                    SELECT o.id, c.v cv, t.dv FROM o FULL JOIN c ON c.x = o.x CROSS JOIN LATERAL (
                        SELECT v dv FROM d WHERE v > coalesce(o.x, 0) + 1
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcv\tdv
                            null\t6\t3
                            null\t6\t7
                            1\t5\t3
                            1\t5\t7
                            2\tnull\t7
                            """);
        });
    }

    @Test
    public void testDuplicatedOnConjunctOfOuterJoinInBody() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            final String plan = """
                    Sort
                      keys: [id, tid, rid]
                      Project
                        columns: [o.id, l.tid, l.rid]
                        Join
                          Master o
                            Scan
                              table: orders
                              columns: [id, k]
                          INNER l
                            keys: [l.__qdb_outer_ref__0_k = o.k]
                            Project
                              columns: [t.id AS tid, r.id AS rid, r.__qdb_outer_ref__0_k]
                              Join
                                Master t
                                  Scan
                                    table: trades
                                    columns: [id, x]
                                RIGHT r
                                  keys: [r.k = t.x]
                                  on: r.k = r.__qdb_outer_ref__0_k
                                  Join
                                    Master
                                      Scan
                                        table: refunds
                                        columns: [id, k]
                                    CROSS __qdb_outer_ref__0
                                      Aggregate
                                        keys: [k AS __qdb_outer_ref__0_k]
                                        values: []
                                        Scan
                                          table: orders
                                          columns: [k]
                    """;
            final String single = """
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """;
            final String duplicated = """
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """;
            assertQuery(single).noLeakCheck().assertsLogicalPlan(plan);
            assertQuery(duplicated).noLeakCheck().assertsLogicalPlan(plan);
            assertQuery(duplicated).noLeakCheck().expectSize().returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
        });
    }

    @Test
    public void testEquatedInnerColumnsFollowedByLeftJoinsWithRedundantKeys() throws Exception {
        // #7731
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (k INT, x INT, y INT, v INT)");
            execute("CREATE TABLE tb (k INT, x INT, y INT, v INT)");
            execute("CREATE TABLE tc (k INT, x INT, y INT, v INT)");
            execute("CREATE TABLE td (k INT, x INT, y INT, v INT)");
            execute("INSERT INTO ta VALUES (null, 1, 1, 101), (1, 0, 3, 102), (2, 1, null, 103), (0, 1, 1, 104), (3, 0, 2, 105), (1, 3, 0, 106)");
            execute("INSERT INTO tb VALUES (0, 1, 1, 201), (0, 1, 1, 202), (null, null, 0, 203), (2, 3, 2, 204), (0, 2, 3, 205)");
            execute("INSERT INTO tc VALUES (2, 0, null, 301), (3, 2, 3, 302), (2, 3, null, 303), (3, 3, 3, 304), (0, 3, 0, 305)");
            execute("INSERT INTO td VALUES (0, null, null, 401), (0, 3, 0, 402), (0, null, 1, 403), (1, 3, 0, 404), (null, 1, 1, 405), (2, 0, 1, 406)");
            assertQuery("""
                    SELECT a.v av, t.v tv, c.v cv, d.v dv
                    FROM ta a
                    JOIN LATERAL (
                        SELECT k kk, x xx, y yy, v FROM tb WHERE k = a.x AND x = a.x
                    ) t ON t.yy = a.y
                    LEFT JOIN tc c ON c.k = t.kk AND c.k = t.xx
                    LEFT JOIN td d ON t.yy = d.y AND t.yy = d.y
                    WHERE a.x = 1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            av\ttv\tcv\tdv
                            """);
        });
    }

    @Test
    public void testFailedCompilationFreesSharedSource() throws Exception {
        // #7835
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, k INT)");
            execute("CREATE TABLE b (id INT, k INT, x INT)");
            final String sql1 = """
                    SELECT o.id, l.aid, l.rid, l.sid
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, r.id rid, s.id sid
                        FROM a
                        JOIN (SELECT id, k FROM b WHERE x != o.x) r ON r.k = a.k
                        ASOF JOIN b s
                    ) l
                    """;
            assertExceptionNoLeakCheck(sql1, sql1.indexOf("ASOF JOIN b s"), "left side of time series join has no timestamp");
            final String sql2 = """
                    EXPLAIN SELECT o.id, l.aid, l.rid, l.sid
                    FROM o
                    JOIN LATERAL (
                        SELECT a.id aid, r.id rid, s.id sid
                        FROM a
                        JOIN (SELECT id, k FROM b WHERE x != o.x) r ON r.k = a.k
                        ASOF JOIN b s
                    ) l
                    """;
            assertExceptionNoLeakCheck(sql2, sql2.indexOf("ASOF JOIN b s"), "left side of time series join has no timestamp");
        });
    }

    @Test
    public void testFillAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String expected = """
                    id\tts\tc
                    1\t2024-01-01T00:00:00.000000Z\t2
                    1\t2024-01-01T02:00:00.000000Z\tnull
                    1\t2024-01-01T04:00:00.000000Z\tnull
                    1\t2024-01-01T06:00:00.000000Z\t1
                    2\t2024-01-01T00:00:00.000000Z\tnull
                    2\t2024-01-01T02:00:00.000000Z\t2
                    2\t2024-01-01T04:00:00.000000Z\tnull
                    2\t2024-01-01T06:00:00.000000Z\t1
                    3\t2024-01-01T00:00:00.000000Z\tnull
                    3\t2024-01-01T02:00:00.000000Z\tnull
                    3\t2024-01-01T04:00:00.000000Z\t2
                    3\t2024-01-01T06:00:00.000000Z\tnull
                    """;
            assertQuery("SELECT o.id, d.ts, d.c FROM o JOIN LATERAL (SELECT ts, count() c FROM e WHERE k = o.k SAMPLE BY 2h FILL(NULL)) d ORDER BY o.id, d.ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.ts, d.c FROM o JOIN LATERAL (
                        SELECT ts, c FROM (SELECT ts, k, count() c FROM e SAMPLE BY 2h FILL(NULL)) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            final String everyBucketOfFirstRow = """
                    id\tts\tc
                    1\t2024-01-01T00:00:00.000000Z\t2
                    1\t2024-01-01T02:00:00.000000Z\t2
                    1\t2024-01-01T04:00:00.000000Z\t2
                    1\t2024-01-01T06:00:00.000000Z\t2
                    """;
            assertQuery("""
                    SELECT o.id, d.ts, d.c FROM o JOIN LATERAL (
                        SELECT ts, c FROM (SELECT ts, count() c FROM e SAMPLE BY 2h FILL(NULL)) d WHERE d.c > o.id
                    ) d ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(everyBucketOfFirstRow);
            assertQuery("""
                    SELECT o.id, d.ts, d.c FROM o JOIN LATERAL (
                        SELECT * FROM (SELECT ts, count() c FROM e SAMPLE BY 2h FILL(NULL)) d WHERE d.c > o.id
                    ) d ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(everyBucketOfFirstRow);
        });
    }

    @Test
    public void testFilterAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM t WHERE k = o.k AND x > o.id) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t2
                            1\t7
                            2\t3
                            2\t4
                            2\t8
                            3\t5
                            3\t6
                            """);
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t WHERE x > 2) d WHERE d.k = o.k) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t7
                            2\t3
                            2\t4
                            2\t8
                            3\t5
                            3\t6
                            """);
        });
    }

    @Test
    public void testFullJoinCarrierForEveryOuterColumnType() throws Exception {
        assertMemoryLeak(() -> {
            assertFullJoinCarrier("BOOLEAN", "false", "true");
            assertFullJoinCarrier("BYTE", "0::byte", "1::byte");
            assertFullJoinCarrier("SHORT", "0::short", "1::short");
            assertFullJoinCarrier("CHAR", "'a'", "'b'");
            assertFullJoinCarrier("GEOHASH(5c)", "#u33d8", "#v33d8");
            assertFullJoinCarrier("GEOHASH(1c)", "#u", "#v");
            assertFullJoinCarrier("INT", "1", "2");
            assertFullJoinCarrier("LONG", "1", "2");
            assertFullJoinCarrier("DOUBLE", "1.5", "2.5");
            assertFullJoinCarrier("SYMBOL", "'s1'", "'s2'");
            assertFullJoinCarrier("VARCHAR", "'v1'", "'v2'");
            assertFullJoinCarrier("STRING", "'t1'", "'t2'");
            assertFullJoinCarrier("IPv4", "'1.1.1.1'", "'2.2.2.2'");
            assertFullJoinCarrier("UUID", "'11111111-1111-1111-1111-111111111111'", "'22222222-2222-2222-2222-222222222222'");
            assertFullJoinCarrier("LONG256", "'0x01'", "'0x02'");
            assertFullJoinCarrier("DECIMAL(18,2)", "1.5m", "2.5m");
            assertFullJoinCarrier("DECIMAL(38,2)", "1.5m", "2.5m");
            assertFullJoinCarrier("DATE", "'2024-01-01'", "'2024-01-02'");
            assertFullJoinCarrier("TIMESTAMP", "'2024-01-01T00:00:00.000001Z'", "'2024-01-02T00:00:00.000001Z'");
            assertFullJoinCarrier("TIMESTAMP_NS", "'2024-01-01T00:00:00.000000001Z'", "'2024-01-02T00:00:00.000000002Z'");
        });
    }

    @Test
    public void testFullJoinCarrierForIntervalOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO o VALUES (1, '2024-01-01T00:00:01.000000Z'), (2, '2024-01-01T00:00:02.000000Z')");
            execute("CREATE TABLE a (id INT, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (10, '2024-01-01T00:00:01.000000Z')");
            execute("CREATE TABLE b (id INT, ts TIMESTAMP)");
            execute("INSERT INTO b VALUES (20, '2024-01-01T00:00:01.000000Z'), (21, '2024-01-01T00:00:02.000000Z')");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM (SELECT id, interval(ts, ts) iv FROM o) o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a FULL JOIN b ON a.ts = b.ts AND b.ts IN o.iv
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(FULL_JOIN_CARRIER_ROWS);
        });
    }

    @Test
    public void testFullJoinOnReadingOuterColumn() throws Exception {
        // #7723, #7730
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            final String expected = """
                    id\ttid\trid
                    1\tnull\t101
                    1\t10\t100
                    2\tnull\t100
                    2\tnull\t101
                    2\t10\tnull
                    """;
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t FULL JOIN refunds r ON r.k = o.k AND t.x = r.k AND t.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t FULL JOIN refunds r ON r.k = o.k AND t.x = r.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, l.c, l.ct FROM orders o JOIN LATERAL (
                        SELECT count(*) c, count(t.id) ct FROM trades t FULL JOIN refunds r ON r.k = o.k AND t.x = r.k
                    ) l ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tct
                            1\t2\t1
                            2\t3\t1
                            """);
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a FULL JOIN b ON a.x = b.k AND b.k = o.k WHERE a.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a FULL JOIN b ON a.x = b.k AND b.k = o.k WHERE a.id > 0 AND b.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\t21
                            """);
        });
    }

    @Test
    public void testFullJoinPlanSplitsWithMarkerCarrier() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE t.id > 0 OR r.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .assertsLogicalPlan(isBatchEngine() ? """
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, case(t.__qdb_outer_ref__marker_0 = null, r.__qdb_outer_ref__0_k, t.__qdb_outer_ref__0_k) AS __qdb_outer_ref__0_k]
                                      Filter
                                        predicate: or(t.id > 0, r.id > 0)
                                        Join
                                          Master t
                                            Join
                                              Master
                                                Scan
                                                  table: trades
                                                  columns: [id, x]
                                              CROSS __qdb_outer_ref__0
                                                Aggregate
                                                  keys: [k AS __qdb_outer_ref__0_k]
                                                  values: [count() AS __qdb_outer_ref__marker_0]
                                                  Scan
                                                    table: orders
                                                    columns: [k]
                                          FULL r
                                            keys: [r.k = t.x, r.__qdb_outer_ref__0_k = t.__qdb_outer_ref__0_k]
                                            on: r.k = r.__qdb_outer_ref__0_k
                                            Join
                                              Master
                                                Scan
                                                  table: refunds
                                                  columns: [id, k]
                                              CROSS __qdb_outer_ref__0_1
                                                DomainRead
                                                  columns: [__qdb_outer_ref__0_k]
                            """ : """
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, __qdb_outer_ref__0_k]
                                      Project
                                        columns: [t.id, r.id AS id1, case(t.__qdb_outer_ref__marker_0 = null, r.__qdb_outer_ref__0_k, t.__qdb_outer_ref__0_k) AS __qdb_outer_ref__0_k]
                                        Filter
                                          predicate: or(t.id > 0, r.id > 0)
                                          Join
                                            Master t
                                              Join
                                                Master
                                                  Scan
                                                    table: trades
                                                    columns: [id, x]
                                                CROSS __qdb_outer_ref__0
                                                  Aggregate
                                                    keys: [k AS __qdb_outer_ref__0_k]
                                                    values: [count() AS __qdb_outer_ref__marker_0]
                                                    Scan
                                                      table: orders
                                                      columns: [k]
                                            FULL r
                                              keys: [r.k = t.x, r.__qdb_outer_ref__0_k = t.__qdb_outer_ref__0_k]
                                              on: r.k = r.__qdb_outer_ref__0_k
                                              Join
                                                Master
                                                  Scan
                                                    table: refunds
                                                    columns: [id, k]
                                                CROSS __qdb_outer_ref__0_1
                                                  DomainRead
                                                    columns: [__qdb_outer_ref__0_k]
                            """);
        });
    }

    @Test
    public void testFullJoinReducedToLeftJoinsDomainIntoMasterOnly() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE t.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, t.__qdb_outer_ref__0_k]
                                      Join
                                        Master t
                                          Join
                                            Master
                                              Filter
                                                predicate: t.id > 0
                                                Scan
                                                  table: trades
                                                  columns: [id, x]
                                            CROSS __qdb_outer_ref__0
                                              Aggregate
                                                keys: [k AS __qdb_outer_ref__0_k]
                                                values: []
                                                Scan
                                                  table: orders
                                                  columns: [k]
                                        LEFT r
                                          keys: [r.k = t.x, r.k = t.__qdb_outer_ref__0_k]
                                          Scan
                                            table: refunds
                                            columns: [id, k]
                            """);
        });
    }

    @Test
    public void testGroupByLocalColumnShadowsOuterReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("CREATE TABLE inner_t (k INT, x INT)");

            final String qualified = """
                    SELECT * FROM outer_t o CROSS JOIN LATERAL (
                        SELECT i.k v, count() n FROM inner_t i WHERE i.k = o.k GROUP BY i.x
                    ) d
                    """;
            assertQuery(qualified).noLeakCheck().fails(qualified.indexOf("i.k"), "column must appear in GROUP BY clause or aggregate function");
            final String unqualified = """
                    SELECT * FROM outer_t o CROSS JOIN LATERAL (
                        SELECT k v, count() n FROM inner_t i WHERE i.k = o.k GROUP BY i.x
                    ) d
                    """;
            assertQuery(unqualified).noLeakCheck().fails(unqualified.indexOf("k v"), "column must appear in GROUP BY clause or aggregate function");
            final String shadowedAlias = """
                    SELECT * FROM outer_t o CROSS JOIN LATERAL (
                        SELECT o.k v, count() n FROM inner_t o GROUP BY o.x
                    ) d
                    """;
            assertQuery(shadowedAlias).noLeakCheck().fails(shadowedAlias.indexOf("o.k"), "column must appear in GROUP BY clause or aggregate function");
            assertQuery("SELECT i.k, count() FROM inner_t i GROUP BY i.x")
                    .noLeakCheck()
                    .fails(7, "column must appear in GROUP BY clause or aggregate function");
        });
    }

    @Test
    public void testGroupByOrderByLocalColumnShadowsOuterReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("CREATE TABLE inner_t (k INT, x INT)");
            final String query = """
                    SELECT * FROM outer_t o CROSS JOIN LATERAL (
                        SELECT count() n FROM inner_t i WHERE i.k = o.k GROUP BY i.x ORDER BY %s
                    ) d
                    """;
            final String qualified = query.formatted("i.k");
            assertQuery(qualified).noLeakCheck().fails(qualified.lastIndexOf("i.k"), "ORDER BY expressions must appear in select list. Invalid column: i.k");
            final String unqualified = query.formatted("k");
            assertQuery(unqualified).noLeakCheck().fails(unqualified.lastIndexOf("k"), "ORDER BY expressions must appear in select list. Invalid column: k");
            final String unknown = query.formatted("o.missing");
            assertQuery(unknown).noLeakCheck().fails(unknown.indexOf("o.missing"), "Invalid table name or alias");
            final String shadowedAlias = """
                    SELECT * FROM outer_t o CROSS JOIN LATERAL (
                        SELECT count() n FROM inner_t o GROUP BY o.x ORDER BY o.k
                    ) d
                    """;
            assertQuery(shadowedAlias).noLeakCheck().fails(shadowedAlias.indexOf("o.k"), "ORDER BY expressions must appear in select list. Invalid column: o.k");
        });
    }

    @Test
    public void testGroupByOrderByOuterExpressionLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("INSERT INTO outer_t VALUES (-1, 1), (1, 1)");
            execute("CREATE TABLE inner_t (k INT, x INT)");
            execute("INSERT INTO inner_t VALUES (1, 10), (1, 10), (1, 20)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.id, d.n FROM outer_t o CROSS JOIN LATERAL (
                            SELECT count() + 0 n FROM inner_t i WHERE i.k = o.k
                            GROUP BY i.x ORDER BY i.x * id LIMIT 1
                        ) d ORDER BY o.id
                        """)
                        .noLeakCheck()
                        .expectSize(isFullFat)
                        .fullFatJoins(isFullFat)
                        .returns("""
                                id\tn
                                -1\t1
                                1\t2
                                """);
            }
        });
    }

    @Test
    public void testGroupByOrderByOuterReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("INSERT INTO outer_t VALUES (1, 1), (2, 2), (3, NULL), (4, 3), (5, 1)");
            execute("CREATE TABLE inner_t (k INT, x INT)");
            execute("INSERT INTO inner_t VALUES (1, 10), (1, 20), (2, NULL), (NULL, 30)");
            final String query = """
                    SELECT o.id, d.n FROM outer_t o CROSS JOIN LATERAL (
                        SELECT count() n FROM inner_t i WHERE i.k = o.k GROUP BY i.x ORDER BY %s
                    ) d ORDER BY o.id, d.n
                    """;
            final String expected = """
                    id\tn
                    1\t1
                    1\t1
                    2\t1
                    3\t1
                    5\t1
                    5\t1
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery(query.formatted("o.k")).noLeakCheck().fullFatJoins(isFullFat).expectSize(isFullFat).returns(expected);
                assertQuery(query.formatted("o.k + 1")).noLeakCheck().fullFatJoins(isFullFat).expectSize(isFullFat).returns(expected);
            }
        });
    }

    @Test
    public void testGroupByOuterExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("INSERT INTO outer_t VALUES (1, 1), (2, 2), (3, NULL), (4, 3), (5, 1)");
            execute("CREATE TABLE inner_t (k INT, x INT)");
            execute("INSERT INTO inner_t VALUES (1, 10), (1, 20), (2, NULL), (NULL, 30)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.id, d.v, d.next, d.mixed, d.outer_id, d.n
                        FROM outer_t o
                        LEFT JOIN LATERAL (
                            SELECT o.k v, o.k + 1 next, coalesce(i.x, o.k) mixed, id outer_id, count() n
                            FROM inner_t i
                            WHERE i.k = o.k
                            GROUP BY i.x
                            ORDER BY o.k
                        ) d ON true
                        ORDER BY o.id, d.mixed
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                id\tv\tnext\tmixed\touter_id\tn
                                1\t1\t2\t10\t1\t1
                                1\t1\t2\t20\t1\t1
                                2\t2\t3\t2\t2\t1
                                3\tnull\tnull\t30\t3\t1
                                4\tnull\tnull\tnull\tnull\tnull
                                5\t1\t2\t10\t5\t1
                                5\t1\t2\t20\t5\t1
                                """);
            }
        });
    }

    @Test
    public void testGroupByOuterReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT)");
            execute("INSERT INTO outer_t VALUES (1, 1), (2, 2), (3, NULL), (4, 3), (5, 1)");
            execute("CREATE TABLE inner_t (k INT, x INT)");
            execute("INSERT INTO inner_t VALUES (1, 10), (1, 20), (2, NULL), (NULL, 30)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.id, d.v, d.n
                        FROM outer_t o
                        CROSS JOIN LATERAL (
                            SELECT o.k v, count() n
                            FROM inner_t i
                            WHERE i.k = o.k
                            GROUP BY i.x
                        ) d
                        ORDER BY o.id, d.v, d.n
                        """)
                        .noLeakCheck()
                        .expectSize(isFullFat)
                        .fullFatJoins(isFullFat)
                        .returns("""
                                id\tv\tn
                                1\t1\t1
                                1\t1\t1
                                2\t2\t1
                                3\tnull\t1
                                5\t1\t1
                                5\t1\t1
                                """);
            }
        });
    }

    @Test
    public void testGroupByOverJoinedCorrelatedSubQuery() throws Exception {
        // #7728
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.g, l.c FROM o JOIN LATERAL (
                        SELECT a.x g, count(*) c
                        FROM a CROSS JOIN (SELECT id, k, x FROM b WHERE x = o.x) s
                        GROUP BY a.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tg\tc
                            1\t1\t1
                            1\t2\t1
                            """);
            assertQuery("""
                    SELECT o.id, l.g, l.c FROM o JOIN LATERAL (
                        SELECT a.x g, count(*) c
                        FROM a JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON s.k = a.k
                        GROUP BY a.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tg\tc
                            1\t1\t1
                            """);
            assertQuery("""
                    SELECT o.id, l.g, l.c FROM o JOIN LATERAL (
                        SELECT s.x g, count(*) c
                        FROM a CROSS JOIN (SELECT id, k, x FROM b WHERE x = o.x) s
                        GROUP BY s.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tg\tc
                            1\t1\t2
                            """);
            assertQuery("""
                    SELECT o.id, l.c FROM o JOIN LATERAL (
                        SELECT count(*) c FROM a CROSS JOIN (SELECT id, k, x FROM b WHERE x = o.x) s
                    ) l ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testGroupByOverJoinWithMixedCorrelation() throws Exception {
        // #7694
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT, k INT, v INT)");
            execute("INSERT INTO o VALUES (1, 10, 1), (2, 20, 2), (3, 30, 2)");
            execute("CREATE TABLE t (ts TIMESTAMP, id INT, v INT) TIMESTAMP(ts)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:01', 1, 1), ('2024-01-01T00:00:03', 2, 2), ('2024-01-01T00:00:05', 3, 3)");
            execute("CREATE TABLE p (ts TIMESTAMP, id INT, k INT) TIMESTAMP(ts)");
            execute("INSERT INTO p VALUES ('2024-01-01T00:00:00', 1, 10), ('2024-01-01T00:00:02', 2, 20), ('2024-01-01T00:00:04', 2, 30), ('2024-01-01T00:00:06', 3, 10)");
            assertQuery("""
                    SELECT o.ok, s.id, s.c
                    FROM o JOIN LATERAL (
                        SELECT t.id, count(*) c
                        FROM t JOIN p ON t.id = p.id
                        WHERE p.k = o.k AND t.v <= o.v
                        GROUP BY t.id
                    ) s
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            ok\tid\tc
                            1\t1\t1
                            2\t2\t1
                            3\t2\t1
                            """);
            assertQuery("""
                    SELECT o.ok, s.id, s.c
                    FROM o JOIN LATERAL (
                        SELECT t.id, count(*) c
                        FROM t LEFT JOIN p ON t.id = p.id
                        WHERE p.k = o.k AND t.v <= o.v
                        GROUP BY t.id
                    ) s
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            ok\tid\tc
                            1\t1\t1
                            2\t2\t1
                            3\t2\t1
                            """);
        });
    }

    @Test
    public void testGroupByOverJoinWithNonEqualityCorrelation() throws Exception {
        // #7694
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.g, l.c FROM o JOIN LATERAL (
                        SELECT a.k g, count(*) c FROM a LEFT JOIN b ON a.x = b.k WHERE a.x < o.x GROUP BY a.k
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tg\tc
                            2\t1\t1
                            """);
            assertQuery("""
                    SELECT o.id, l.g, l.c FROM o JOIN LATERAL (
                        SELECT a.k g, count(*) c FROM a JOIN b ON a.x = b.k WHERE a.x < o.x GROUP BY a.k
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tg\tc
                            2\t1\t1
                            """);
        });
    }

    @Test
    public void testHorizonJoinAggregateReadsOuterColumn() throws Exception {
        // the slave has a row for six of the eight rows of e, whose bids sum to 150
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String join = " FROM e HORIZON JOIN q ON (s) LIST (0) AS h ";
            assertQuery("SELECT o.id, d.a, d.n, d.b FROM o JOIN LATERAL (SELECT o.k + 1 a, count() n, sum(q.bid) b" + join + "GROUP BY o.k + 1) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\ta\tn\tb
                            1\t2\t8\t150.0
                            2\t3\t8\t150.0
                            3\t4\t8\t150.0
                            4\t11\t8\t150.0
                            """);
            assertQuery("SELECT o.id, d.b FROM o JOIN LATERAL (SELECT sum(q.bid + o.k) b" + join + ") d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tb
                            1\t156.0
                            2\t162.0
                            3\t168.0
                            4\t210.0
                            """);
            assertQuery("SELECT o.id, d.s, d.b FROM o JOIN LATERAL (SELECT e.s, max(q.bid) + o.k b" + join + "GROUP BY e.s) d WHERE o.id < 3 ORDER BY o.id, d.s")
                    .noLeakCheck()
                    .returns("""
                            id\ts\tb
                            1\ta\t31.0
                            1\tb\t41.0
                            2\ta\t32.0
                            2\tb\t42.0
                            """);
            assertQuery("SELECT o.id, d.a, d.b FROM o JOIN LATERAL (SELECT o.k a, sum(q.bid) b" + join + "GROUP BY o.k HAVING sum(q.bid) > o.k * 50) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\ta\tb
                            1\t1\t150.0
                            2\t2\t150.0
                            """);
            // the outer row filters the rows of e, and no row of e has the k of the last one
            assertQuery("SELECT o.id, d.a, d.n, d.b FROM o LEFT JOIN LATERAL (SELECT o.k + 1 a, count() n, sum(q.bid) b" + join + "WHERE e.k = o.k GROUP BY o.k + 1) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\ta\tn\tb
                            1\t2\t3\t30.0
                            2\t3\t3\t70.0
                            3\t4\t2\t50.0
                            4\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testHorizonJoinOverCorrelatedSlave() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            execute("INSERT INTO o VALUES (5, NULL)");
            execute("INSERT INTO e VALUES (9, NULL, 'a', '2024-01-01T08:00:00.000000Z')");
            execute("INSERT INTO q VALUES ('a', NULL, 50.0, '2024-01-01T07:30:00.000000Z')");
            final String keyedBody = "SELECT count() n, sum(q.bid) b FROM e HORIZON JOIN (SELECT * FROM q WHERE k = %1$s) q ON (s) LIST (0) AS h WHERE e.k = %1$s";
            assertOverCorrelatedHorizonSlave(
                    keyedBody,
                    """
                            id\tn\tb
                            1\t3\t10.0
                            2\t3\t40.0
                            3\t2\t30.0
                            4\t0\tnull
                            5\t1\t50.0
                            """
            );
            assertOverCorrelatedHorizonSlave(
                    "SELECT count() n, sum(q.bid) b FROM e HORIZON JOIN (SELECT * FROM q WHERE k = %1$s) q LIST (0) AS h WHERE e.k = %1$s",
                    """
                            id\tn\tb
                            1\t3\t50.0
                            2\t3\t60.0
                            3\t2\t60.0
                            4\t0\tnull
                            5\t1\t50.0
                            """
            );
            assertOverCorrelatedHorizonSlave(
                    "SELECT count() n, sum(q.bid) b, sum(r.bid) rb FROM e HORIZON JOIN (SELECT * FROM q WHERE k = %1$s) q ON (s) HORIZON JOIN q r ON (s) LIST (0) AS h WHERE e.k = %1$s",
                    """
                            id\tn\tb\trb
                            1\t3\t10.0\t30.0
                            2\t3\t40.0\t70.0
                            3\t2\t30.0\t50.0
                            4\t0\tnull\tnull
                            5\t1\t50.0\t50.0
                            """
            );
            final String groupedBody = "SELECT e.x, sum(q.bid) b FROM e HORIZON JOIN (q WHERE k = %1$s) q ON (s) LIST (0) AS h WHERE e.k = %1$s";
            final String groupedRows = """
                    1\t1\tnull
                    1\t2\tnull
                    1\t7\t10.0
                    2\t3\tnull
                    2\t4\t20.0
                    2\t8\t20.0
                    3\t5\t30.0
                    3\t6\tnull
                    """;
            assertOverCorrelatedHorizonSlave(groupedBody, "id\tx\tb\n" + groupedRows + "5\t9\t50.0\n");
            assertQuery("SELECT o.id, d.* FROM o LEFT JOIN LATERAL (" + groupedBody.formatted("o.k") + ") d ON true ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("id\tx\tb\n" + groupedRows + "4\tnull\tnull\n5\t9\t50.0\n");
            assertQuery("SELECT o.id, d.n, d.b FROM o JOIN LATERAL (" + keyedBody.formatted("o.k") + ") d")
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Project
                              columns: [o.id, coalesce(d.n, 0) AS n, d.b]
                              Join
                                Master o
                                  Scan
                                    table: o
                                    columns: [id, k]
                                LEFT d
                                  keys: [d.__qdb_outer_ref__0_k = o.k]
                                  Project
                                    columns: [n, b, __qdb_outer_ref__0_k]
                                    Aggregate
                                      keys: [k AS __qdb_outer_ref__0_k]
                                      values: [count() AS n, sum(bid) AS b]
                                      HorizonJoin
                                        offsets: [0]
                                        Scan
                                          table: e
                                          columns: [k, s, ts]
                                        keys: [s = s, __qdb_outer_ref__0_k = k]
                                        Project
                                          columns: [s, bid, ts, k AS __qdb_outer_ref__0_k]
                                          Scan
                                            table: q
                                            columns: [s, bid, ts, k]
                            """);
        });
    }

    @Test
    public void testHorizonJoinOverCorrelatedSlaveNeedingDomain() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String unmappedByMaster = """
                    SELECT o.id, d.n FROM o JOIN LATERAL (
                        SELECT count() n FROM e HORIZON JOIN (SELECT * FROM q WHERE k = o.k) q ON (s) LIST (0) AS h
                    ) d
                    """;
            if (!isBatchEngine()) {
                assertQuery(unmappedByMaster)
                        .noLeakCheck()
                        .fails(unmappedByMaster.indexOf("HORIZON"), "left-hand side of HORIZON JOIN can only be a table with an optional filter");
            } else {
                // The batch engine sorts a side that the domain of the outer rows has taken out of time order. Each statement
                // counts the rows of e that it joins, and those of them that find a row of q before their time.
                assertQuery(unmappedByMaster.replace("n FROM e", "n, count(q.bid) m FROM e").replace("d.n", "d.n, d.m") + "ORDER BY 1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tn\tm
                                1\t8\t4
                                2\t8\t3
                                3\t8\t2
                                4\t8\t0
                                """);
            }
            final String nonEquality = """
                    SELECT o.id, d.n FROM o JOIN LATERAL (
                        SELECT count() n FROM e HORIZON JOIN (SELECT * FROM q WHERE k > o.k) q ON (s) LIST (0) AS h WHERE e.k = o.k
                    ) d
                    """;
            if (!isBatchEngine()) {
                assertQuery(nonEquality)
                        .noLeakCheck()
                        .fails(nonEquality.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
            } else {
                assertQuery(nonEquality.replace("n FROM e", "n, count(q.bid) m FROM e").replace("d.n", "d.n, d.m") + "ORDER BY 1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tn\tm
                                1\t3\t1
                                2\t3\t0
                                3\t2\t0
                                4\t0\t0
                                """);
            }
            execute("CREATE TABLE ol (id INT, k LONG)");
            final String typeMismatch = """
                    SELECT o.id, d.n FROM ol o JOIN LATERAL (
                        SELECT count() n FROM e HORIZON JOIN (SELECT * FROM q WHERE k = o.k) q ON (s) LIST (0) AS h WHERE e.x = o.id
                    ) d
                    """;
            if (!isBatchEngine()) {
                assertQuery(typeMismatch)
                        .noLeakCheck()
                        .fails(typeMismatch.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
            } else {
                execute("INSERT INTO ol VALUES (1, 1), (7, 1), (8, 2)");
                assertQuery(typeMismatch.replace("n FROM e", "n, count(q.bid) m FROM e").replace("d.n", "d.n, d.m") + "ORDER BY 1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tn\tm
                                1\t1\t0
                                7\t1\t1
                                8\t1\t1
                                """);
            }
        });
    }

    @Test
    public void testInnerJoinKeysSharingColumnNamesInBody() throws Exception {
        // #7716
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a JOIN b ON a.x = b.k AND b.x = o.k
                    ) l ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            """);
        });
    }

    @Test
    public void testInnerJoinOnReadingOuterColumnBeforeRightOrFullJoin() throws Exception {
        // #7723, #7737
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t JOIN xs x ON x.k = o.k FULL JOIN refunds r ON r.k = t.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t JOIN xs x ON x.k = o.k RIGHT JOIN refunds r ON r.k = t.x WHERE r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\tnull\t101
                            """);
        });
    }

    @Test
    public void testInnerJoinOuterOnlyOnBeforeRightOrFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, k INT, x INT)");
            execute("CREATE TABLE c (id INT, sid INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, NULL), (0, 1)");
            execute("INSERT INTO b VALUES (20, 5, 1), (21, 1, 1), (22, 7, NULL), (23, 1, NULL), (24, 3, 3)");
            execute("INSERT INTO c VALUES (100, 21), (101, 22), (102, 20), (103, 23), (104, 99)");
            final int jitMode = sqlExecutionContext.getJitMode();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        compiler.setFullFatJoins(isFullFat);
                        for (int joinMode = 0; joinMode < 2; joinMode++) {
                            final String join = joinMode == 0 ? "RIGHT" : "FULL";
                            final String query = """
                                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                                        SELECT a.id aid, b.id sid
                                        FROM a JOIN c ON c.sid = a.id + 11 AND o.x > 1
                                        %s JOIN b ON a.x = b.k WHERE b.k = o.x
                                    ) l ORDER BY 1, 2, 3
                                    """.formatted(join);
                            assertQuery(query).withCompiler(compiler).noLeakCheck().expectSize().returns("""
                                    id\taid\tsid
                                    1\tnull\t21
                                    1\tnull\t23
                                    3\t11\t24
                                    """);
                            assertQuery(query.replace("b.k = o.x", "o.x IS NULL AND b.id = 21"))
                                    .withCompiler(compiler).noLeakCheck().expectSize().returns("""
                                            id\taid\tsid
                                            2\tnull\t21
                                            """);
                            assertQuery(query.replace("AND o.x > 1", "").replace("b.k = o.x", "b.k = o.x AND o.x > 1"))
                                    .withCompiler(compiler).noLeakCheck().expectSize().returns("""
                                            id\taid\tsid
                                            3\t11\t24
                                            """);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testJoinedCorrelatedSubQueryKeepsOnWithSecondOuterColumn() throws Exception {
        // #7725
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1)");
            createA("(10, 1)");
            createB("(20, 5, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid, o.x ox
                        FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.k) s ON a.x = s.k
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a JOIN (SELECT id, k, x FROM b WHERE x = o.k) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\taid\tsid
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.k AND id > o.x) s ON a.x = s.k
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\tnull
                            """);
        });
    }

    @Test
    public void testJoinedTablesSharingColumnNameWithTwoCorrelatedConditions() throws Exception {
        // #7836
        assertMemoryLeak(() -> {
            createOuter("(1, 10), (2, 20)");
            createAKeyOnly("(1, 1), (2, 2)");
            execute("CREATE TABLE d (id INT)");
            execute("CREATE TABLE o2 (oid INT, ox INT)");
            execute("INSERT INTO d VALUES (1), (2)");
            execute("INSERT INTO o2 VALUES (1, 10), (2, 20)");
            // no .expectSize(): the residual on the outer x column filters the decorrelated join, and a filter reports no size
            assertQuery("""
                    SELECT o.id, t.aid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN d ON d.id = a.id WHERE a.id = o.id AND a.k <= o.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t1
                            2\t2
                            """);
            // no .expectSize(): the residual on the outer x column filters the decorrelated join, and a filter reports no size
            assertQuery("""
                    SELECT o.id, t.aid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN d ON d.id = a.id WHERE a.id = o.id AND a.k != o.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t1
                            2\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.aid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN d ON d.id = a.id WHERE d.id = o.id AND a.k <= o.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid
                            1\t1
                            2\t2
                            """);
            // no .expectSize(): a.k <= o.x filters the decorrelated LEFT join, which then reports no size
            assertQuery("""
                    SELECT o.id, t.aid FROM o LEFT JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN d ON d.id = a.id WHERE a.id = o.id AND a.k <= o.x
                    ) t ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t1
                            2\t2
                            """);
            // no .expectSize(): the residual on the outer x column filters the decorrelated join, and a filter reports no size
            assertQuery("""
                    SELECT o2.oid, t.aid FROM o2 CROSS JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN d ON d.id = a.id WHERE a.id = o2.oid AND a.k <= o2.ox
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            oid\taid
                            1\t1
                            2\t2
                            """);
            // no .expectSize(): the residual on the outer x column filters the decorrelated join, and a filter reports no size
            assertQuery("""
                    SELECT o.id, t.aid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN a d ON d.id = a.id WHERE a.id = o.id AND a.k <= o.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t1
                            2\t2
                            """);
        });
    }

    @Test
    public void testJoinToSubQueryWithCorrelatedOn() throws Exception {
        // #7729
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a JOIN (SELECT id, k FROM b) s ON s.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            1\t11\t20
                            2\t10\t21
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a JOIN (SELECT id, k FROM b) s ON a.x = s.k AND s.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a JOIN (SELECT id, k FROM b) s ON a.x = s.k AND a.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a JOIN b ON a.x = b.k AND b.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a LEFT JOIN (SELECT id, k FROM b) s ON a.x = s.k AND s.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a CROSS JOIN (SELECT id, k FROM b) s WHERE a.x = s.k AND s.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            2\t11\t21
                            """);
        });
    }

    @Test
    public void testKeylessAggregateReadByFilterOrJoin() throws Exception {
        // #7803 section 2
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 9)");
            execute("CREATE TABLE p (k INT, v INT)");
            execute("INSERT INTO p VALUES (0, 10)");
            execute("CREATE TABLE c (x INT)");
            execute("INSERT INTO c VALUES (1)");
            execute("CREATE TABLE s (k INT, v INT)");
            execute("INSERT INTO s VALUES (0, 500), (1, 501)");
            assertQuery("""
                    SELECT o.id, t.cnt FROM o CROSS JOIN LATERAL (
                        SELECT cnt FROM (SELECT count(*)::INT cnt FROM c WHERE x = o.x) WHERE cnt < 5
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt
                            1\t1
                            2\t0
                            """);
            assertQuery("""
                    SELECT o.id, t.cnt, t.sv FROM o CROSS JOIN LATERAL (
                        SELECT n1.cnt, n2.v sv
                        FROM (SELECT count(*)::INT cnt FROM c WHERE x = o.x) n1 JOIN s n2 ON n2.k = n1.cnt
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt\tsv
                            1\t1\t501
                            2\t0\t500
                            """);
            assertQuery("""
                    SELECT o.id, t.pv, t.cnt, t.sv FROM o CROSS JOIN LATERAL (
                        SELECT p.v pv, r.cnt, s.v sv FROM p
                        LEFT JOIN (SELECT count(*)::INT cnt FROM c WHERE x = o.x) r ON true
                        JOIN s ON s.k = r.cnt
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpv\tcnt\tsv
                            1\t10\t1\t501
                            2\t10\t0\t500
                            """);
            assertQuery("""
                    SELECT o.id, t.pv, t.cnt FROM o CROSS JOIN LATERAL (
                        SELECT p.v pv, r.cnt FROM p
                        LEFT JOIN (SELECT count(*)::INT cnt FROM c WHERE x = o.x) r ON r.cnt = p.k
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpv\tcnt
                            1\t10\tnull
                            2\t10\t0
                            """);
            assertQuery("""
                    SELECT o.id, t.pv, t.cnt, t.sv FROM o CROSS JOIN LATERAL (
                        SELECT p.v pv, r.cnt, s.v sv FROM p
                        LEFT JOIN (SELECT count(*)::INT cnt FROM c WHERE x = o.x) r ON true
                        LEFT JOIN s ON s.k = r.cnt
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpv\tcnt\tsv
                            1\t10\t1\t501
                            2\t10\t0\t500
                            """);
            assertQuery("""
                    SELECT o.id, t.pv, t.cnt FROM o CROSS JOIN LATERAL (
                        SELECT p.v pv, r.cnt FROM p
                        JOIN (SELECT count(*)::INT cnt FROM c WHERE x = o.x) r ON r.cnt = p.k
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpv\tcnt
                            2\t10\t0
                            """);
        });
    }

    @Test
    public void testLateralOnConditionKeptWithNonEqualityCorrelation() throws Exception {
        // #7803 section 1
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, x INT, y INT)");
            execute("INSERT INTO o VALUES (1, 1, 1, 0), (2, 2, 1, 0)");
            execute("CREATE TABLE p (k INT, x INT, y INT, v INT)");
            execute("INSERT INTO p VALUES (1, 1, 5, 10), (2, 1, 5, 20)");
            assertQuery("""
                    SELECT o.id, t.v FROM o JOIN LATERAL (
                        SELECT v, k jk FROM p WHERE x = o.x AND y > o.y
                    ) t ON t.jk = o.k
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            2\t20
                            """);
            assertQuery("""
                    SELECT o.id, t.v FROM o JOIN LATERAL (
                        SELECT v, k jk FROM p WHERE x = o.x AND y > o.y
                    ) t ON t.jk = 1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            2\t10
                            """);
            assertQuery("""
                    SELECT o.id, t.v FROM o LEFT JOIN LATERAL (
                        SELECT v, k jk FROM p WHERE x = o.x AND y > o.y
                    ) t ON t.jk = o.k
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            2\t20
                            """);
        });
    }

    @Test
    public void testLatestOnAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x, s FROM e WHERE k = o.k LATEST ON ts PARTITION BY s) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t2
                            1\t7
                            2\t3
                            2\t8
                            3\t5
                            3\t6
                            """);
            final String latestPerSymbol = """
                    id\tx
                    1\t7
                    2\t8
                    """;
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k, ts FROM e LATEST ON ts PARTITION BY s) d WHERE d.k = o.k) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(latestPerSymbol);
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (e LATEST ON ts PARTITION BY s) WHERE k = o.k) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(latestPerSymbol);
            assertQuery("SELECT o.id, d.x FROM o JOIN (SELECT x, k FROM e LATEST ON ts PARTITION BY s) d ON d.k = o.k ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(latestPerSymbol);
        });
    }

    @Test
    public void testLeftJoinedCorrelatedSubQueryAfterInnerJoinWithWhereEquality() throws Exception {
        // #7725
        assertMemoryLeak(() -> {
            createOuterKeyed("(401, 0, 2), (402, NULL, 1), (403, 3, NULL), (404, 0, 3), (405, NULL, 0), (406, 3, 0)");
            execute("CREATE TABLE t0 (id INT, k INT, x INT)");
            execute("CREATE TABLE t4 (id INT, k INT, x INT)");
            execute("INSERT INTO t0 VALUES (1, 1, 3), (2, 3, 3), (3, 0, NULL)");
            execute("INSERT INTO t4 VALUES (401, 0, 2), (402, NULL, 1), (403, 3, NULL), (404, 0, 3), (405, NULL, 0), (406, 3, 0)");
            assertQuery("""
                    SELECT o.id, l.i0, l.i1, l.i2 FROM o LEFT JOIN LATERAL (
                        SELECT b0.id i0, b1.id i1, b2.id i2
                        FROM t0 b0 JOIN t4 b1 ON b0.k = b1.x
                        LEFT JOIN (SELECT id, k, x FROM t4 WHERE x = o.k) b2 ON b1.x = b2.k
                        WHERE b1.x = o.x
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ti0\ti1\ti2
                            401\tnull\tnull\tnull
                            402\t1\t402\tnull
                            403\tnull\tnull\tnull
                            404\t2\t404\t406
                            405\t3\t405\tnull
                            405\t3\t406\tnull
                            406\t3\t405\t404
                            406\t3\t406\t404
                            """);
        });
    }

    @Test
    public void testLeftJoinedCorrelatedSubQueryWithWhereEqualityOnMaster() throws Exception {
        // #7725
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1)");
            createA("(10, 1)");
            createB("(20, 5, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.k) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o LEFT JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.k) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l ON true
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\taid\tsid
                            1\t10\tnull
                            """);
        });
    }

    @Test
    public void testLeftJoinNonKeyOnReadingOuterColumnAfterCrossJoin() throws Exception {
        // #7700
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (id INT)");
            createA("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO p VALUES (1), (2)");
            execute("INSERT INTO b VALUES (1, 1), (2, 2)");
            execute("INSERT INTO c VALUES (1)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c LEFT JOIN b ON a.x = b.k AND b.id > p.id
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\t10\tnull
                            1\t11\t2
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a JOIN c ON c.k = a.x LEFT JOIN b ON a.x = b.k AND b.id > p.id
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\t10\tnull
                            2\t10\tnull
                            """);
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c LEFT JOIN b ON a.x = b.k AND b.id = p.id + 1
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\t10\tnull
                            1\t11\t2
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.pid, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                            SELECT a.id aid, b.id bid FROM a JOIN c ON c.k = o.k LEFT JOIN b ON a.x = b.k AND b.id > p.id
                        ) m
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpid\taid\tbid
                            1\t1\t10\tnull
                            1\t1\t11\t2
                            1\t2\t10\tnull
                            1\t2\t11\tnull
                            """);
        });
    }

    @Test
    public void testLeftJoinOnReadingOuterColumnAndCrossJoinedTable() throws Exception {
        // #7700
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            execute("CREATE TABLE c (id INT, k INT, x INT)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 3, 2)");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a CROSS JOIN b LEFT JOIN c ON b.x = c.x AND a.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            1\t10\t21\tnull
                            1\t11\t20\tnull
                            1\t11\t21\tnull
                            2\t10\t20\tnull
                            2\t10\t21\tnull
                            2\t11\t20\t30
                            2\t11\t21\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON a.k = b.k LEFT JOIN c ON b.x = c.x AND a.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            1\t11\t21\tnull
                            2\t10\t20\tnull
                            2\t11\t21\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a, b LEFT JOIN c ON b.x = c.x AND a.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            1\t10\t21\tnull
                            1\t11\t20\tnull
                            1\t11\t21\tnull
                            2\t10\t20\tnull
                            2\t10\t21\tnull
                            2\t11\t20\t30
                            2\t11\t21\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.id cid
                        FROM a JOIN b ON b.id > a.id LEFT JOIN c ON b.x = c.x AND a.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            1\t10\t21\tnull
                            1\t11\t20\tnull
                            1\t11\t21\tnull
                            2\t10\t20\tnull
                            2\t10\t21\tnull
                            2\t11\t20\t30
                            2\t11\t21\tnull
                            """);
        });
    }

    @Test
    public void testLeftJoinOnReadingOuterColumnBeforeEquatedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("CREATE TABLE t (id INT, k INT)");
            createAKeyOnly("(100, 1), (101, 2), (102, NULL)");
            createB("(200, 1, 10), (201, 2, 11), (202, NULL, 10)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, NULL)");
            execute("INSERT INTO t VALUES (10, 1), (11, 2)");
            final String expected = """
                    id\ttid\taid\tbid
                    1\t10\t100\t200
                    2\t11\t101\t201
                    3\t10\t102\t202
                    """;
            assertQuery("""
                    SELECT o.id, l.tid, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT t.id tid, a.id aid, b.id bid FROM t LEFT JOIN a ON a.k = o.k JOIN b ON b.x = t.id WHERE b.k = o.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, l.tid, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT t.id tid, a.id aid, b.id bid FROM t LEFT JOIN a ON a.k = o.k
                        LEFT JOIN b ON b.x = t.id AND b.id > 0 WHERE b.k = o.k
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLeftJoinOnWithTwoOuterColumnsEquatedToOneColumn() throws Exception {
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 3)");
            execute("CREATE TABLE t (id INT, k INT)");
            createAKeyOnly("(100, 1), (101, 2)");
            execute("INSERT INTO t VALUES (10, 1), (11, 2)");
            assertQuery("""
                    SELECT o.id, l.tid, l.aid FROM o JOIN LATERAL (
                        SELECT t.id tid, a.id aid FROM t LEFT JOIN a ON a.k = o.k AND a.k = o.x WHERE t.k = o.k AND t.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\taid
                            1\t10\t100
                            """);
        });
    }

    @Test
    public void testLiftedSelectionReadByJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, n INT)");
            execute("INSERT INTO m VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE s (k INT, v INT)");
            execute("INSERT INTO s VALUES (1, 1)");
            execute("CREATE TABLE q (x INT)");
            execute("INSERT INTO q VALUES (11), (20)");
            execute("CREATE TABLE q2 (x INT, k INT)");
            execute("INSERT INTO q2 VALUES (11, 1), (20, 2), (11, 2)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            LEFT JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l ON l.v > 5 ORDER BY m.k
                            """, """
                            k\tv
                            1\t11
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            LEFT JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l ON l.v > 50 ORDER BY m.k
                            """, """
                            k\tv
                            1\tnull
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            INNER JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l ON l.v > 5 ORDER BY m.k
                            """, """
                            k\tv
                            1\t11
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v, l.w FROM m
                            LEFT JOIN LATERAL (SELECT s.v + m.n v, s.v w FROM s WHERE s.k = m.k) l ON l.v > 5 AND l.w = 1 ORDER BY m.k
                            """, """
                            k\tv\tw
                            1\t11\t1
                            2\tnull\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            LEFT JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l ON true WHERE l.v > 5 ORDER BY m.k
                            """, """
                            k\tv
                            1\t11
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            LEFT JOIN LATERAL (SELECT coalesce(s.v, 0) + m.n v FROM s WHERE s.k = m.k) l ON true ORDER BY m.k
                            """, """
                            k\tv
                            1\t11
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.x FROM m
                            LEFT JOIN LATERAL (SELECT m.n + 1 x FROM s WHERE s.k = m.k) l ON true ORDER BY m.k
                            """, """
                            k\tx
                            1\t11
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v, q.x FROM m
                            CROSS JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l
                            JOIN q ON q.x = l.v ORDER BY m.k
                            """, """
                            k\tv\tx
                            1\t11\t11
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v, q.x FROM m
                            CROSS JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l
                            LEFT JOIN q ON q.x < l.v ORDER BY m.k
                            """, """
                            k\tv\tx
                            1\t11\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v FROM m
                            LEFT JOIN LATERAL (SELECT s.v + m.n - 1 v FROM s WHERE s.k = m.k) l ON l.v = m.n ORDER BY m.k
                            """, """
                            k\tv
                            1\t10
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v, q2.x FROM m
                            CROSS JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l
                            JOIN q2 ON q2.x = l.v AND q2.k = m.k ORDER BY m.k
                            """, """
                            k\tv\tx
                            1\t11\t11
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.v, q.x FROM m
                            CROSS JOIN LATERAL (SELECT coalesce(s.v + m.n, -1) v FROM s WHERE s.k = m.k) l
                            RIGHT JOIN q ON q.x = m.n + 1 ORDER BY q.x
                            """, """
                            k\tv\tx
                            1\t11\t11
                            null\tnull\t20
                            """);
                }
            }
            assertQuery("""
                    SELECT m.k, l.v FROM m
                    LEFT JOIN LATERAL (SELECT s.v + m.n v FROM s WHERE s.k = m.k) l ON l.v > 5
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Left Join   |       |       1 |
                            |  2 |   ├─Table Scan     | m     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |  5 |       └─Table Scan | s     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [m.k, l.__qdb_lifted_0_v + m.n AS v]
                              1 - condition: m.k = l.__qdb_outer_ref__0_k
                                  filter: l.__qdb_lifted_0_v + m.n > 5
                              4 - columns: [k AS __qdb_outer_ref__0_k, v AS __qdb_lifted_0_v]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [m.k,l.__qdb_lifted_0_v+m.n]
                                Hash Left Outer Join Light
                                  condition: l.__qdb_outer_ref__0_k=m.k
                                  filter: 5<l.__qdb_lifted_0_v+m.n
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Hash
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                            """);
            // the constant 1 leaves the lifted sum NULL on a NULL-extended row, so it needs no row marker either
            assertQuery("""
                    SELECT m.k, l.v FROM m
                    LEFT JOIN LATERAL (SELECT s.v + m.n - 1 v FROM s WHERE s.k = m.k) l ON l.v = m.n
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Left Join   |       |       1 |
                            |  2 |   ├─Table Scan     | m     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |  5 |       └─Table Scan | s     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [m.k, l.__qdb_lifted_0_v + m.n - 1 AS v]
                              1 - condition: m.k = l.__qdb_outer_ref__0_k
                                  filter: l.__qdb_lifted_0_v + m.n - 1 = m.n
                              4 - columns: [k AS __qdb_outer_ref__0_k, v AS __qdb_lifted_0_v]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [m.k,l.__qdb_lifted_0_v+m.n-1]
                                Hash Left Outer Join Light
                                  condition: l.__qdb_outer_ref__0_k=m.k
                                  filter: l.__qdb_lifted_0_v+m.n-1=m.n
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: m
                                    Hash
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                            """);
        });
    }

    @Test
    public void testLimitAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM t WHERE k = o.k ORDER BY x LIMIT 2) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t1
                            1\t2
                            2\t3
                            2\t4
                            3\t5
                            3\t6
                            """);
            final String firstThree = """
                    id\tx
                    1\t1
                    1\t2
                    2\t3
                    """;
            assertLimitBelowCorrelation("SELECT o.id, d.x FROM o JOIN (SELECT x, k FROM t ORDER BY x LIMIT 3) d ON d.k = o.k ORDER BY o.id, d.x", firstThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    firstThree
            );
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT * FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    firstThree
            );
            assertLimitBelowCorrelation("""
                    WITH c AS (SELECT x, k FROM t ORDER BY x LIMIT 3)
                    SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM c WHERE c.k = o.k) d ORDER BY o.id, d.x
                    """, firstThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t LIMIT 3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    firstThree
            );
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (((SELECT x, k FROM t ORDER BY x LIMIT 3) WHERE x > 0) WHERE k = o.k) d ORDER BY o.id, d.x",
                    firstThree
            );
            assertLimitBelowCorrelation("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) e WHERE e.x > 0) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.x
                    """, firstThree);
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT a.x FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) a JOIN t b ON a.x = b.x AND b.k = o.k
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(firstThree);
            final String leftFirstThree = """
                    id\tx
                    1\t1
                    1\t2
                    2\t3
                    3\tnull
                    4\tnull
                    """;
            assertLimitBelowCorrelation("SELECT o.id, d.x FROM o LEFT JOIN (SELECT x, k FROM t ORDER BY x LIMIT 3) d ON d.k = o.k ORDER BY o.id, d.x", leftFirstThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o LEFT JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) d WHERE d.k = o.k) d ON true ORDER BY o.id, d.x",
                    leftFirstThree
            );
            final String secondToFourth = """
                    id\tx
                    1\t2
                    2\t3
                    2\t4
                    """;
            assertLimitBelowCorrelation("SELECT o.id, d.x FROM o JOIN (SELECT x, k FROM t ORDER BY x LIMIT 1, 4) d ON d.k = o.k ORDER BY o.id, d.x", secondToFourth);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT 1, 4) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    secondToFourth
            );
            final String lastThree = """
                    id\tx
                    1\t7
                    2\t8
                    3\t6
                    """;
            assertLimitBelowCorrelation("SELECT o.id, d.x FROM o JOIN (SELECT x, k FROM t ORDER BY x DESC LIMIT 3) d ON d.k = o.k ORDER BY o.id, d.x", lastThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x DESC LIMIT 3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    lastThree
            );
            final String scalarFirstThree = """
                    id\tc\ts
                    1\t2\t3
                    2\t1\t3
                    3\t0\tnull
                    4\t0\tnull
                    """;
            assertQuery("SELECT o.id, count(d.x) c, sum(d.x) s FROM o LEFT JOIN (SELECT x, k FROM t ORDER BY x LIMIT 3) d ON d.k = o.k GROUP BY o.id ORDER BY o.id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(scalarFirstThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.c, d.s FROM o JOIN LATERAL (SELECT count() c, sum(x) s FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) d WHERE d.k = o.k) d ORDER BY o.id",
                    scalarFirstThree
            );
            assertLimitBelowCorrelation("""
                    SELECT o.id, d.c, d.s FROM o LEFT JOIN LATERAL (
                        SELECT count() c, sum(x) s FROM (SELECT x, k FROM t ORDER BY x LIMIT 3) d WHERE d.k = o.k
                    ) d ON true ORDER BY o.id
                    """, scalarFirstThree);
            assertLimitBelowCorrelation("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT 4) d WHERE d.k = o.k AND d.x > o.id
                    ) d ORDER BY o.id, d.x
                    """, """
                    id\tx
                    1\t2
                    2\t3
                    2\t4
                    """);
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT 5) d WHERE d.k = o.k LIMIT 1
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t1
                            2\t3
                            3\t5
                            """);
        });
    }

    @Test
    public void testLimitBetweenCorrelatedPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String expected = """
                    id\tx
                    1\t2
                    2\t3
                    2\t4
                    3\t5
                    3\t6
                    """;
            assertQuery("""
                    SELECT 1 id, x FROM (SELECT x FROM (SELECT x, k FROM t WHERE x > 1 ORDER BY x LIMIT 3) WHERE k = 1)
                    UNION ALL SELECT 2, x FROM (SELECT x FROM (SELECT x, k FROM t WHERE x > 2 ORDER BY x LIMIT 3) WHERE k = 2)
                    UNION ALL SELECT 3, x FROM (SELECT x FROM (SELECT x, k FROM t WHERE x > 3 ORDER BY x LIMIT 3) WHERE k = 3)
                    UNION ALL SELECT 4, x FROM (SELECT x FROM (SELECT x, k FROM t WHERE x > 10 ORDER BY x LIMIT 3) WHERE k = 10)
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM t WHERE x > o.id ORDER BY x LIMIT 3) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM t WHERE x > o.k ORDER BY x LIMIT 3) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.x FROM o JOIN LATERAL (
                        SELECT x FROM (SELECT x, k FROM t WHERE x > o.id ORDER BY x LIMIT 3) d WHERE d.k = o.k LIMIT 1
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t2
                            2\t3
                            3\t5
                            """);
        });
    }

    @Test
    public void testLimitBodySelectingCorrelatedColumnOrWildcard() throws Exception {
        // #7803 section 10
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE b (bid INT, x INT)");
            execute("INSERT INTO b VALUES (20, 1), (21, 1), (22, 2)");
            assertQuery("""
                    SELECT o.id, t.bid, t.x FROM o CROSS JOIN LATERAL (
                        SELECT bid, x FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tx
                            1\t20\t1
                            2\t22\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT * FROM b WHERE x = o.x LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
            assertQuery("""
                    SELECT o.id, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT * FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.x1 FROM o CROSS JOIN LATERAL (
                        SELECT bid, x + 1 x1 FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tx1
                            1\t20\t2
                            2\t22\t3
                            """);
            assertQuery("""
                    SELECT o.id, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT s.* FROM (SELECT bid FROM b WHERE x = o.x) s LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
            assertQuery("""
                    SELECT o.id, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT bid FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.bx FROM o CROSS JOIN LATERAL (
                        SELECT bid, x bx FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tbx
                            1\t20\t1
                            2\t22\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.ox FROM o CROSS JOIN LATERAL (
                        SELECT bid, x, o.x ox FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tox
                            1\t20\t1
                            2\t22\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.x FROM o LEFT JOIN LATERAL (
                        SELECT bid, x FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ON true ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tx
                            1\t20\t1
                            2\t22\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT b.* FROM b WHERE x = o.x ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
        });
    }

    @Test
    public void testLimitOrderingInBody() throws Exception {
        // #7803 section 8
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE c (v INT, x INT, w INT, g INT)");
            execute("INSERT INTO c VALUES (301, 1, 5, 1), (302, 1, 3, 1), (303, 1, 7, 2), (304, 2, 9, 1), (305, 2, 1, 2), (306, 2, 4, 2), (307, 1, 1, 2)");
            assertQuery("""
                    SELECT o.id, t.v, t.w FROM o CROSS JOIN LATERAL (
                        SELECT -v AS v, w FROM (SELECT v, w FROM c WHERE x = o.x) ORDER BY v LIMIT 2
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tw
                            1\t-307\t1
                            1\t-303\t7
                            2\t-306\t4
                            2\t-305\t1
                            """);
            assertQuery("""
                    SELECT o.id, t.v, t.w FROM o CROSS JOIN LATERAL (
                        SELECT w AS v, v AS w FROM (SELECT v, w FROM c WHERE x = o.x) ORDER BY v LIMIT 2
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tw
                            1\t1\t307
                            1\t3\t302
                            2\t1\t305
                            2\t4\t306
                            """);
            assertQuery("""
                    SELECT o.id, t.v, t.w FROM o CROSS JOIN LATERAL (
                        SELECT v, w FROM (
                            SELECT v, w FROM (SELECT v, w FROM c WHERE x = o.x) ORDER BY w LIMIT 2
                        ) LIMIT 1000
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tw
                            1\t302\t3
                            1\t307\t1
                            2\t305\t1
                            2\t306\t4
                            """);
            assertQuery("""
                    SELECT o.id, t.g, t.w FROM o CROSS JOIN LATERAL (
                        SELECT g, w FROM (
                            SELECT g, first(w) w FROM (
                                SELECT g, w FROM (SELECT g, w FROM c WHERE x = o.x) ORDER BY w DESC
                            ) GROUP BY g
                        ) LIMIT 1000
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tg\tw
                            1\t1\t5
                            1\t2\t7
                            2\t1\t9
                            2\t2\t4
                            """);
            assertQuery("""
                    SELECT o.id, t.v, t.w, t.rn FROM o CROSS JOIN LATERAL (
                        SELECT v, w, rn FROM (
                            SELECT v, w, row_number() OVER () rn FROM (
                                SELECT v, w FROM (SELECT v, w FROM c WHERE x = o.x) ORDER BY w
                            )
                        ) LIMIT 1000
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tw\trn
                            1\t301\t5\t3
                            1\t302\t3\t2
                            1\t303\t7\t4
                            1\t307\t1\t1
                            2\t304\t9\t3
                            2\t305\t1\t1
                            2\t306\t4\t2
                            """);
        });
    }

    @Test
    public void testLimitPerOuterRowOverRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        ORDER BY r.id DESC LIMIT 1
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            2\tnull\t101
                            """);
        });
    }

    @Test
    public void testLimitRanksInOrderOfSortUnderFilter() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.s FROM o JOIN LATERAL (SELECT s FROM (SELECT k, sum(x) s FROM t GROUP BY k ORDER BY s) WHERE s > o.id * 3 LIMIT 1) d ORDER BY o.id, d.s")
                    .noLeakCheck()
                    .withPlanContaining("orderedFunctions: [[s] => [row_number()")
                    .withBatchPlanContaining("Cached Window", "row_number() AS __lateral_rn", "order by: [s]")
                    .returns("""
                            id\ts
                            1\t10
                            2\t10
                            3\t10
                            4\t15
                            """);
            assertQuery("SELECT o.id, d.s FROM o JOIN LATERAL (SELECT s FROM (SELECT k, sum(x) s FROM t GROUP BY k ORDER BY s DESC) WHERE s < o.id * 5 LIMIT 1) d ORDER BY o.id, d.s")
                    .noLeakCheck()
                    .withPlanContaining("orderedFunctions: [[s desc] => [row_number()")
                    .withBatchPlanContaining("Cached Window", "row_number() AS __lateral_rn", "order by: [s desc]")
                    .returns("""
                            id\ts
                            3\t11
                            4\t15
                            """);
            assertQuery("SELECT o.id, d.y FROM o JOIN LATERAL (SELECT y FROM (SELECT x * 2 y, k FROM t ORDER BY y) WHERE y > o.id * 2 LIMIT 2) d ORDER BY o.id, d.y")
                    .noLeakCheck()
                    .withPlanContaining("orderedFunctions: [[y] => [row_number()")
                    .withBatchPlanContaining("Cached Window", "row_number() AS __lateral_rn", "order by: [y]")
                    .returns("""
                            id\ty
                            1\t4
                            1\t6
                            2\t6
                            2\t8
                            3\t8
                            3\t10
                            4\t10
                            4\t12
                            """);
            assertQuery("""
                    SELECT o.id, d.ts, d.s FROM o JOIN LATERAL (
                        SELECT ts, s FROM (SELECT ts, sum(x) s FROM e SAMPLE BY 2h FILL(NULL)) WHERE s > o.id * 4 LIMIT 2
                    ) d ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .withPlanContaining("functions: [row_number() over (partition by [__qdb_outer_ref__0.__qdb_outer_ref__0_id])]")
                    .withBatchPlanContaining("Window", "row_number() AS __lateral_rn", "partition by: [__qdb_outer_ref__0.__qdb_outer_ref__0_id]")
                    .expectSize()
                    .returns("""
                            id\tts\ts
                            1\t2024-01-01T02:00:00.000000Z\t7
                            1\t2024-01-01T04:00:00.000000Z\t11
                            2\t2024-01-01T04:00:00.000000Z\t11
                            2\t2024-01-01T06:00:00.000000Z\t15
                            3\t2024-01-01T06:00:00.000000Z\t15
                            """);
            assertQuery("""
                    SELECT o.id, d.ts, d.s FROM o LEFT JOIN LATERAL (
                        SELECT * FROM (SELECT ts, sum(x) s FROM e SAMPLE BY 2h FILL(NULL)) WHERE s > o.id * 4 LIMIT 1, 2
                    ) d ON true ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .withPlanContaining("functions: [row_number() over (partition by [__qdb_outer_ref__0.__qdb_outer_ref__0_id])]")
                    .withBatchPlanContaining("Window", "row_number() AS __lateral_rn", "partition by: [__qdb_outer_ref__0.__qdb_outer_ref__0_id]")
                    .returns("""
                            id\tts\ts
                            1\t2024-01-01T04:00:00.000000Z\t11
                            2\t2024-01-01T06:00:00.000000Z\t15
                            3\t\tnull
                            4\t\tnull
                            """);
            final String nextTwo = """
                    id\tx
                    1\t2
                    1\t3
                    2\t3
                    2\t4
                    3\t4
                    3\t5
                    4\t5
                    4\t6
                    """;
            assertQuery("""
                    SELECT 1 id, x FROM (SELECT x FROM (SELECT x, k FROM t ORDER BY x) WHERE x > 1 LIMIT 2)
                    UNION ALL SELECT 2, x FROM (SELECT x FROM (SELECT x, k FROM t ORDER BY x) WHERE x > 2 LIMIT 2)
                    UNION ALL SELECT 3, x FROM (SELECT x FROM (SELECT x, k FROM t ORDER BY x) WHERE x > 3 LIMIT 2)
                    UNION ALL SELECT 4, x FROM (SELECT x FROM (SELECT x, k FROM t ORDER BY x) WHERE x > 4 LIMIT 2)
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns(nextTwo);
            // no .expectSize(): the ranked body joins o by its domain key in a Hash Join Light, which reports no size
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x) WHERE x > o.id LIMIT 2) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(nextTwo);
        });
    }

    @Test
    public void testLimitScalarBodyKeepsJoinCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, n INT)");
            execute("INSERT INTO m VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE s (k INT, v INT)");
            execute("INSERT INTO s VALUES (1, 1)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON l.c > 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\t1
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON l.c = 0 ORDER BY m.k
                            """, """
                            k\tc
                            2\t0
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 0) l ON l.c > 0 ORDER BY m.k
                            """, """
                            k\tc
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON m.k > 1 ORDER BY m.k
                            """, """
                            k\tc
                            2\t0
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON l.c > 0 AND m.k > 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\t1
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            INNER JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON true WHERE l.c > 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\t1
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.s FROM m
                            INNER JOIN LATERAL (SELECT sum(v) s FROM s WHERE s.k = m.k LIMIT 1) l ON l.s > 0 ORDER BY m.k
                            """, """
                            k\ts
                            1\t1
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.s FROM m
                            INNER JOIN LATERAL (SELECT sum(v) s FROM s WHERE s.k = m.k LIMIT m.k - 1) l ON m.k > 0 ORDER BY m.k
                            """, """
                            k\ts
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            CROSS JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l WHERE l.c > 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\t1
                            """, isFullFat, true);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            CROSS JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 0) l ORDER BY m.k
                            """, """
                            k\tc
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            CROSS JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l WHERE m.k > 1 ORDER BY m.k
                            """, """
                            k\tc
                            2\t0
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            LEFT JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON l.c > 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\t1
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            LEFT JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 0) l ON l.c >= 0 ORDER BY m.k
                            """, """
                            k\tc
                            1\tnull
                            2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT m.k, l.c FROM m
                            LEFT JOIN LATERAL (SELECT count() c FROM s WHERE s.k = m.k LIMIT 1) l ON m.k > 1 ORDER BY m.k
                            """, """
                            k\tc
                            1\tnull
                            2\t0
                            """);
                }
            }
        });
    }

    @Test
    public void testNegativeLimitAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM t WHERE k = o.k ORDER BY x LIMIT -2) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx
                            1\t2
                            1\t7
                            2\t4
                            2\t8
                            3\t5
                            3\t6
                            """);
            final String lastThree = """
                    id\tx
                    1\t7
                    2\t8
                    3\t6
                    """;
            assertLimitBelowCorrelation("SELECT o.id, d.x FROM o JOIN (SELECT x, k FROM t ORDER BY x LIMIT -3) d ON d.k = o.k ORDER BY o.id, d.x", lastThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT -3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    lastThree
            );
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t LIMIT -3) d WHERE d.k = o.k) d ORDER BY o.id, d.x",
                    lastThree
            );
            assertLimitBelowCorrelation("""
                    WITH c AS (SELECT x, k FROM t ORDER BY x LIMIT -3)
                    SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM c WHERE c.k = o.k) d ORDER BY o.id, d.x
                    """, lastThree);
            assertLimitBelowCorrelation(
                    "SELECT o.id, d.x FROM o LEFT JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x LIMIT -3) d WHERE d.k = o.k) d ON true ORDER BY o.id, d.x",
                    """
                            id\tx
                            1\t7
                            2\t8
                            3\t6
                            4\tnull
                            """
            );
            assertLimitBelowCorrelation("""
                    SELECT o.id, d.c, d.s FROM o LEFT JOIN LATERAL (
                        SELECT count() c, sum(x) s FROM (SELECT x, k FROM t ORDER BY x LIMIT -3) d WHERE d.k = o.k
                    ) d ON true ORDER BY o.id
                    """, """
                    id\tc\ts
                    1\t1\t7
                    2\t1\t8
                    3\t1\t6
                    4\t0\tnull
                    """);
        });
    }

    @Test
    public void testNestedLateralReadingCorrelatedSubQueryColumn() throws Exception {
        // #7803 section 15
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createB("(20, 1, 1), (21, 2, 2)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (1), (2)");
            createAKeyOnly("(10, 1), (11, 2)");
            assertQuery("""
                    SELECT o.id, t.bid, t.c FROM o CROSS JOIN LATERAL (
                        SELECT q.id bid, w.c FROM (SELECT id, k FROM b WHERE x = o.x) q
                        CROSS JOIN LATERAL (SELECT count(*) c FROM d WHERE d.k = q.k) w
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid\tc
                            1\t20\t2
                            2\t21\t1
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.c FROM o CROSS JOIN LATERAL (
                        SELECT q.id bid, w.c FROM b q
                        CROSS JOIN LATERAL (SELECT count(*) c FROM d WHERE d.k = q.k) w
                        WHERE q.x = o.x
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid\tc
                            1\t20\t2
                            2\t21\t1
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.c FROM o CROSS JOIN LATERAL (
                        SELECT q.id bid, w.c FROM a
                        JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k
                        CROSS JOIN LATERAL (SELECT count(*) c FROM d WHERE d.k = q.k) w
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid\tc
                            1\t20\t2
                            2\t21\t1
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.c FROM o CROSS JOIN LATERAL (
                        SELECT q.id bid, w.c FROM a
                        LEFT JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k
                        CROSS JOIN LATERAL (SELECT count(*) c FROM d WHERE d.k = q.k) w
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid\tc
                            1\tnull\t0
                            1\t20\t2
                            2\tnull\t0
                            2\t21\t1
                            """);
        });
    }

    @Test
    public void testNestedLateralWithRightOrFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("CREATE TABLE p (id INT)");
            createA("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            execute("INSERT INTO p VALUES (1), (5)");
            execute("INSERT INTO b VALUES (5, 1), (6, 2)");
            assertQuery("""
                    SELECT o.id, l.pid, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                            SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.x = b.k AND b.id > p.id AND b.k = o.k
                        ) m
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpid\taid\tbid
                            1\t1\tnull\t6
                            1\t1\t10\t5
                            1\t5\tnull\t5
                            1\t5\tnull\t6
                            2\t1\tnull\t5
                            2\t1\t11\t6
                            2\t5\tnull\t5
                            2\t5\t11\t6
                            """);
            assertQuery("""
                    SELECT o.id, l.pid, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                            SELECT a.id aid, b.id bid FROM a FULL JOIN b ON a.x = b.k AND b.id > p.id AND b.k = o.k
                        ) m
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tpid\taid\tbid
                            1\t1\tnull\t6
                            1\t1\t10\t5
                            1\t1\t11\tnull
                            1\t5\tnull\t5
                            1\t5\tnull\t6
                            1\t5\t10\tnull
                            1\t5\t11\tnull
                            2\t1\tnull\t5
                            2\t1\t10\tnull
                            2\t1\t11\t6
                            2\t5\tnull\t5
                            2\t5\t10\tnull
                            2\t5\t11\t6
                            """);
        });
    }

    @Test
    public void testNestedScalarAggregateCorrelatedWithBothLevels() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 9)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k AND t.k = r2.k) x
                            ) y ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\t0
                            1\t2
                            2\t0
                            2\t0
                            3\t0
                            3\t0
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k AND t.v > o.id LIMIT 1) x
                            ) y ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\t0
                            1\t2
                            2\t0
                            2\t2
                            3\t0
                            3\t2
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt FROM r r2
                                LEFT JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k AND t.v > o.id) x ON x.cnt > 0
                            ) y ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\tnull
                            1\t2
                            2\tnull
                            2\t2
                            3\tnull
                            3\t2
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) + o.id cnt FROM t WHERE t.k = r2.k) x
                            ) y ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\t1
                            1\t3
                            2\t2
                            2\t4
                            3\t3
                            3\t5
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.s FROM o CROSS JOIN LATERAL (
                                SELECT x.s FROM r r2
                                CROSS JOIN LATERAL (SELECT sum(v) s FROM t WHERE t.k = r2.k AND t.v > o.id + 9) x
                            ) y ORDER BY o.id, y.s
                            """, """
                            id\ts
                            1\tnull
                            1\t11
                            2\tnull
                            2\tnull
                            3\tnull
                            3\tnull
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o LEFT JOIN LATERAL (
                                SELECT x.cnt FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k AND t.v > o.id) x
                                WHERE r2.k = o.k
                            ) y ON true ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\t2
                            2\tnull
                            3\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt FROM o CROSS JOIN LATERAL (
                                SELECT z.cnt FROM r r2 CROSS JOIN LATERAL (
                                    SELECT x.cnt FROM r r4
                                    CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r4.k AND t.k = r2.k AND t.v > o.id) x
                                ) z
                            ) y ORDER BY o.id, y.cnt
                            """, """
                            id\tcnt
                            1\t0
                            1\t0
                            1\t0
                            1\t2
                            2\t0
                            2\t0
                            2\t0
                            2\t2
                            3\t0
                            3\t0
                            3\t0
                            3\t2
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt, y.rid FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt, r3.id rid FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k AND t.v > o.id) x
                                RIGHT JOIN r r3 ON r3.k = r2.k + o.k - 1
                            ) y ORDER BY o.id, y.rid
                            """, """
                            id\tcnt\trid
                            1\t2\t10
                            1\t0\t20
                            2\tnull\t10
                            2\tnull\t20
                            3\tnull\t10
                            3\tnull\t20
                            """, true, true);
                }
            }
        });
    }

    @Test
    public void testNoInternalColumnsInWildcardOrCreateTableAs() throws Exception {
        // #7803 section 9
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE b (bid INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO b VALUES (20, 1, '2024-01-01T00:00:00.000000Z'), (21, 1, '2024-01-01T00:00:01.000000Z'), (22, 2, '2024-01-01T00:00:02.000000Z')");
            assertQuery("""
                    SELECT o.id, t.* FROM o CROSS JOIN LATERAL (
                        SELECT * FROM (SELECT bid FROM b WHERE x = o.x) ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
            assertQuery("""
                    SELECT o.id, t.* FROM o CROSS JOIN LATERAL (
                        SELECT * FROM (SELECT bid, x bx, ts FROM b WHERE x = o.x) LATEST ON ts PARTITION BY bx
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tbx\tts
                            1\t21\t1\t2024-01-01T00:00:01.000000Z
                            2\t22\t2\t2024-01-01T00:00:02.000000Z
                            """);
            assertQuery("""
                    SELECT o.id, t.* FROM o CROSS JOIN LATERAL (
                        SELECT bid FROM b WHERE x = o.x ORDER BY bid + o.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\t20
                            1\t21
                            2\t22
                            """);
            assertQuery("""
                    SELECT * FROM o CROSS JOIN LATERAL (
                        SELECT * FROM (SELECT bid FROM b WHERE x = o.x) ORDER BY bid LIMIT 1
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx\tbid
                            1\t1\t20
                            2\t2\t22
                            """);
            execute("""
                    CREATE TABLE ct AS (
                        SELECT o.id, t.* FROM o CROSS JOIN LATERAL (
                            SELECT * FROM (SELECT bid FROM b WHERE x = o.x) ORDER BY bid LIMIT 1
                        ) t
                    )
                    """);
            assertQuery("SELECT \"column\", type FROM table_columns('ct')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype
                            id\tINT
                            bid\tINT
                            """);
            assertQuery("SELECT * FROM ct ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t22
                            """);
        });
    }

    @Test
    public void testNonEquiRightJoinWithCorrelatedWhere() throws Exception {
        // #7723
        assertMemoryLeak(() -> {
            createOuter("(1, 10), (2, 20)");
            execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            createB("(11, 1, 10), (12, 2, 20), (13, 3, 30)");
            execute("INSERT INTO a VALUES (1, 1, '2024-01-01T00:00:01.000000Z'), (2, 2, '2024-01-01T00:00:03.000000Z')");
            assertQuery("""
                    SELECT o.id, t.aid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, c.id cid FROM a RIGHT JOIN b c ON c.k > a.k WHERE c.x != o.x
                    ) t ORDER BY o.id, t.cid, t.aid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tcid
                            1\t1\t12
                            1\t1\t13
                            1\t2\t13
                            2\tnull\t11
                            2\t1\t13
                            2\t2\t13
                            """);
        });
    }

    @Test
    public void testNullRejectingFilterOnNonNullableColumnAfterRightJoin() throws Exception {
        // #7737
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("CREATE TABLE trades (id INT, x INT, s SHORT, f BOOLEAN)");
            execute("CREATE TABLE refunds (id INT, k INT)");
            execute("CREATE TABLE xs (k INT, v INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2)");
            execute("INSERT INTO trades VALUES (10, 1, 10, true)");
            execute("INSERT INTO refunds VALUES (100, 1), (101, 2)");
            execute("INSERT INTO xs VALUES (1, 100)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM (SELECT id, x, s FROM trades) t
                        RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        WHERE t.s < 11
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM (SELECT id, x, s FROM trades) t
                        RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        WHERE t.s IS NOT NULL
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM (SELECT id, x, f FROM trades) t
                        RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        WHERE t.f = false
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            2\tnull\t100
                            2\tnull\t101
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM (SELECT id, x, s FROM trades) t
                        JOIN xs x ON x.k = o.k
                        RIGHT JOIN refunds r ON r.k = t.x
                        WHERE t.s < 11
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t
                        RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        WHERE t.s < 11
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
        });
    }

    @Test
    public void testNullTypedOuterColumnInBodyConditions() throws Exception {
        // a column of the NULL type reads NULL on every row, so o.n IS NULL holds and o.n IS NOT NULL never does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, lv INT)");
            execute("INSERT INTO l VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE r (k INT, rv INT)");
            execute("INSERT INTO r VALUES (1, 100), (3, 300)");
            final String outer = "WITH o AS (SELECT 1 id, NULL n UNION ALL SELECT 2 id, NULL n) ";
            assertQuery(outer + """
                    SELECT o.id, t.lk FROM o JOIN LATERAL (
                        SELECT l.k lk FROM l WHERE l.k = o.id AND o.n IS NULL
                    ) t ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tlk
                            1\t1
                            2\t2
                            """);
            assertQuery(outer + """
                    SELECT o.id, t.lk FROM o LEFT JOIN LATERAL (
                        SELECT l.k lk FROM l WHERE l.k = o.id AND o.n IS NOT NULL
                    ) t ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tlk
                            1\tnull
                            2\tnull
                            """);
            assertQuery(outer + """
                    SELECT o.id, t.lk, t.rk FROM o JOIN LATERAL (
                        SELECT l.k lk, r.k rk FROM l LEFT JOIN r ON r.k = l.k AND l.k = o.id AND o.n IS NULL
                    ) t ON true ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlk\trk
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\tnull
                            """);
            assertQuery(outer + """
                    SELECT o.id, t.lk, t.lv, t.rk, t.rv FROM o JOIN LATERAL (
                        SELECT l.k lk, l.lv, r.k rk, r.rv FROM l FULL JOIN r ON l.k = r.k AND l.k = o.id AND o.n IS NULL
                    ) t ON true ORDER BY 1, 2, 3, 4, 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlk\tlv\trk\trv
                            1\tnull\tnull\t3\t300
                            1\t1\t10\t1\t100
                            1\t2\t20\tnull\tnull
                            2\tnull\tnull\t1\t100
                            2\tnull\tnull\t3\t300
                            2\t1\t10\tnull\tnull
                            2\t2\t20\tnull\tnull
                            """);
        });
    }

    @Test
    public void testOrderByLimitOverJoinCorrelatedOnJoinedTable() throws Exception {
        // #7695
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT, k INT, v INT)");
            execute("INSERT INTO o VALUES (1, 10, 1), (2, 20, 2), (3, 30, 2)");
            execute("CREATE TABLE t (ts TIMESTAMP, id INT, v INT) TIMESTAMP(ts)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:01', 1, 1), ('2024-01-01T00:00:03', 2, 2), ('2024-01-01T00:00:05', 3, 3)");
            execute("CREATE TABLE p (ts TIMESTAMP, id INT, k INT) TIMESTAMP(ts)");
            execute("INSERT INTO p VALUES ('2024-01-01T00:00:00', 1, 10), ('2024-01-01T00:00:02', 2, 20), ('2024-01-01T00:00:04', 2, 30), ('2024-01-01T00:00:06', 3, 10)");
            assertQuery("""
                    SELECT o.ok, s.id, s.pk
                    FROM o JOIN LATERAL (
                        SELECT t.id, p.k pk
                        FROM t JOIN p ON t.id = p.id
                        WHERE p.k = o.k
                        ORDER BY t.id
                        LIMIT 1
                    ) s
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            ok\tid\tpk
                            1\t1\t10
                            2\t2\t20
                            3\t2\t30
                            """);
            assertQuery("""
                    SELECT o.ok, s.id, s.pk
                    FROM o JOIN LATERAL (
                        SELECT t.id, p.k pk
                        FROM t LEFT JOIN p ON t.id = p.id
                        WHERE p.k = o.k
                        ORDER BY t.id
                        LIMIT 1
                    ) s
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            ok\tid\tpk
                            1\t1\t10
                            2\t2\t20
                            3\t2\t30
                            """);
            assertQuery("""
                    SELECT o.ok, s.id, s.k
                    FROM o JOIN LATERAL (
                        SELECT t.id, p.k
                        FROM t ASOF JOIN p ON (id)
                        WHERE p.k = o.k
                        ORDER BY t.id
                        LIMIT 1
                    ) s
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            ok\tid\tk
                            1\t1\t10
                            2\t2\t20
                            """);
        });
    }

    @Test
    public void testOtherCorrelatedConditionsKeptWhenEveryOuterColumnIsEquated() throws Exception {
        // #7731
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT, y INT)");
            createA("(10, 1), (5, 1), (3, 5), (4, 5)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO o VALUES (1, 1, 1), (2, 5, 5)");
            execute("INSERT INTO c VALUES (1), (5)");
            assertQuery("""
                    SELECT o.id, l.aid FROM o JOIN LATERAL (
                        SELECT a.id aid FROM a WHERE a.x = o.x AND a.id > o.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t5
                            1\t10
                            """);
            assertQuery("""
                    SELECT o.id, l.aid FROM o JOIN LATERAL (
                        SELECT a.id aid FROM a WHERE a.x = o.x AND a.id = o.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            """);
            assertQuery("""
                    SELECT o.id, l.aid FROM o JOIN LATERAL (
                        SELECT a.id aid FROM a JOIN c ON c.k = a.x AND o.x > 1 WHERE a.x = o.x
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid
                            2\t3
                            2\t4
                            """);
            assertQuery("""
                    SELECT o.id, l.aid FROM o JOIN LATERAL (
                        SELECT a.id aid FROM a WHERE a.x = o.x AND o.x > 1
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            2\t3
                            2\t4
                            """);
            assertQuery("""
                    SELECT o.id, l.aid FROM o LEFT JOIN LATERAL (
                        SELECT a.id aid FROM a WHERE a.x = o.x AND a.id > o.x
                    ) l ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t5
                            1\t10
                            2\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid FROM o JOIN LATERAL (
                        SELECT a.id aid FROM a WHERE a.x = o.x AND a.id > o.y
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid
                            1\t5
                            1\t10
                            """);
        });
    }

    @Test
    public void testOuterColumnNamedNoArgFunctionInExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, pi DOUBLE)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, NULL)");
            assertQuery("""
                    SELECT o.id, d.val FROM o
                    CROSS JOIN LATERAL (SELECT pi+1 AS val FROM long_sequence(1)) d ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t11.0
                            2\t21.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testOuterColumnNamedNoArgFunctionInFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, pi DOUBLE)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, NULL)");
            assertQuery("""
                    SELECT o.id, d.x FROM o
                    CROSS JOIN LATERAL (SELECT x FROM long_sequence(1) WHERE pi>15) d ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            2\t1
                            """);
        });
    }

    @Test
    public void testOuterColumnNamedNoArgFunctionInProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, pi DOUBLE)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, NULL)");
            assertQuery("""
                    SELECT o.id, d.val FROM o
                    CROSS JOIN LATERAL (SELECT pi AS val FROM long_sequence(1)) d ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10.0
                            2\t20.0
                            3\tnull
                            """);
        });
    }

    @Test
    public void testOuterColumnNamedNoArgFunctionResolutionControls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, pi DOUBLE)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, NULL)");
            assertQuery("""
                    SELECT o.id, d.* FROM o CROSS JOIN LATERAL (
                        SELECT pi AS local_pi, pi+1 AS local_val, o.pi AS outer_pi, pi() AS function_pi
                        FROM (SELECT 100.0 AS pi)
                    ) d ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlocal_pi\tlocal_val\touter_pi\tfunction_pi
                            1\t100.0\t101.0\t10.0\t3.141592653589793
                            2\t100.0\t101.0\t20.0\t3.141592653589793
                            3\t100.0\t101.0\tnull\t3.141592653589793
                            """);
            assertQuery("""
                    SELECT d.* FROM long_sequence(1) o
                    CROSS JOIN LATERAL (SELECT pi AS val, pi+1 AS incremented FROM long_sequence(1)) d
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            val\tincremented
                            3.141592653589793\t4.141592653589793
                            """);
            assertException(
                    "SELECT d.* FROM o CROSS JOIN LATERAL (SELECT missing_col FROM long_sequence(1)) d",
                    45,
                    "Invalid column: missing_col"
            );
        });
    }

    @Test
    public void testOuterColumnNamedNoArgFunctionUsesNearestScope() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, pi DOUBLE)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, NULL)");
            assertQuery("""
                    SELECT o.id, d.* FROM o CROSS JOIN LATERAL (
                        SELECT n.* FROM (SELECT o.pi+100 AS pi) p
                        CROSS JOIN LATERAL (
                            SELECT pi AS val, pi+1 AS incremented, o.pi AS outer_pi FROM long_sequence(1)
                        ) n
                    ) d ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval\tincremented\touter_pi
                            1\t110.0\t111.0\t10.0
                            2\t120.0\t121.0\t20.0
                            3\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testOuterJoinOnConstantAfterCorrelatedFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT)");
            execute("CREATE TABLE x (id INT, k INT)");
            execute("CREATE TABLE y (id INT, k INT, v INT)");
            execute("CREATE TABLE z (id INT, k INT)");
            execute("CREATE TABLE w (id INT, k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("INSERT INTO x VALUES (1, 1), (2, 2)");
            execute("INSERT INTO y VALUES (1, 1, 5), (2, 2, 1)");
            execute("INSERT INTO z VALUES (1, 1), (2, 2)");
            execute("INSERT INTO w VALUES (1, 1), (2, 2)");
            assertQuery("""
                    SELECT o.id oid, l.xi, l.yi, l.zi, l.wi FROM o CROSS JOIN LATERAL (
                        SELECT x.id xi, y.id yi, z.id zi, w.id wi
                        FROM x FULL JOIN y ON x.k = y.k AND y.v > o.id
                        LEFT JOIN z ON z.k = x.k AND x.k = 1
                        JOIN w ON w.k = x.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            oid\txi\tyi\tzi\twi
                            1\t1\t1\t1\t1
                            1\t2\tnull\tnull\t2
                            2\t1\t1\t1\t1
                            2\t2\tnull\tnull\t2
                            """);
            assertQuery("""
                    SELECT o.id oid, l.xi, l.yi, l.zi, l.wi FROM o CROSS JOIN LATERAL (
                        SELECT x.id xi, y.id yi, z.id zi, w.id wi
                        FROM x FULL JOIN y ON x.k = y.k AND y.v > o.id
                        LEFT JOIN w ON w.k = x.k
                        LEFT JOIN z ON z.k = x.k AND x.k = 1
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            oid\txi\tyi\tzi\twi
                            1\tnull\t2\tnull\tnull
                            1\t1\t1\t1\t1
                            1\t2\tnull\tnull\t2
                            2\tnull\t2\tnull\tnull
                            2\t1\t1\t1\t1
                            2\t2\tnull\tnull\t2
                            """);
            assertQuery("""
                    SELECT o.id oid, l.xi, l.yi, l.zi FROM o CROSS JOIN LATERAL (
                        SELECT x.id xi, y.id yi, z.id zi
                        FROM x FULL JOIN y ON x.k = y.k AND y.v > o.id
                        LEFT JOIN z ON z.k = x.k AND x.k = 1
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            oid\txi\tyi\tzi
                            1\tnull\t2\tnull
                            1\t1\t1\t1
                            1\t2\tnull\tnull
                            2\tnull\t2\tnull
                            2\t1\t1\t1
                            2\t2\tnull\tnull
                            """);
            assertQuery("""
                    SELECT o.id oid, l.xi, l.wi, l.yi FROM o CROSS JOIN LATERAL (
                        SELECT x.id xi, w.id wi, y.id yi
                        FROM x JOIN w ON w.k = x.k AND x.k = 1
                        FULL JOIN y ON x.k = y.k AND y.v > o.id
                    ) l ORDER BY 1, 2, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            oid\txi\twi\tyi
                            1\tnull\tnull\t2
                            1\t1\t1\t1
                            2\tnull\tnull\t2
                            2\t1\t1\t1
                            """);
        });
    }

    @Test
    public void testOuterJoinOnReadingOuterColumnAfterCrossJoin() throws Exception {
        // #7700
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (id INT)");
            createA("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO p VALUES (1), (2)");
            execute("INSERT INTO b VALUES (1, 1), (2, 2)");
            execute("INSERT INTO c VALUES (1)");
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c RIGHT JOIN b ON a.x = b.k AND b.id > p.id WHERE a.id > 0
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\t11\t2
                            """);
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c FULL JOIN b ON a.x = b.k AND b.id > p.id WHERE a.id > 0
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\t10\tnull
                            1\t11\t2
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c RIGHT JOIN b ON a.x = b.k AND b.id > p.id
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\tnull\t1
                            1\t11\t2
                            2\tnull\t1
                            2\tnull\t2
                            """);
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c FULL JOIN b ON a.x = b.k AND b.id > p.id
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            pid\taid\tbid
                            1\tnull\t1
                            1\t10\tnull
                            1\t11\t2
                            2\tnull\t1
                            2\tnull\t2
                            2\t10\tnull
                            2\t11\tnull
                            """);
        });
    }

    @Test
    public void testOuterNegativeLimitOverCorrelatedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g3 (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO g3 VALUES
                    (1, '2024-01-01T00:00:01.000000Z'),
                    (2, '2024-01-01T00:00:02.000000Z'),
                    (3, '2024-01-01T00:00:03.000000Z'),
                    (1, '2024-01-01T00:00:04.000000Z'),
                    (null, '2024-01-01T00:00:05.000000Z'),
                    (2, '2024-01-01T00:00:06.000000Z')
                    """);
            execute("CREATE TABLE g1 (k INT, v INT)");
            execute("INSERT INTO g1 VALUES (1, 10), (1, 5), (2, 7), (null, 100)");
            execute("CREATE TABLE o (id INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            final String lastTwo = """
                    k\tts\tv
                    null\t2024-01-01T00:00:05.000000Z\t100
                    2\t2024-01-01T00:00:06.000000Z\t7
                    """;
            assertQuery("SELECT * FROM (g3 q LEFT JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l ON true) ORDER BY ts LIMIT -4")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\tts\tv
                            3\t2024-01-01T00:00:03.000000Z\tnull
                            1\t2024-01-01T00:00:04.000000Z\t15
                            null\t2024-01-01T00:00:05.000000Z\t100
                            2\t2024-01-01T00:00:06.000000Z\t7
                            """);
            assertQuery("""
                    SELECT * FROM (
                        SELECT * FROM (g3 q LEFT JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l ON true) ORDER BY ts LIMIT -4
                    ) ORDER BY ts LIMIT -2
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(lastTwo);
            assertQuery("SELECT q.k, q.ts, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\tts\tv
                            1\t2024-01-01T00:00:04.000000Z\t15
                            null\t2024-01-01T00:00:05.000000Z\t100
                            2\t2024-01-01T00:00:06.000000Z\t7
                            """);
            assertQuery("""
                    WITH x AS (SELECT q.k, q.ts, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l)
                    SELECT * FROM x ORDER BY ts LIMIT -2
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns(lastTwo);
            assertQuery("SELECT q.k, q.ts, l.v FROM g3 q LEFT JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l ON true ORDER BY q.ts LIMIT 1, -1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\tts\tv
                            2\t2024-01-01T00:00:02.000000Z\t7
                            3\t2024-01-01T00:00:03.000000Z\tnull
                            1\t2024-01-01T00:00:04.000000Z\t15
                            null\t2024-01-01T00:00:05.000000Z\t100
                            """);
            assertQuery("""
                    SELECT o.id, x.k, x.v FROM o JOIN LATERAL (
                        SELECT q.k, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = q.k) l ORDER BY q.ts LIMIT -2
                    ) x ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tv
                            1\tnull\t100
                            1\t2\t7
                            2\tnull\t100
                            2\t2\t7
                            """);
            final String lastTwoPerOuterRow = """
                    id\tk\tv
                    1\tnull\t15
                    1\t2\t15
                    2\tnull\t7
                    2\t2\t7
                    """;
            assertQuery("""
                    SELECT o.id, x.k, x.v FROM o JOIN LATERAL (
                        SELECT q.k, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = o.id) l ORDER BY q.ts LIMIT -2
                    ) x ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns(lastTwoPerOuterRow);
            assertQuery("""
                    SELECT * FROM (
                        SELECT 1 id, k, v FROM (SELECT q.k, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = 1) l ORDER BY q.ts LIMIT -2)
                        UNION ALL
                        SELECT 2 id, k, v FROM (SELECT q.k, l.v FROM g3 q JOIN LATERAL (SELECT sum(v) v FROM g1 q2 WHERE q2.k = 2) l ORDER BY q.ts LIMIT -2)
                    ) ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(lastTwoPerOuterRow);
        });
    }

    @Test
    public void testOuterOnlyFilterOverInnerJoinBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("INSERT INTO a VALUES (10)");
            execute("INSERT INTO b VALUES (10), (20)");
            assertQuery("SELECT o.k, s.k FROM o CROSS JOIN LATERAL (SELECT a.k FROM a JOIN b ON a.k = b.k WHERE o.k <> 2) s ORDER BY o.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tk1
                            1\t10
                            """);
        });
    }

    @Test
    public void testOuterTimestampComparedWithTimestampNs() throws Exception {
        // #7803 section 12
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, ts TIMESTAMP)");
            execute("INSERT INTO o VALUES (1, '2024-01-01T00:00:01.000000Z'), (2, '2024-01-01T00:00:02.000000Z')");
            execute("CREATE TABLE n (v INT, tn TIMESTAMP_NS)");
            execute("INSERT INTO n VALUES (10, '2024-01-01T00:00:01.000000000Z'), (20, '2024-01-01T00:00:02.000000000Z')");
            assertQuery("""
                    SELECT o.id, t.ots, t.ol, t.ts1, t.v FROM o CROSS JOIN LATERAL (
                        SELECT o.ts ots, o.ts::LONG ol, o.ts + 1 ts1, v FROM n WHERE tn = o.ts
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tots\tol\tts1\tv
                            1\t2024-01-01T00:00:01.000000Z\t1704067201000000\t2024-01-01T00:00:01.000001Z\t10
                            2\t2024-01-01T00:00:02.000000Z\t1704067202000000\t2024-01-01T00:00:02.000001Z\t20
                            """);
        });
    }

    @Test
    public void testPivotOuterColumnSpellings() throws Exception {
        // o.k and k are one outer column, which the GROUP BY keys and the measures of a PIVOT may spell either way
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String pivot = "SELECT * FROM o, LATERAL (SELECT * FROM (SELECT x, s FROM e) PIVOT (";
            assertQuery(pivot + "sum(x) FOR s IN ('a') GROUP BY o.k + 1, k + 1)) ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tk\to.k + 1\tk + 1\ta
                            1\t1\t2\t2\t16
                            2\t2\t3\t3\t16
                            3\t3\t4\t4\t16
                            4\t10\t11\t11\t16
                            """);
            assertQuery(pivot + "sum(x) * (k + 1) FOR s IN ('a') GROUP BY o.k + 1)) ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tk\to.k + 1\ta
                            1\t1\t2\t32
                            2\t2\t3\t48
                            3\t3\t4\t64
                            4\t10\t11\t176
                            """);
        });
    }

    @Test
    public void testPositionalOrderByInLimitBody() throws Exception {
        // #7803 section 17
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT * FROM (SELECT x v FROM long_sequence(3)) t1
                    CROSS JOIN LATERAL (
                        SELECT v FROM (SELECT x v FROM long_sequence(3)) t
                        WHERE t.v <= t1.v ORDER BY 1 DESC LIMIT 1
                    ) t2 ORDER BY 1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tv1
                            1\t1
                            2\t2
                            3\t3
                            """);
            assertQuery("""
                    SELECT * FROM (SELECT x v FROM long_sequence(3)) t1
                    CROSS JOIN LATERAL (
                        SELECT v FROM (SELECT x v FROM long_sequence(3)) t
                        WHERE t.v <= t1.v ORDER BY v DESC LIMIT 1
                    ) t2 ORDER BY 1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tv1
                            1\t1
                            2\t2
                            3\t3
                            """);
            assertQuery("""
                    SELECT * FROM (SELECT x v FROM long_sequence(3)) t1
                    CROSS JOIN LATERAL (
                        SELECT v, v * 10 w FROM (SELECT x v FROM long_sequence(3)) t
                        WHERE t.v <= t1.v ORDER BY 2 DESC, 1 LIMIT 1
                    ) t2 ORDER BY 1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tv1\tw
                            1\t1\t10
                            2\t2\t20
                            3\t3\t30
                            """);
            assertQuery("""
                    SELECT * FROM (SELECT x v FROM long_sequence(3)) t1
                    LEFT JOIN LATERAL (
                        SELECT v FROM (SELECT x v FROM long_sequence(3)) t
                        WHERE t.v <= t1.v ORDER BY 1 DESC LIMIT 1
                    ) t2 ON true ORDER BY 1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tv1
                            1\t1
                            2\t2
                            3\t3
                            """);
        });
    }

    @Test
    public void testPositionalOrderByInUnionBranch() throws Exception {
        // #7785
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (sym SYMBOL, s SYMBOL, l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO k VALUES ('a', 'a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 'b', 2, '2024-01-01T12:00:00.000000Z'), ('a', 'a', 3, '2024-01-02T00:00:00.000000Z')");
            assertQuery("""
                    SELECT k.sym, z.l
                    FROM k
                    CROSS JOIN LATERAL (
                        SELECT l FROM k k2 WHERE k2.sym = k.sym
                        UNION ALL
                        (SELECT l FROM k k3 WHERE k3.sym = k.sym ORDER BY 1 DESC LIMIT 1)
                    ) z
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tl
                            a\t1
                            a\t1
                            a\t3
                            a\t3
                            a\t3
                            a\t3
                            b\t2
                            b\t2
                            """);
            assertQuery("""
                    SELECT * FROM (
                        SELECT 'x' sym, 0L l
                        UNION ALL
                        SELECT k.sym, z.l
                        FROM k
                        CROSS JOIN LATERAL (
                            SELECT l FROM k k2 WHERE k2.sym = k.sym
                            UNION ALL
                            (SELECT l FROM k k3 WHERE k3.sym = k.sym ORDER BY 1 DESC LIMIT 1)
                        ) z
                    ) ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tl
                            a\t1
                            a\t1
                            a\t3
                            a\t3
                            a\t3
                            a\t3
                            b\t2
                            b\t2
                            x\t0
                            """);
        });
    }

    @Test
    public void testPrefixDomainJoinsAtFirstCorrelatedStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (id INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("CREATE TABLE c (k INT)");
            assertQuery("""
                    SELECT p.id pid, m.aid, m.bid FROM p JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a CROSS JOIN c FULL JOIN b ON a.x = b.k AND b.id > p.id
                    ) m ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .assertsLogicalPlan(isBatchEngine() ? """
                            Sort
                              keys: [pid, aid, bid]
                              Project
                                columns: [p.id AS pid, m.aid, m.bid]
                                Join
                                  Master p
                                    Scan
                                      table: p
                                      columns: [id]
                                  INNER m
                                    keys: [m.__qdb_outer_ref__0_id = p.id]
                                    Project
                                      columns: [a.id AS aid, b.id AS bid, case(__qdb_outer_ref__0.__qdb_outer_ref__marker_0 = null, b.__qdb_outer_ref__0_id, __qdb_outer_ref__0.__qdb_outer_ref__0_id) AS __qdb_outer_ref__0_id]
                                      Join
                                        Master a
                                          Scan
                                            table: a
                                            columns: [id, x]
                                        CROSS c
                                          Scan
                                            table: c
                                            columns: []
                                        CROSS __qdb_outer_ref__0
                                          Aggregate
                                            keys: [id AS __qdb_outer_ref__0_id]
                                            values: [count() AS __qdb_outer_ref__marker_0]
                                            Scan
                                              table: p
                                              columns: [id]
                                        FULL b
                                          keys: [b.k = a.x, b.__qdb_outer_ref__0_id = __qdb_outer_ref__0.__qdb_outer_ref__0_id]
                                          on: b.id > b.__qdb_outer_ref__0_id
                                          Join
                                            Master
                                              Scan
                                                table: b
                                                columns: [id, k]
                                            CROSS __qdb_outer_ref__0_1
                                              DomainRead
                                                columns: [__qdb_outer_ref__0_id]
                            """ : """
                            Sort
                              keys: [pid, aid, bid]
                              Project
                                columns: [p.id AS pid, m.aid, m.bid]
                                Join
                                  Master p
                                    Scan
                                      table: p
                                      columns: [id]
                                  INNER m
                                    keys: [m.__qdb_outer_ref__0_id = p.id]
                                    Project
                                      columns: [a.id AS aid, b.id AS bid, __qdb_outer_ref__0_id]
                                      Project
                                        columns: [a.id, b.id AS id1, case(__qdb_outer_ref__0.__qdb_outer_ref__marker_0 = null, b.__qdb_outer_ref__0_id, __qdb_outer_ref__0.__qdb_outer_ref__0_id) AS __qdb_outer_ref__0_id]
                                        Join
                                          Master a
                                            Scan
                                              table: a
                                              columns: [id, x]
                                          CROSS c
                                            Scan
                                              table: c
                                              columns: []
                                          CROSS __qdb_outer_ref__0
                                            Aggregate
                                              keys: [id AS __qdb_outer_ref__0_id]
                                              values: [count() AS __qdb_outer_ref__marker_0]
                                              Scan
                                                table: p
                                                columns: [id]
                                          FULL b
                                            keys: [b.k = a.x, b.__qdb_outer_ref__0_id = __qdb_outer_ref__0.__qdb_outer_ref__0_id]
                                            on: b.id > b.__qdb_outer_ref__0_id
                                            Join
                                              Master
                                                Scan
                                                  table: b
                                                  columns: [id, k]
                                              CROSS __qdb_outer_ref__0_1
                                                DomainRead
                                                  columns: [__qdb_outer_ref__0_id]
                            """);
        });
    }

    @Test
    public void testProjectAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.v FROM o JOIN LATERAL (SELECT x * 10 + o.id v FROM t WHERE k = o.k) d ORDER BY o.id, d.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t11
                            1\t21
                            1\t71
                            2\t32
                            2\t42
                            2\t82
                            3\t53
                            3\t63
                            """);
            assertQuery("SELECT o.id, d.v FROM o JOIN LATERAL (SELECT v FROM (SELECT x * 10 v, k FROM t) d WHERE d.k = o.k) d ORDER BY o.id, d.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            1\t20
                            1\t70
                            2\t30
                            2\t40
                            2\t80
                            3\t50
                            3\t60
                            """);
        });
    }

    @Test
    public void testRenamedProjectionAliasChain() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT m.b, l.a, l.b AS lb, l.c FROM (SELECT 100 AS b) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, a AS b, b+1 AS c FROM (SELECT 1 AS x)
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            b\ta\tlb\tc
                            100\t1\t1\t2
                            """);
            execute("CREATE TABLE alias_values (x LONG)");
            execute("INSERT INTO alias_values VALUES (1), (2), (NULL)");
            assertQuery("""
                    SELECT m.b, l.a, l.b AS lb, l.c, l.d FROM (SELECT 100 AS b, 200 AS c) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, a AS b, b AS c, c+1 AS d FROM alias_values
                    ) l ORDER BY l.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\ta\tlb\tc\td
                            100\tnull\tnull\tnull\tnull
                            100\t1\t1\t1\t2
                            100\t2\t2\t2\t3
                            """);
            assertQuery("SELECT x AS a, a AS b, b AS c, c AS d, d+1 AS e FROM alias_values ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td\te
                            null\tnull\tnull\tnull\tnull
                            1\t1\t1\t1\t2
                            2\t2\t2\t2\t3
                            """);
        });
    }

    @Test
    public void testRenamedProjectionAliasesPreserveSourcePrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alias_values (x LONG, b LONG)");
            execute("INSERT INTO alias_values VALUES (1, 10), (2, NULL), (NULL, 30)");
            assertQuery("""
                    SELECT m.b, l.a, l.b AS lb, l.c, l.d FROM (SELECT 100 AS b) m
                    CROSS JOIN LATERAL (
                        SELECT x AS a, a AS b, b+1 AS c, m.b+1 AS d FROM alias_values
                    ) l ORDER BY l.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\ta\tlb\tc\td
                            100\tnull\tnull\t31\t101
                            100\t1\t1\t11\t101
                            100\t2\t2\tnull\t101
                            """);
        });
    }

    @Test
    public void testRenamedProjectionAliasesPreserveSourceQualification() throws Exception {
        assertMemoryLeak(() -> {
            assertException("SELECT s.x AS a,a AS b,s.b+1 AS c FROM long_sequence(2) s", 23, "Invalid column: s.b");
            assertException(
                    "SELECT o.b,l.* FROM (SELECT 100 AS b) o CROSS JOIN LATERAL " +
                            "(SELECT s.x AS a,a AS b,s.b+1 AS c FROM long_sequence(2) s) l",
                    83,
                    "Invalid column: s.b"
            );
            assertQuery("SELECT s.x AS a, a AS b, b+s.x AS c FROM long_sequence(2) s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            1\t1\t2
                            2\t2\t4
                            """);
            assertQuery("""
                    SELECT s.x AS a, a AS b, b+s.x AS c, row_number() OVER () AS rn
                    FROM long_sequence(2) s ORDER BY a
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb\tc\trn
                            1\t1\t2\t1
                            2\t2\t4\t2
                            """);
        });
    }

    @Test
    public void testRightAndFullJoinInBodyMatchedRows() throws Exception {
        // #7803
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createAKeyOnly("(10, 1), (11, 2)");
            createB("(20, 1, 1), (21, 2, 2)");
            assertQuery("""
                    SELECT o.id, t.aid, t.cid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, c.id cid, s.id sid FROM a
                        FULL JOIN b c ON c.k = a.k
                        LEFT JOIN (SELECT id, k FROM b WHERE x != o.x) s ON s.k = a.k
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tcid\tsid
                            1\t10\t20\tnull
                            1\t11\t21\t21
                            2\t10\t20\t20
                            2\t11\t21\tnull
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, c.id cid FROM a
                        FULL JOIN (SELECT id, k FROM b WHERE x = o.x) c ON c.k = a.k
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tcid
                            1\t10\t20
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t21
                            """);
        });
    }

    @Test
    public void testRightJoinBodyInUnionAllBranch() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                        UNION ALL
                        SELECT -1, x.k FROM xs x WHERE x.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\t-1\t1
                            1\t10\t100
                            2\tnull\t100
                            2\tnull\t101
                            """);
        });
    }

    @Test
    public void testRightJoinedCorrelatedSubQueryWithNullOuterKey() throws Exception {
        // #7726
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, NULL)");
            createA("(10, 1)");
            createB("(20, 5, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tsid
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.id = s.id
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tsid
                            """);
            execute("INSERT INTO b VALUES (21, 1, 1), (22, 7, NULL)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t21
                            2\tnull\t22
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.id = s.id
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            2\tnull\t22
                            """);
        });
    }

    @Test
    public void testRightJoinOnReadingOuterColumn() throws Exception {
        // #7723
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.c FROM orders o JOIN LATERAL (
                        SELECT count(*) c FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t2
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND t.x = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
            assertQuery("""
                    SELECT o.id, l.rid FROM orders o JOIN LATERAL (
                        SELECT r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE t.id IS NULL
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\trid
                            1\t101
                            2\t100
                            2\t101
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON r.k = o.k AND t.id > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\t10\t100
                            2\tnull\t100
                            2\t10\t101
                            """);
        });
    }

    @Test
    public void testRightJoinOnReadingTwoOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            execute("CREATE TABLE o (id INT, k INT, lim INT)");
            execute("INSERT INTO o VALUES (1, 1, 5), (2, 1, 50)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k AND t.id > o.lim
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(PER_OUTER_ROW_RIGHT_JOIN);
        });
    }

    @Test
    public void testRightJoinPlanKeepsOnAndKeysSlaveDomain() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid
                        FROM (SELECT id, x FROM trades WHERE x = o.k) t RIGHT JOIN refunds r ON t.x = r.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .assertsLogicalPlan("""
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, r.__qdb_outer_ref__0_k]
                                      Join
                                        Master t
                                          Project
                                            columns: [id, x, x AS __qdb_outer_ref__0_k]
                                            Scan
                                              table: trades
                                              columns: [id, x]
                                        RIGHT r
                                          keys: [r.k = t.x, r.__qdb_outer_ref__0_k = t.__qdb_outer_ref__0_k]
                                          Join
                                            Master
                                              Scan
                                                table: refunds
                                                columns: [id, k]
                                            CROSS __qdb_outer_ref__0
                                              Aggregate
                                                keys: [k AS __qdb_outer_ref__0_k]
                                                values: []
                                                Scan
                                                  table: orders
                                                  columns: [k]
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid, l.xk FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid, x.k xk
                        FROM trades t FULL JOIN refunds r ON r.k = t.x
                        LEFT JOIN (SELECT k, v FROM xs WHERE k = o.k) x ON x.v > 0
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .assertsLogicalPlan(isBatchEngine() ? """
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid, l.xk]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, x.k AS xk, __qdb_outer_ref__0.__qdb_outer_ref__0_k]
                                      Join
                                        Master t
                                          Scan
                                            table: trades
                                            columns: [id, x]
                                        FULL r
                                          keys: [r.k = t.x]
                                          Scan
                                            table: refunds
                                            columns: [id, k]
                                        CROSS __qdb_outer_ref__0
                                          Aggregate
                                            keys: [k AS __qdb_outer_ref__0_k]
                                            values: []
                                            Scan
                                              table: orders
                                              columns: [k]
                                        LEFT x
                                          keys: [x.__qdb_outer_ref__0_k = __qdb_outer_ref__0.__qdb_outer_ref__0_k]
                                          Project
                                            columns: [k, k AS __qdb_outer_ref__0_k]
                                            Filter
                                              predicate: v > 0
                                              Scan
                                                table: xs
                                                columns: [k, v]
                            """ : """
                            Sort
                              keys: [id, tid, rid]
                              Project
                                columns: [o.id, l.tid, l.rid, l.xk]
                                Join
                                  Master o
                                    Scan
                                      table: orders
                                      columns: [id, k]
                                  INNER l
                                    keys: [l.__qdb_outer_ref__0_k = o.k]
                                    Project
                                      columns: [t.id AS tid, r.id AS rid, x.k AS xk, __qdb_outer_ref__0.__qdb_outer_ref__0_k]
                                      Join
                                        Master t
                                          Scan
                                            table: trades
                                            columns: [id, x]
                                        FULL r
                                          keys: [r.k = t.x]
                                          Scan
                                            table: refunds
                                            columns: [id, k]
                                        CROSS __qdb_outer_ref__0
                                          Aggregate
                                            keys: [k AS __qdb_outer_ref__0_k]
                                            values: []
                                            Scan
                                              table: orders
                                              columns: [k]
                                        LEFT x
                                          keys: [x.__qdb_outer_ref__0_k = __qdb_outer_ref__0.__qdb_outer_ref__0_k]
                                          on: x.v > 0
                                          Project
                                            columns: [k, v, k AS __qdb_outer_ref__0_k]
                                            Scan
                                              table: xs
                                              columns: [k, v]
                            """);
        });
    }

    @Test
    public void testRightJoinToSubQueryWithCorrelatedOn() throws Exception {
        // #7729
        assertMemoryLeak(() -> {
            createOuterKeyed("(1, 1, 1), (2, 2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 1), (21, 2, 3)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a RIGHT JOIN (SELECT id, k FROM b) s ON a.x = s.k AND s.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\tnull\t21
                            1\t10\t20
                            2\tnull\t20
                            2\t11\t21
                            """);
        });
    }

    @Test
    public void testRightOrFullJoinWithNullOuterValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("CREATE TABLE trades (id INT, x INT)");
            execute("CREATE TABLE refunds (id INT, k INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2), (3, NULL)");
            execute("INSERT INTO trades VALUES (10, 1), (11, NULL)");
            execute("INSERT INTO refunds VALUES (100, 1), (101, 2), (102, NULL)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            2\tnull\t100
                            2\tnull\t101
                            2\tnull\t102
                            3\tnull\t100
                            3\tnull\t101
                            3\t11\t102
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            1\t11\tnull
                            2\tnull\t100
                            2\tnull\t101
                            2\tnull\t102
                            2\t10\tnull
                            2\t11\tnull
                            3\tnull\t100
                            3\tnull\t101
                            3\t10\tnull
                            3\t11\t102
                            """);
            execute("CREATE TABLE od (id INT, d DOUBLE, s SYMBOL)");
            execute("CREATE TABLE td (id INT, d DOUBLE)");
            execute("CREATE TABLE rd (id INT, s SYMBOL, d DOUBLE)");
            execute("INSERT INTO od VALUES (1, 1.5, 'a'), (2, NULL, NULL)");
            execute("INSERT INTO td VALUES (10, 1.5), (11, NULL)");
            execute("INSERT INTO rd VALUES (100, 'a', 1.5), (101, NULL, NULL), (102, 'b', 2.5)");
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM od o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM td t RIGHT JOIN rd r ON t.d = r.d AND r.s = o.s AND r.d = o.d
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            2\tnull\t100
                            2\tnull\t102
                            2\t11\t101
                            """);
            assertQuery("""
                    SELECT o.id, l.tid, l.rid FROM od o JOIN LATERAL (
                        SELECT t.id tid, r.id rid FROM td t FULL JOIN rd r ON t.d = r.d AND r.s = o.s AND r.d = o.d
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            1\t11\tnull
                            2\tnull\t100
                            2\tnull\t102
                            2\t10\tnull
                            2\t11\t101
                            """);
        });
    }

    @Test
    public void testSameNamedOuterColumnsOfTwoOuterTables() throws Exception {
        // #7803 section 6
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (id INT, x INT)");
            execute("INSERT INTO o1 VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE o2 (id INT, x INT)");
            execute("INSERT INTO o2 VALUES (1, 5), (2, 6)");
            createAKeyOnly("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT, x INT, y INT)");
            execute("INSERT INTO b VALUES (20, 1, 1, 5), (21, 2, 2, 6)");
            assertQuery("""
                    SELECT p.id, t.aid, t.rid FROM o1 p JOIN o2 q ON q.id = p.id CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid FROM a
                        LEFT JOIN (SELECT id, k FROM b WHERE x = p.x AND y = q.x) r ON r.k = a.k
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid
                            1\t10\t20
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT p.id, t.aid, t.rid FROM o1 p JOIN o2 q ON q.id = p.id CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid FROM a
                        JOIN (SELECT id, k FROM b WHERE x = p.x AND y = q.x) r ON r.k = a.k
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid
                            1\t10\t20
                            2\t11\t21
                            """);
        });
    }

    @Test
    public void testSameNamedOuterColumnsOfTwoOuterTablesInSetOperationBranches() throws Exception {
        // #8710
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (id INT, x INT)");
            execute("INSERT INTO o1 VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE o2 (id INT, x INT)");
            execute("INSERT INTO o2 VALUES (1, 5), (2, 6)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("INSERT INTO b VALUES (20, 1), (21, 2), (22, 5), (23, 6)");
            final String query = """
                    SELECT p.id, t.bid FROM o1 p JOIN o2 q ON q.id = p.id CROSS JOIN LATERAL (
                        SELECT id bid FROM b WHERE x = p.x
                        %s
                        %s
                    ) t ORDER BY 1, 2
                    """;
            final String bothRows = """
                    id\tbid
                    1\t20
                    1\t22
                    2\t21
                    2\t23
                    """;
            assertQuery(query.formatted("UNION ALL", "SELECT id bid FROM b WHERE x = q.x"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(bothRows);
            assertQuery(query.formatted("UNION", "SELECT id bid FROM b WHERE x = q.x"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(bothRows);
            assertQuery(query.formatted("UNION ALL", "SELECT b1.id bid FROM b b1 JOIN (SELECT id FROM b WHERE x = q.x) r ON r.id = b1.id"))
                    .noLeakCheck()
                    .expectSize()
                    .returns(bothRows);
            assertQuery(query.formatted("EXCEPT", "SELECT id bid FROM b WHERE x = q.x"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid
                            1\t20
                            2\t21
                            """);
            assertQuery("""
                    SELECT p.id, t.bid FROM o1 p JOIN o2 q ON q.id = p.id CROSS JOIN LATERAL (
                        SELECT id bid FROM b WHERE x = p.x OR x = q.x
                        INTERSECT
                        SELECT id bid FROM b WHERE x = q.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid
                            1\t22
                            2\t23
                            """);
            assertQuery("""
                    SELECT p.id, t.bid, t.px, t.qx FROM o1 p JOIN o2 q ON q.id = p.id CROSS JOIN LATERAL (
                        SELECT id bid, p.x px, q.x qx FROM b WHERE x = p.x
                        UNION ALL
                        SELECT id bid, p.x px, q.x qx FROM b WHERE x = q.x
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tbid\tpx\tqx
                            1\t20\t1\t5
                            1\t22\t1\t5
                            2\t21\t2\t6
                            2\t23\t2\t6
                            """);
        });
    }

    @Test
    public void testSameNamedOuterColumnsWithNumberedNames() throws Exception {
        // the outer columns id, id, id1 and ID of four tables each carry a name of their own into the body, whichever
        // order the tables join in
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, v INT)");
            execute("INSERT INTO a VALUES (10, 1), (30, 2), (40, 3), (60, 4)");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (20, 1), (30, 2), (50, 3), (70, 4)");
            execute("CREATE TABLE c (id1 INT, k INT)");
            execute("INSERT INTO c VALUES (200, 1), (300, 2), (500, 3), (700, 4)");
            execute("CREATE TABLE d (ID INT, k INT)");
            execute("INSERT INTO d VALUES (2000, 1), (3000, 2), (5000, 3), (7000, 4)");
            execute("CREATE TABLE r (cid INT, cv INT)");
            execute("INSERT INTO r VALUES (10, 100), (30, 300), (60, 600), (99, 999)");
            execute("CREATE TABLE t1 (m INT, x INT, y INT, v1 INT)");
            execute("INSERT INTO t1 VALUES (1, 10, 20, 101), (2, 30, 30, 102), (3, 40, 50, 103)");
            execute("CREATE TABLE t2 (m INT, v2 INT)");
            execute("INSERT INTO t2 VALUES (1, 201), (2, 202), (4, 204)");
            assertQuery("""
                    SELECT a.id aid, b.id bid, c.id1 c1, d.ID did, t.cnt, r.cv
                    FROM a JOIN b ON a.v = b.k JOIN c ON a.v = c.k JOIN d ON a.v = d.k
                    CROSS JOIN LATERAL (
                        SELECT count(*) cnt FROM t1 WHERE t1.x = a.id AND t1.y = b.id AND c.id1 > 0 AND d.ID > 0
                    ) t
                    RIGHT JOIN r ON a.id = r.cid
                    ORDER BY r.cid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid\tc1\tdid\tcnt\tcv
                            10\t20\t200\t2000\t1\t100
                            30\t30\t300\t3000\t1\t300
                            60\t70\t700\t7000\t0\t600
                            null\tnull\tnull\tnull\tnull\t999
                            """);
            assertQuery("""
                    SELECT a.id aid, c.id1 c1, b.id bid, d.ID did, t.v1, t.v2, t.s
                    FROM a JOIN c ON a.v = c.k JOIN b ON a.v = b.k JOIN d ON a.v = d.k
                    CROSS JOIN LATERAL (
                        SELECT c.id1 + b.id + d.ID s, t1.v1, t2.v2 FROM t1 RIGHT JOIN t2 ON t1.m = t2.m AND t1.x = a.id
                    ) t
                    ORDER BY aid, v2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            aid\tc1\tbid\tdid\tv1\tv2\ts
                            10\t200\t20\t2000\t101\t201\t2220
                            10\t200\t20\t2000\tnull\t202\t2220
                            10\t200\t20\t2000\tnull\t204\t2220
                            30\t300\t30\t3000\tnull\t201\t3330
                            30\t300\t30\t3000\t102\t202\t3330
                            30\t300\t30\t3000\tnull\t204\t3330
                            40\t500\t50\t5000\tnull\t201\t5550
                            40\t500\t50\t5000\tnull\t202\t5550
                            40\t500\t50\t5000\tnull\t204\t5550
                            60\t700\t70\t7000\tnull\t201\t7770
                            60\t700\t70\t7000\tnull\t202\t7770
                            60\t700\t70\t7000\tnull\t204\t7770
                            """);
        });
    }

    @Test
    public void testSampleByAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String expected = """
                    id\tts\ta
                    1\t2024-01-01T00:00:00.000000Z\t1.5
                    1\t2024-01-01T02:00:00.000000Z\t3.3333333333333335
                    1\t2024-01-01T04:00:00.000000Z\t5.166666666666667
                    1\t2024-01-01T06:00:00.000000Z\t7.0
                    2\t2024-01-01T00:00:00.000000Z\t1.25
                    2\t2024-01-01T02:00:00.000000Z\t3.5
                    2\t2024-01-01T04:00:00.000000Z\t5.75
                    2\t2024-01-01T06:00:00.000000Z\t8.0
                    3\t2024-01-01T00:00:00.000000Z\tnull
                    3\t2024-01-01T02:00:00.000000Z\tnull
                    3\t2024-01-01T04:00:00.000000Z\t5.5
                    3\t2024-01-01T06:00:00.000000Z\tnull
                    """;
            assertQuery("SELECT o.id, d.ts, d.a FROM o JOIN LATERAL (SELECT ts, avg(x) a FROM e WHERE k = o.k SAMPLE BY 2h FILL(LINEAR)) d ORDER BY o.id, d.ts")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.ts, d.a FROM o JOIN LATERAL (
                        SELECT ts, a FROM (SELECT ts, k, avg(x) a FROM e SAMPLE BY 2h FILL(LINEAR)) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.ts
                    """)
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testSampleByFillOuterCopiedIntoDomain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sb (sym SYMBOL INDEX, s STRING, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sb VALUES
                        ('a', 'x', 1, '2024-01-01T00:10:00.000000Z'),
                        ('b', 'q', 2, '2024-01-01T00:20:00.000000Z'),
                        ('a', 'y', 3, '2024-01-01T03:10:00.000000Z')
                    """);
            assertQuery("""
                    SELECT o.ts, o.f, l.c
                    FROM (SELECT ts, first(s) f, last(i) li FROM sb WHERE sym = 'a' SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION) o
                    JOIN LATERAL (SELECT count() c FROM sb x WHERE x.i <= o.li) l
                    ORDER BY o.ts
                    """)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tf\tc
                            2024-01-01T00:10:00.000000Z\tx\t1
                            2024-01-01T01:10:00.000000Z\tx\t1
                            2024-01-01T02:10:00.000000Z\tx\t1
                            2024-01-01T03:10:00.000000Z\ty\t3
                            """);
        });
    }

    @Test
    public void testScalarCountBeforeRightJoinInLeftLateral() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT o.id, l.rid, l.n FROM orders o LEFT JOIN LATERAL (
                        SELECT r.id rid, c.n FROM trades t
                        CROSS JOIN (SELECT count(*) n FROM xs WHERE k = o.k) c
                        RIGHT JOIN refunds r ON t.x = r.k
                    ) l ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\trid\tn
                            1\t100\t1
                            1\t101\tnull
                            2\t100\t0
                            2\t101\tnull
                            """);
        });
    }

    @Test
    public void testScalarCountGuardedByNullableDerivedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO o VALUES
                        (1, 1, NULL),
                        (2, 2, NULL),
                        (3, 3, '2024-01-01T00:00:03.000000Z'),
                        (4, 4, '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE t (k INT)");
            execute("INSERT INTO t VALUES (1), (1), (3)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 2), (50, 5)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM (SELECT id, k, ts FROM o ORDER BY ts) o TIMESTAMP(ts)
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t50
                            1\t2\t10
                            2\t0\t20
                            3\t1\tnull
                            4\t0\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM (SELECT id, k, ts FROM o ORDER BY ts) o TIMESTAMP(ts)
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t50
                            1\t2\t10
                            2\t0\t20
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM (SELECT id, k, ts FROM o ORDER BY ts) o TIMESTAMP(ts)
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            LEFT JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            1\t2\t10
                            2\t0\t20
                            3\t1\tnull
                            4\t0\tnull
                            """);
                }
            }
        });
    }

    @Test
    public void testScalarCountGuardedByOuterDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO o VALUES (1, 1, '2024-01-01T00:00:01.000000Z'), (2, 2, '2024-01-01T00:00:02.000000Z'), (3, 3, '2024-01-01T00:00:03.000000Z')");
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 9)");
            final String sql = """
                    SELECT o.id, x.cnt, r.id rid FROM o
                    CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                    FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                    """;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, sql, """
                            id\tcnt\trid
                            null\tnull\t20
                            1\t2\t10
                            2\t1\tnull
                            3\t0\tnull
                            """);
                }
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining("__qdb_row_marker__", "true AS ")
                    .assertsPlanNotContaining("__qdb_row_marker__", "true]");
        });
    }

    @Test
    public void testScalarCountGuardedByOverriddenNativeTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, ts TIMESTAMP, native_ts TIMESTAMP) TIMESTAMP(native_ts)");
            execute("""
                    INSERT INTO o VALUES
                        (1, 1, NULL, '2024-01-01T00:00:01.000000Z'),
                        (2, 2, NULL, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE t (k INT)");
            execute("INSERT INTO t VALUES (1), (1)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 2), (30, 3)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o TIMESTAMP(ts)
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t30
                            1\t2\t10
                            2\t0\t20
                            """);
                }
            }
        });
    }

    @Test
    public void testScalarCountMarksOuterRowsOfRightJoinedPrefix() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 9)");
            execute("CREATE TABLE r2 (id INT, k INT)");
            execute("INSERT INTO r2 VALUES (100, 1), (200, 7)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT o.id, r2.id r2id, x.cnt, r.id rid FROM o
                            RIGHT JOIN r2 ON r2.k = o.k
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k) x
                            FULL JOIN r ON r.k = r2.k ORDER BY r2id, rid
                            """, """
                            id\tr2id\tcnt\trid
                            null\tnull\tnull\t20
                            1\t100\t2\t10
                            null\t200\t0\tnull
                            """);
                }
            }
            assertQuery("""
                    SELECT o.id, x.cnt, r.id rid FROM o
                    CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                    RIGHT JOIN r ON r.k = o.k
                    """)
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Projection             |       |       1 |
                            |*  1 | └─Hash Right Join      |       |       1 |
                            |*  2 |   ├─Hash Left Join     |       |       1 |
                            |   3 |   │ ├─Projection       |       |       1 |
                            |   4 |   │ │ └─Table Scan     | o     |       1 |
                            |   5 |   │ └─Hash Build       |       |       1 |
                            |   6 |   │   └─Projection     |       |       1 |
                            |   7 |   │     └─Group By     |       |       1 |
                            |   8 |   │       └─Table Scan | t     |       1 |
                            |   9 |   └─Hash Build         |       |       1 |
                            |  10 |     └─Table Scan       | r     |       1 |
                            --------------------------------------------------
                            
                               0 - columns: [o.id, case(o.__qdb_row_marker__0, coalesce(x.cnt, 0), null) AS cnt, r.id AS rid]
                               1 - condition: o.k = r.k
                               2 - condition: o.k = x.__qdb_outer_ref__0_k
                               3 - columns: [o.id, o.k, true AS __qdb_row_marker__0]
                               6 - columns: [cnt, __qdb_outer_ref__0_k]
                               7 - keys: [k AS __qdb_outer_ref__0_k]
                                   values: [count() AS cnt]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [o.id,case([o.__qdb_row_marker__0,coalesce(x.cnt,0L),nullL]),r.id]
                                Hash Right Outer Join Light
                                  condition: r.k=o.k
                                    Hash Left Outer Join Light
                                      condition: x.__qdb_outer_ref__0_k=o.k
                                        VirtualRecord
                                          functions: [id,k,true]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: o
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: true workers: 1
                                                  keys: [k]
                                                  values: [count(*)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r
                            """);
        });
    }

    @Test
    public void testScalarCountNullExtendedByLaterOuterJoin() throws Exception {
        // #7875
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20)");
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (10, 1), (20, 9)");
            final String rightJoined = """
                    id\tcnt\trid
                    1\t2\t10
                    null\tnull\t20
                    """;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k ORDER BY rid
                            """, rightJoined);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(v) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k ORDER BY rid
                            """, rightJoined);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x ON true
                            RIGHT JOIN r ON r.k = o.k ORDER BY rid
                            """, rightJoined);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            LEFT JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x ON true
                            RIGHT JOIN r ON r.k = o.k ORDER BY rid
                            """, rightJoined);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, x.s, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt, sum(v) s FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k ORDER BY rid
                            """, """
                            id\tcnt\ts\trid
                            1\t2\t21\t10
                            null\tnull\tnull\t20
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k WHERE x.cnt IS NULL
                            """, """
                            id\tcnt\trid
                            null\tnull\t20
                            """, false, false);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t20
                            1\t2\t10
                            2\t1\tnull
                            3\t0\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.c2, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) + 2 c2 FROM t WHERE t.k = o.k) x
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tc2\trid
                            null\tnull\t20
                            1\t4\t10
                            2\t3\tnull
                            3\t2\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k < o.k ORDER BY rid, o.id
                            """, """
                            id\tcnt\trid
                            2\t1\t10
                            3\t0\t10
                            null\tnull\t20
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, y.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k + 1) y
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\tcnt1\trid
                            null\tnull\tnull\t20
                            1\t2\t1\t10
                            2\t1\t0\tnull
                            3\t0\t0\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            LEFT JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x ON x.cnt = 0
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t20
                            1\tnull\t10
                            2\tnull\tnull
                            3\t0\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k LIMIT 0) x
                            FULL JOIN r ON r.k = o.k ORDER BY rid
                            """, """
                            id\tcnt\trid
                            null\tnull\t10
                            null\tnull\t20
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.s, x.five, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT sum(v) s, 5 five FROM t WHERE t.k = o.k) x
                            FULL JOIN r ON r.k = o.k ORDER BY o.id, rid
                            """, """
                            id\ts\tfive\trid
                            null\tnull\tnull\t20
                            1\t21\t5\t10
                            2\t20\t5\tnull
                            3\tnull\t5\tnull
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt, y.cnt, r.id rid FROM o
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x
                            RIGHT JOIN r ON r.k = o.k
                            CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r.k) y ORDER BY rid
                            """, """
                            id\tcnt\tcnt1\trid
                            1\t2\t2\t10
                            null\tnull\t0\t20
                            """);
                    assertQueryReturns(compiler, """
                            SELECT o.id, y.cnt, y.rid FROM o CROSS JOIN LATERAL (
                                SELECT x.cnt, r3.id rid FROM r r2
                                CROSS JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = r2.k) x
                                RIGHT JOIN r r3 ON r3.k = r2.k + o.k - 1
                            ) y ORDER BY o.id, y.rid
                            """, """
                            id\tcnt\trid
                            1\t2\t10
                            1\t0\t20
                            2\tnull\t10
                            2\tnull\t20
                            3\tnull\t10
                            3\tnull\t20
                            """, true, true);
                    assertQueryReturns(compiler, """
                            SELECT o.id, x.cnt FROM o
                            LEFT JOIN LATERAL (SELECT count(*) cnt FROM t WHERE t.k = o.k) x ON x.cnt = 0 ORDER BY o.id
                            """, """
                            id\tcnt
                            1\tnull
                            2\tnull
                            3\t0
                            """);
                }
            }
        });
    }

    @Test
    public void testSharedDomainReadByMoreThanOneConsumer() throws Exception {
        // #7803 section 3
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createA("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT, x INT, y INT)");
            execute("INSERT INTO b VALUES (20, 1, 1, 5), (21, 2, 2, 6)");
            execute("CREATE TABLE c (id INT, y INT)");
            execute("INSERT INTO c VALUES (30, 5), (31, 6)");
            assertQuery("""
                    SELECT o.id, t.aid, t.bid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, s.id bid, c.id cid FROM a
                        JOIN (SELECT id, k, y FROM b WHERE x != o.x) s ON s.k = a.x
                        LEFT JOIN c ON c.y = s.y
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t11\t21\t31
                            2\t10\t20\t30
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, s.id bid FROM a
                        JOIN (SELECT id, k, x FROM b WHERE k = o.x OR k = o.id) s ON s.x = a.x
                        WHERE s.k = o.x
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, t.cid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT c.id cid, s.id sid FROM c
                        LEFT JOIN (
                            SELECT n1.id, n1.y FROM b n1 JOIN (SELECT k FROM b WHERE k != o.x) n2 ON n2.k = n1.k
                        ) s ON s.y = c.y
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcid\tsid
                            1\t30\tnull
                            1\t31\t21
                            2\t30\t20
                            2\t31\tnull
                            """);
            assertQuery("""
                    SELECT o.id, t.cid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT c.id cid, s.id sid FROM c
                        JOIN (
                            SELECT n1.id, n1.y FROM b n1 JOIN (SELECT k FROM b WHERE k != o.x) n2 ON n2.k = n1.k
                        ) s ON s.y = c.y
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcid\tsid
                            1\t31\t21
                            2\t30\t20
                            """);
        });
    }

    @Test
    public void testSharedDomainSourceFreedAfterExplainAndFailedCreate() throws Exception {
        // #7803 section 3
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createA("(10, 1), (11, 2)");
            execute("CREATE TABLE b (id INT, k INT, x INT, y INT)");
            execute("INSERT INTO b VALUES (20, 1, 1, 5), (21, 2, 2, 6)");
            execute("CREATE TABLE c (id INT, y INT)");
            execute("INSERT INTO c VALUES (30, 5), (31, 6)");
            printSql("""
                    EXPLAIN SELECT o.id, t.aid, t.bid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, s.id bid, c.id cid FROM a
                        JOIN (SELECT id, k, y FROM b WHERE x != o.x) s ON s.k = a.x
                        LEFT JOIN c ON c.y = s.y
                    ) t
                    """);
            TestUtils.assertContains(sink, isBatchEngine() ? "Hash Left Join" : "Hash Left Outer Join");
            final String sql = """
                    CREATE TABLE ct AS (
                        SELECT o.id, t.aid, t.bid, t.cid FROM o CROSS JOIN LATERAL (
                            SELECT a.id aid, s.id bid, c.id cid FROM a
                            JOIN (SELECT id, k, y FROM b WHERE x != o.x) s ON s.k = a.x
                            LEFT JOIN c ON c.y = s.y
                        ) t
                    ), CAST(no_such_col AS LONG)
                    """;
            assertExceptionNoLeakCheck(sql, sql.indexOf("no_such_col"), "CAST column doesn't exist [column=no_such_col]");
        });
    }

    @Test
    public void testSharedSymbolDomainReadByMoreThanOneConsumer() throws Exception {
        // #7803 section 3
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x SYMBOL)");
            execute("INSERT INTO o VALUES (1, '1'), (2, '2')");
            execute("CREATE TABLE a (id INT, x SYMBOL)");
            execute("INSERT INTO a VALUES (10, '1'), (11, '2')");
            execute("CREATE TABLE b (id INT, k SYMBOL, x SYMBOL, y INT)");
            execute("INSERT INTO b VALUES (20, '1', '1', 5), (21, '2', '2', 6)");
            execute("CREATE TABLE c (id INT, y INT)");
            execute("INSERT INTO c VALUES (30, 5), (31, 6)");
            assertQuery("""
                    SELECT o.id, t.aid, t.bid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, s.id bid, c.id cid FROM a
                        JOIN (SELECT id, k, y FROM b WHERE x != o.x) s ON s.k = a.x
                        LEFT JOIN c ON c.y = s.y
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t11\t21\t31
                            2\t10\t20\t30
                            """);
        });
    }

    @Test
    public void testSortAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String expected = """
                    id\tx
                    1\t1
                    1\t2
                    1\t7
                    2\t3
                    2\t4
                    2\t8
                    3\t5
                    3\t6
                    """;
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM t WHERE k = o.k ORDER BY x DESC) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, d.x FROM o JOIN LATERAL (SELECT x FROM (SELECT x, k FROM t ORDER BY x DESC) d WHERE d.k = o.k) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testStandaloneUnnestBeforeCorrelatedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            final String expected = """
                    id\tn
                    1\t14
                    2\t12
                    3\t10
                    4\t0
                    """;
            assertQuery("""
                    SELECT o.id, d.n FROM o JOIN LATERAL (
                        SELECT count() n FROM UNNEST(ARRAY[1.0, 2.0]) u(v) CROSS JOIN t WHERE t.x > o.k
                    ) d ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.n FROM o JOIN LATERAL (
                        SELECT count() n FROM long_sequence(1) CROSS JOIN UNNEST(ARRAY[1.0, 2.0]) u(v) CROSS JOIN t WHERE t.x > o.k
                    ) d ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testStandaloneUnnestOfOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arrs (id INT, arr DOUBLE[], w DOUBLE[])");
            execute("""
                    INSERT INTO arrs VALUES
                    (1, ARRAY[1.0, 2.0], ARRAY[10.0]),
                    (2, ARRAY[3.0], ARRAY[30.0, 31.0]),
                    (3, ARRAY[]::DOUBLE[], NULL),
                    (4, NULL, ARRAY[40.0])
                    """);
            final String standalone = "SELECT o.id, d.v FROM arrs o JOIN LATERAL (SELECT u.v FROM UNNEST(o.arr) u(v)) d";
            final String crossJoined = "SELECT o.id, d.v FROM arrs o JOIN LATERAL (SELECT u.v FROM long_sequence(1) CROSS JOIN UNNEST(o.arr) u(v)) d";
            final String values = """
                    id\tv
                    1\t1.0
                    1\t2.0
                    2\t3.0
                    """;
            assertQuery(standalone + " ORDER BY o.id, d.v").noLeakCheck().expectSize().returns(values);
            assertQuery(crossJoined + " ORDER BY o.id, d.v").noLeakCheck().expectSize().returns(values);
            final String plan = """
                    SelectedRecord
                        Hash Join
                          condition: d.__qdb_outer_ref__0_arr=o.arr
                            PageFrame
                                Row forward scan
                                Frame forward scan on: arrs
                            Hash
                                SelectedRecord
                                    Unnest
                                      columns: [v]
                                        Cross Join
                                            long_sequence count: 1
                                            Async Group By workers: 1
                                              keys: [__qdb_outer_ref__0_arr]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: arrs
                    """;
            final String batchPlan = """
                    ------------------------------------------------------------
                    | Id | Operation                 | Table         | Workers |
                    ------------------------------------------------------------
                    |  0 | Projection                |               |       1 |
                    |* 1 | └─Hash Join               |               |       1 |
                    |  2 |   ├─Table Scan            | arrs          |       1 |
                    |  3 |   └─Hash Build            |               |       1 |
                    |  4 |     └─Projection          |               |       1 |
                    |  5 |       └─Unnest            |               |       1 |
                    |  6 |         └─Cross Join      |               |       1 |
                    |  7 |           ├─Function Scan | long_sequence |       1 |
                    |  8 |           └─Group By      |               |       1 |
                    |  9 |             └─Table Scan  | arrs          |       1 |
                    ------------------------------------------------------------
                    
                      0 - columns: [o.id, d.v]
                      1 - condition: o.arr = d.__qdb_outer_ref__0_arr
                      4 - columns: [u.v, long_sequence.__qdb_outer_ref__0_arr]
                      5 - expressions: [long_sequence.__qdb_outer_ref__0_arr]
                          columns: [v]
                      7 - count: 1
                      8 - keys: [arr AS __qdb_outer_ref__0_arr]
                          values: []
                    
                    Note
                      - operation 6 builds the input that reports fewer rows when it executes and probes the other
                    """;
            assertQuery(standalone).noLeakCheck().withBatchPlan(batchPlan).assertsPlan(plan);
            assertQuery(crossJoined).noLeakCheck().withBatchPlan(batchPlan).assertsPlan(plan);
            assertQuery("SELECT * FROM arrs o JOIN LATERAL (SELECT * FROM UNNEST(o.arr) u(v)) d ORDER BY o.id, d.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tarr\tw\tv
                            1\t[1.0,2.0]\t[10.0]\t1.0
                            1\t[1.0,2.0]\t[10.0]\t2.0
                            2\t[3.0]\t[30.0,31.0]\t3.0
                            """);
            assertQuery("SELECT o.id, d.* FROM arrs o JOIN LATERAL (SELECT * FROM UNNEST(o.arr, o.w) WITH ORDINALITY u(v, w, n)) d ORDER BY o.id, d.n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tw\tn
                            1\t1.0\t10.0\t1
                            1\t2.0\tnull\t2
                            2\t3.0\t30.0\t1
                            2\tnull\t31.0\t2
                            4\tnull\t40.0\t1
                            """);
            assertQuery("SELECT o.id, d.v FROM arrs o LEFT JOIN LATERAL (SELECT u.v FROM UNNEST(o.arr) u(v)) d ON true ORDER BY o.id, d.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t1.0
                            1\t2.0
                            2\t3.0
                            3\tnull
                            4\tnull
                            """);
            assertQuery("SELECT o.id, d.n, d.s FROM arrs o JOIN LATERAL (SELECT count() n, sum(u.v) s FROM UNNEST(o.arr) u(v)) d ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tn\ts
                            1\t2\t3.0
                            2\t1\t3.0
                            3\t0\tnull
                            4\t0\tnull
                            """);
        });
    }

    @Test
    public void testTwoCorrelatedSubQueriesJoinedInReverseOrder() throws Exception {
        // #7803
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, k2 INT)");
            execute("CREATE TABLE d (id INT, x INT)");
            execute("CREATE TABLE c (id INT, x INT, y INT)");
            execute("INSERT INTO o VALUES (1, 1, 5), (2, 1, 2)");
            execute("INSERT INTO d VALUES (40, 1)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 1, 5)");
            final String expected = """
                    id\tdid\tcid\teid
                    1\t40\t30\t30
                    1\t40\t30\t31
                    2\t40\t30\t30
                    2\t40\t30\t31
                    """;
            for (String lateral : new String[]{"JOIN LATERAL (%s) l", "LEFT JOIN LATERAL (%s) l ON true"}) {
                assertQuery("SELECT o.id, l.did, l.cid, l.eid FROM o " + lateral.formatted("""
                        SELECT d.id did, c.id cid, e.id eid FROM d
                        JOIN (SELECT * FROM c WHERE x = o.k) c ON c.y < o.k2
                        JOIN (SELECT * FROM c WHERE x = o.k) e ON e.x = d.x
                        """) + " ORDER BY 1, 2, 3, 4")
                        .noLeakCheck()
                        .returns(expected);
                assertQuery("SELECT o.id, l.did, l.cid, l.eid FROM o " + lateral.formatted("""
                        SELECT d.id did, c.id cid, e.id eid FROM d
                        JOIN (SELECT * FROM c WHERE x = o.k) e ON e.x = d.x
                        JOIN (SELECT * FROM c WHERE x = o.k) c ON c.y < o.k2
                        """) + " ORDER BY 1, 2, 3, 4")
                        .noLeakCheck()
                        .returns(expected);
            }
            assertQuery("""
                    SELECT o.id, l.did, l.cid, l.eid FROM o JOIN LATERAL (
                        SELECT d.id did, c.id cid, e.id eid FROM d
                        JOIN (SELECT * FROM c WHERE x = o.k) c ON true
                        JOIN (SELECT * FROM c WHERE y = o.k2) e ON e.x = d.x
                    ) l ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tdid\tcid\teid
                            1\t40\t30\t31
                            1\t40\t31\t31
                            """);
        });
    }

    @Test
    public void testTwoInnerJoinedCorrelatedSubQueries() throws Exception {
        // #7803 section 4
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createAKeyOnly("(10, 1)");
            createB("(20, 1, 1), (21, 1, 2)");
            execute("CREATE TABLE c (id INT, k INT, x INT)");
            execute("INSERT INTO c VALUES (30, 1, 1), (31, 1, 2)");
            assertQuery("""
                    SELECT o.id, t.aid, t.bid, t.cid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, q.id bid, r.id cid FROM a
                        JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k
                        JOIN (SELECT id, k FROM c WHERE x = o.x) r ON r.k = q.k
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t20\t30
                            2\t10\t21\t31
                            """);
        });
    }

    /**
     * A domain that copies the joins before a LATERAL would evaluate a condition of theirs that yields another value
     * at each evaluation again, and hold other values than the rows the LATERAL joins: the domain reads those joins
     * through a shared cursor instead. Every row of a JOIN b has k = a.id = b.id, and c holds one row with that k.
     */
    @Test
    public void testUnstablePrefixConditionReadOnceByDomain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (x INT)");
            execute("INSERT INTO o1 VALUES (1)");
            execute("CREATE TABLE a AS (SELECT x::INT id, x::INT k FROM long_sequence(1_000))");
            execute("CREATE TABLE b AS (SELECT x::INT id FROM long_sequence(1_000))");
            execute("CREATE TABLE c AS (SELECT x::INT k, x::INT v FROM long_sequence(1_000))");
            execute("CREATE TABLE e AS (SELECT x::INT id FROM long_sequence(1_000))");
            execute("CREATE TABLE au AS (SELECT x::INT id, x::INT k, ARRAY[x::DOUBLE] arr, ARRAY[x::DOUBLE, x::DOUBLE] arr2 FROM long_sequence(1_000))");
            final String[] queries = {
                    """
                            SELECT count() FROM (
                                SELECT a.k, b.id bid, l2.v FROM a JOIN b ON a.id = b.id AND rnd_boolean()
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= a.k AND c.k <= b.id LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.bid
                            """,
                    """
                            SELECT count() FROM (
                                SELECT a.k, b.id bid, l2.v FROM a LEFT JOIN b ON a.id = b.id AND rnd_boolean()
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= b.id AND c.k <= b.id LIMIT 1) l2 ON true
                            ) l WHERE l.bid IS NOT NULL AND (l.v IS NULL OR l.v != l.bid)
                            """,
                    """
                            SELECT count() FROM o1 JOIN LATERAL (
                                SELECT a.k, b.id bid, l2.v FROM a LEFT JOIN b ON a.id = b.id AND (rnd_boolean() OR o1.x > 1)
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= b.id AND c.k <= b.id LIMIT 1) l2 ON true
                            ) l WHERE l.bid IS NOT NULL AND (l.v IS NULL OR l.v != l.bid)
                            """,
                    """
                            SELECT count() FROM o1 JOIN LATERAL (
                                SELECT d.k, l2.v FROM (SELECT a.k FROM a JOIN b ON a.id = b.id AND (rnd_boolean() OR o1.x > 1)) d
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= d.k AND c.k <= d.k LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.k
                            """,
                    """
                            SELECT count() FROM o1 JOIN LATERAL (
                                SELECT d.k, l2.v FROM (SELECT a.k FROM a JOIN b ON a.id = b.id WHERE rnd_boolean() OR o1.x > 1) d
                                JOIN e ON e.id = d.k
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= d.k AND c.k <= e.id LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.k
                            """,
                    // an UNNEST step nests with the joins before it, whose columns it unnests
                    """
                            SELECT count() FROM (
                                SELECT b.id bid, l2.v FROM au a JOIN b ON a.id = b.id AND rnd_boolean()
                                CROSS JOIN UNNEST(a.arr) u(v)
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= a.k AND c.k <= b.id LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.bid
                            """,
                    """
                            SELECT count() FROM (
                                SELECT b.id bid, l2.v FROM au a JOIN b ON a.id = b.id AND rnd_boolean()
                                CROSS JOIN UNNEST(a.arr2) u(v)
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= u.v::INT AND c.k <= b.id LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.bid
                            """,
                    """
                            SELECT count() FROM (
                                SELECT b.id bid, u.n, l2.v FROM au a JOIN b ON a.id = b.id AND rnd_boolean()
                                CROSS JOIN UNNEST(a.arr, a.arr2) WITH ORDINALITY u(v, w, n)
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= a.k AND c.k <= b.id AND u.n > 0 LIMIT 1) l2 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.bid OR l.n NOT IN (1, 2)
                            """,
                    """
                            SELECT count() FROM (
                                SELECT b.id bid, l2.v, l3.v v3 FROM au a JOIN b ON a.id = b.id AND rnd_boolean()
                                CROSS JOIN UNNEST(a.arr) u(v)
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= a.k AND c.k <= b.id LIMIT 1) l2 ON true
                                LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= u.v::INT AND c.k <= b.id LIMIT 1) l3 ON true
                            ) l WHERE l.v IS NULL OR l.v != l.bid OR l.v3 IS NULL OR l.v3 != l.bid
                            """
            };
            for (String query : queries) {
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("(Shared)")
                        .withBatchPlanContaining("Shared Result #1")
                        .returns("""
                                count
                                0
                                """);
            }
        });
    }

    /**
     * The domain of a LATERAL reads the joins before it through one shared input when a condition of theirs yields
     * another value at each evaluation, and reads the outer columns of both tables from that input under names of
     * their own: a.ts and b.ts, or b.TS in another case, and c.ts1, which the name ts1 the second ts takes would
     * otherwise repeat. Each interval holds exactly one event.
     */
    @Test
    public void testUnstablePrefixJoinNotKeyedAsCrossedDomain() throws Exception {
        // the LATERAL step l2 nests the unstable prefix a LEFT JOIN b into a join that crosses no domain; c keys c.k on
        // a.k and b.id, which must not key b on a.k: the a row with a NULL k matches b and stays out, NULL-extended it
        // would match the c row with a NULL k
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (x INT)");
            execute("INSERT INTO o1 VALUES (2)");
            execute("CREATE TABLE a (id INT, k INT)");
            execute("INSERT INTO a VALUES (1, NULL), (2, 2), (3, 5)");
            execute("CREATE TABLE b (id INT)");
            execute("INSERT INTO b VALUES (1), (2), (3)");
            execute("CREATE TABLE c (k INT, v INT)");
            execute("INSERT INTO c VALUES (NULL, 10), (2, 20), (3, 30)");
            execute("CREATE TABLE d (k INT, w INT)");
            execute("INSERT INTO d VALUES (1, 100), (2, 200), (3, 300)");
            assertQuery("""
                    SELECT l.aid, l.bid, l.v, l.w FROM o1 JOIN LATERAL (
                        SELECT a.id aid, b.id bid, c.v, l2.w FROM a LEFT JOIN b ON a.id = b.id AND (rnd_boolean() OR o1.x > 1)
                        LEFT JOIN LATERAL (SELECT d.w FROM d WHERE d.k >= b.id AND d.k <= b.id LIMIT 1) l2 ON true
                        JOIN c ON c.k = a.k AND c.k = b.id
                    ) l ORDER BY aid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            aid\tbid\tv\tw
                            2\t2\t20\t200
                            """);
        });
    }

    @Test
    public void testUnstablePrefixReadsSameNamedOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE starts (id INT, ts TIMESTAMP)");
            execute("INSERT INTO starts VALUES (1, 1000), (2, 3000)");
            execute("CREATE TABLE ends (id INT, ts TIMESTAMP)");
            execute("INSERT INTO ends VALUES (1, 2000), (2, 4000)");
            execute("CREATE TABLE ends_upper (id INT, TS TIMESTAMP)");
            execute("INSERT INTO ends_upper VALUES (1, 2000), (2, 4000)");
            execute("CREATE TABLE marks (id INT, ts1 TIMESTAMP)");
            execute("INSERT INTO marks VALUES (1, 0), (2, 0)");
            execute("CREATE TABLE events (ts TIMESTAMP, v INT)");
            execute("INSERT INTO events VALUES (1500, 11), (3500, 22)");
            final String expected = """
                    id\tts\tts1\tv
                    1\t1970-01-01T00:00:00.001000Z\t1970-01-01T00:00:00.002000Z\t11
                    2\t1970-01-01T00:00:00.003000Z\t1970-01-01T00:00:00.004000Z\t22
                    """;
            final String[] queries = {
                    """
                            SELECT a.id, a.ts, b.ts, l.v FROM starts a JOIN ends b ON a.id = b.id AND (rnd_boolean() OR b.id > 0)
                            LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.ts LIMIT 1) l ON true
                            ORDER BY a.id
                            """,
                    """
                            SELECT a.id, a.ts, b.ts, l.v FROM starts a JOIN ends b ON a.id = b.id AND b.ts < systimestamp()
                            LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.ts LIMIT 1) l ON true
                            ORDER BY a.id
                            """,
                    """
                            SELECT a.id, a.ts, b.TS ts1, l.v FROM starts a JOIN ends_upper b ON a.id = b.id AND (rnd_boolean() OR b.id > 0)
                            LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.TS LIMIT 1) l ON true
                            ORDER BY a.id
                            """,
                    """
                            SELECT a.id, a.ts, b.ts, l.v FROM starts a JOIN ends b ON a.id = b.id AND (rnd_boolean() OR b.id > 0)
                            JOIN marks c ON c.id = a.id
                            LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.ts AND e.ts > c.ts1 LIMIT 1) l ON true
                            ORDER BY a.id
                            """
            };
            for (String query : queries) {
                assertQuery(query)
                        .noLeakCheck()
                        .withPlanContaining("(Shared)")
                        .withBatchPlanContaining("Shared Result #1")
                        .returns(expected);
            }
            // a second LATERAL reads the same-named columns and a column of the first
            assertQuery("""
                    SELECT a.id, a.ts, b.ts, l.v, l3.v FROM starts a JOIN ends b ON a.id = b.id AND (rnd_boolean() OR b.id > 0)
                    LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.ts LIMIT 1) l ON true
                    LEFT JOIN LATERAL (SELECT e.v FROM events e WHERE e.ts >= a.ts AND e.ts <= b.ts AND e.v = l.v LIMIT 1) l3 ON true
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .withPlanContaining("(Shared)")
                    .withBatchPlanContaining("Shared Result #1")
                    .returns("""
                            id\tts\tts1\tv\tv1
                            1\t1970-01-01T00:00:00.001000Z\t1970-01-01T00:00:00.002000Z\t11\t11
                            2\t1970-01-01T00:00:00.003000Z\t1970-01-01T00:00:00.004000Z\t22\t22
                            """);
        });
    }

    /**
     * A LEFT join whose ON condition reads an outer column null-extends its own columns per outer row, and a nested
     * LATERAL keyed on one of them still pairs each row with its outer value. For x the ON condition matches the b
     * rows up to 300 * x, so l2 finds v = b.id for those rows and nothing for the others.
     */
    @Test
    public void testNestedLateralKeyedOnColumnOfCorrelatedLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (x INT)");
            execute("INSERT INTO o1 VALUES (1), (0), (2)");
            execute("CREATE TABLE a AS (SELECT x::INT id, x::INT k FROM long_sequence(1_000))");
            execute("CREATE TABLE b AS (SELECT x::INT id FROM long_sequence(1_000))");
            execute("CREATE TABLE c AS (SELECT x::INT k, x::INT v FROM long_sequence(1_000))");
            assertQuery("""
                    SELECT o1.x, count(), count(l.v), sum(l.v), count(l.bid) FROM o1 JOIN LATERAL (
                        SELECT a.k, b.id bid, l2.v FROM a LEFT JOIN b ON a.id = b.id AND o1.x > 0 AND b.id <= o1.x * 300
                        LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= b.id AND c.k <= b.id LIMIT 1) l2 ON true
                    ) l GROUP BY o1.x ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tcount\tcount1\tsum\tcount2
                            0\t1000\t0\tnull\t0
                            1\t1000\t300\t45150\t300
                            2\t1000\t600\t180300\t600
                            """);
            assertQuery("""
                    SELECT count() FROM o1 JOIN LATERAL (
                        SELECT a.k, b.id bid, l2.v FROM a LEFT JOIN b ON a.id = b.id AND o1.x > 0
                        LEFT JOIN LATERAL (SELECT c.v FROM c WHERE c.k >= b.id AND c.k <= b.id LIMIT 1) l2 ON true
                    ) l WHERE l.v IS NULL
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1000
                            """);
        });
    }

    @Test
    public void testUnnestReadingOuterColumnBeforeEquatedInput() throws Exception {
        assertMemoryLeak(() -> {
            createOuterArrays();
            final String expected = """
                    id\tv
                    1\t1.0
                    1\t2.0
                    2\t3.0
                    5\t9.0
                    """;
            assertQuery("SELECT o.id, d.v FROM arrs o JOIN LATERAL (SELECT u.v FROM UNNEST(o.arr) u(v) CROSS JOIN arrs t WHERE t.arr = o.arr) d ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, d.v FROM arrs o JOIN LATERAL (
                        SELECT u.v FROM long_sequence(1) CROSS JOIN UNNEST(o.arr) u(v) CROSS JOIN arrs t WHERE t.arr = o.arr
                    ) d ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testUnnestReadingOuterColumnBeforeRightOrFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            createOuterArrays();
            execute("CREATE TABLE t (x DOUBLE)");
            execute("INSERT INTO t VALUES (1.0), (2.0), (3.0), (5.0)");
            final String rightRows = """
                    id\tv\tx
                    1\t1.0\t1.0
                    1\t2.0\t2.0
                    1\tnull\t3.0
                    1\tnull\t5.0
                    2\tnull\t1.0
                    2\tnull\t2.0
                    2\t3.0\t3.0
                    2\tnull\t5.0
                    3\tnull\t1.0
                    3\tnull\t2.0
                    3\tnull\t3.0
                    3\tnull\t5.0
                    4\tnull\t1.0
                    4\tnull\t2.0
                    4\tnull\t3.0
                    4\tnull\t5.0
                    5\tnull\t1.0
                    5\tnull\t2.0
                    5\tnull\t3.0
                    5\tnull\t5.0
                    """;
            assertOverOuterArrays("SELECT u.v, t.x FROM UNNEST(%s) u(v) RIGHT JOIN t ON t.x = u.v", rightRows);
            assertOverOuterArrays("SELECT u.v, t.x FROM long_sequence(1) CROSS JOIN UNNEST(%s) u(v) RIGHT JOIN t ON t.x = u.v", rightRows);
            final String fullRows = rightRows.replace("5\tnull\t1.0\n", "5\t9.0\tnull\n5\tnull\t1.0\n");
            assertOverOuterArrays("SELECT u.v, t.x FROM UNNEST(%s) u(v) FULL JOIN t ON t.x = u.v", fullRows);
            assertOverOuterArrays("SELECT u.v, t.x FROM long_sequence(1) CROSS JOIN UNNEST(%s) u(v) FULL JOIN t ON t.x = u.v", fullRows);
        });
    }

    @Test
    public void testWhereEqualityOnCorrelatedFullOrRightJoinSlave() throws Exception {
        // #7725, #7726
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o2 (id INT, k INT, x INT)");
            execute("CREATE TABLE a2 (id INT, k INT, x INT)");
            execute("CREATE TABLE b2 (id INT, k INT, x INT)");
            execute("INSERT INTO o2 VALUES (1, 5, 1)");
            execute("INSERT INTO a2 VALUES (10, 9, 9), (11, 8, 8)");
            execute("INSERT INTO b2 VALUES (20, 2, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o2 o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a2 a FULL JOIN (SELECT id, k, x FROM b2 WHERE x = o.x) s ON a.k = s.x
                        WHERE s.k < o.k
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\tnull\t20
                            """);
            createOuter("(1, 1), (2, NULL)");
            createA("(10, 1)");
            createB("(20, 5, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a FULL JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\tnull
                            """);
            execute("INSERT INTO b VALUES (21, 1, 1), (22, 7, NULL)");
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid
                        FROM a FULL JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k
                        WHERE a.x = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t21
                            2\tnull\t22
                            """);
        });
    }

    @Test
    public void testWhereEqualityOnFirstTableWithNonEqualityJoinedSubQuery() throws Exception {
        // #7803 section 13
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createAKeyed("(10, 1, 1), (11, 2, 2)");
            createB("(20, 1, 2), (21, 2, 1)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (1), (2)");
            assertQuery("""
                    SELECT o.id, t.aid, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id bid FROM a
                        LEFT JOIN (SELECT id, k FROM b WHERE x != o.x) r ON r.k = a.k
                        WHERE a.x = o.x
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id bid FROM a
                        JOIN (SELECT id, k FROM b WHERE x != o.x) r ON r.k = a.k
                        WHERE a.x = o.x
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\t21
                            """);
            assertQuery("""
                    SELECT o.id, t.ax, t.c FROM o CROSS JOIN LATERAL (
                        SELECT a.id + o.x ax, w.c FROM a
                        CROSS JOIN LATERAL (SELECT count(*) c FROM d WHERE d.k = a.k) w
                        WHERE a.x = o.x
                    ) t ORDER BY 1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tax\tc
                            1\t11\t2
                            2\t13\t1
                            """);
        });
    }

    @Test
    public void testWhereEqualityOnOuterDependentLeftJoinSlave() throws Exception {
        // #7732
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, NULL)");
            createA("(10, 1), (11, 5)");
            createB("(20, 1, 1)");
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a LEFT JOIN b ON a.x = b.k AND b.k = o.x WHERE b.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k WHERE s.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o LEFT JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a LEFT JOIN b ON a.x = b.k AND b.k = o.x WHERE b.k = o.x
                    ) l ON true ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.sid FROM o LEFT JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a LEFT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON a.x = s.k WHERE s.k = o.x
                    ) l ON true ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tsid
                            1\t10\t20
                            2\t10\tnull
                            2\t11\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                        SELECT a.id aid, b.id bid FROM a LEFT JOIN b ON a.x = b.k WHERE b.k = o.x
                    ) l ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            2\t11\tnull
                            """);
        });
    }

    @Test
    public void testWhereEqualityOnTableJoinedAfterCorrelatedSubQuery() throws Exception {
        // #7803 section 14
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            createAKeyOnly("(10, 1), (11, 2)");
            createB("(20, 1, 1), (21, 2, 2)");
            execute("CREATE TABLE d (id INT, k INT, x INT)");
            execute("INSERT INTO d VALUES (40, 1, 1), (41, 2, 1), (42, 2, 2)");
            assertQuery("""
                    SELECT o.id, t.aid, t.rid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid, s.id sid FROM a
                        LEFT JOIN (SELECT id, k FROM b WHERE x = o.x) r ON r.k = a.k
                        LEFT JOIN d s ON s.k = a.k
                        WHERE s.x = o.x
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid\tsid
                            1\t10\t20\t40
                            1\t11\tnull\t41
                            2\t11\t21\t42
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, s.id sid FROM a
                        LEFT JOIN d s ON s.k = a.k
                        WHERE s.x = o.x
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t40
                            1\t11\t41
                            2\t11\t42
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.rid, t.sid FROM o CROSS JOIN LATERAL (
                        SELECT a.id aid, r.id rid, s.id sid FROM a
                        JOIN (SELECT id, k FROM b WHERE x = o.x) r ON r.k = a.k
                        LEFT JOIN d s ON s.k = a.k
                        WHERE s.x = o.x
                    ) t ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\trid\tsid
                            1\t10\t20\t40
                            2\t11\t21\t42
                            """);
        });
    }

    @Test
    public void testWildcardOverFullJoinHidesCarriers() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersTradesRefunds();
            assertQuery("""
                    SELECT * FROM orders o JOIN LATERAL (
                        SELECT * FROM trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k
                    ) l ORDER BY 1, 3, 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tid1\tx\tid11\tk1
                            1\t1\tnull\tnull\t101\t2
                            1\t1\t10\t1\t100\t1
                            2\t2\tnull\tnull\t100\t1
                            2\t2\tnull\tnull\t101\t2
                            2\t2\t10\t1\tnull\tnull
                            """);
        });
    }

    @Test
    public void testWindowAboveOrBelowCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createCorrelationPointTables();
            assertQuery("SELECT o.id, d.x, d.rn FROM o JOIN LATERAL (SELECT x, row_number() OVER (ORDER BY x) rn FROM t WHERE k = o.k) d ORDER BY o.id, d.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx\trn
                            1\t1\t1
                            1\t2\t2
                            1\t7\t3
                            2\t3\t1
                            2\t4\t2
                            2\t8\t3
                            3\t5\t1
                            3\t6\t2
                            """);
            assertQuery("""
                    SELECT o.id, d.x, d.rn FROM o JOIN LATERAL (
                        SELECT x, rn FROM (SELECT x, k, row_number() OVER (ORDER BY x) rn FROM t) d WHERE d.k = o.k
                    ) d ORDER BY o.id, d.x
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx\trn
                            1\t1\t1
                            1\t2\t2
                            1\t7\t7
                            2\t3\t3
                            2\t4\t4
                            2\t8\t8
                            3\t5\t5
                            3\t6\t6
                            """);
        });
    }

    @Test
    public void testWindowAndLatestOnAboveJoinedCorrelatedSubQuery() throws Exception {
        // #7803 section 7
        assertMemoryLeak(() -> {
            createOuter("(1, 1), (2, 2)");
            execute("CREATE TABLE a (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (10, 1, '2024-01-01T00:00:00.000000Z'), (11, 2, '2024-01-01T00:00:01.000000Z')");
            createB("(20, 1, 1), (21, 2, 1), (22, 1, 2), (23, 2, 2)");
            assertQuery("""
                    SELECT o.id, t.bid, t.rn FROM o CROSS JOIN LATERAL (
                        SELECT bid, row_number() OVER (ORDER BY bid) rn FROM (
                            SELECT q.id bid FROM a JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k
                        )
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\trn
                            1\t20\t1
                            1\t21\t2
                            2\t22\t1
                            2\t23\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.bid, t.c FROM o CROSS JOIN LATERAL (
                        SELECT bid, count(*) OVER () c FROM (
                            SELECT q.id bid FROM a JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k
                        )
                    ) t ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid\tc
                            1\t20\t2
                            1\t21\t2
                            2\t22\t2
                            2\t23\t2
                            """);
            assertQuery("""
                    SELECT o.id, t.aid, t.bid FROM o CROSS JOIN LATERAL (
                        SELECT aid, bid FROM (
                            (SELECT a.id aid, a.k ak, q.id bid, a.ts FROM a JOIN (SELECT id, k FROM b WHERE x = o.x) q ON q.k = a.k) TIMESTAMP(ts)
                        ) LATEST ON ts PARTITION BY ak
                    ) t ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\taid\tbid
                            1\t10\t20
                            1\t11\t21
                            2\t10\t22
                            2\t11\t23
                            """);
        });
    }

    @Test
    public void testWindowJoinOverCorrelatedSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalJoinTables();
            final String prevailingSums = """
                    k\tid\tx
                    null\t1\tnull
                    null\t2\t30
                    null\t3\t61
                    null\t4\t61
                    1\t1\t10
                    1\t2\t10
                    1\t3\t33
                    1\t4\t33
                    2\t1\tnull
                    2\t2\t20
                    2\t3\t41
                    2\t4\t41
                    3\t1\tnull
                    3\t2\tnull
                    3\t3\tnull
                    3\t4\tnull
                    """;
            assertOverCorrelatedSlave(
                    "SELECT b.id, sum(c.x) x FROM b WINDOW JOIN (SELECT * FROM c WHERE k = %s) c RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW",
                    prevailingSums
            );
            assertQuery("""
                    SELECT a.k, l.id, l.x FROM a JOIN LATERAL (
                        SELECT b.id, sum(c.x) x FROM b WINDOW JOIN c ON c.k = a.k RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                    ) l ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(prevailingSums);
            assertOverCorrelatedSlave(
                    "SELECT b.id, sum(c.x) x FROM b WINDOW JOIN (SELECT * FROM c WHERE k = %s) c ON (k) RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW",
                    """
                            k\tid\tx
                            null\t1\tnull
                            null\t2\tnull
                            null\t3\tnull
                            null\t4\t61
                            1\t1\t10
                            1\t2\tnull
                            1\t3\t33
                            1\t4\tnull
                            2\t1\tnull
                            2\t2\t20
                            2\t3\tnull
                            2\t4\tnull
                            3\t1\tnull
                            3\t2\tnull
                            3\t3\tnull
                            3\t4\tnull
                            """
            );
            assertOverCorrelatedSlave(
                    "SELECT b.id, sum(c.x) x FROM b WINDOW JOIN (SELECT * FROM c WHERE k = %s) c RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    """
                            k\tid\tx
                            null\t1\tnull
                            null\t2\t30
                            null\t3\t31
                            null\t4\t31
                            1\t1\t10
                            1\t2\tnull
                            1\t3\t23
                            1\t4\t23
                            2\t1\tnull
                            2\t2\t20
                            2\t3\t21
                            2\t4\t21
                            3\t1\tnull
                            3\t2\tnull
                            3\t3\tnull
                            3\t4\tnull
                            """
            );
        });
    }

    @Test
    public void testJoinNestingSkipsSourceReadTarget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("CREATE TABLE c (id INT)");
            execute("CREATE TABLE d (v INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("INSERT INTO b VALUES (1, 10), (1, 5), (2, 100), (3, 1)");
            execute("INSERT INTO c VALUES (1), (2)");
            execute("INSERT INTO d VALUES (10), (20), (50)");

            final String sql = """
                    SELECT a.id, gb.x, s.cnt
                    FROM a
                    CROSS JOIN (SELECT id, sum(x) AS x FROM b GROUP BY id) gb
                    INNER JOIN c ON gb.id = c.id
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM d WHERE d.v > gb.x) s
                    ORDER BY a.id, gb.x
                    """;
            final String expected = """
                    id\tx\tcnt
                    1\t15\t2
                    1\t100\t0
                    2\t15\t2
                    2\t100\t0
                    """;

            final boolean wasParallel = sqlExecutionContext.isParallelGroupByEnabled();
            try {
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                    assertQuery(sql)
                            .noLeakCheck()
                            .returns(expected);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(wasParallel);
            }
        });
    }

    @Test
    public void testLateralDomainPrefixUsesExecutionOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, y INT)");
            execute("CREATE TABLE c (aid INT, bid INT)");
            execute("CREATE TABLE d (v INT)");
            execute("INSERT INTO a VALUES (1, 10), (2, 20), (3, 30), (4, 200)");
            execute("INSERT INTO b VALUES (10, 5), (20, 100), (30, 1)");
            execute("INSERT INTO c VALUES (1, 10), (2, 20), (1, 20), (4, 10)");
            execute("INSERT INTO d VALUES (10), (20), (50), (150)");

            assertQuery("""
                    SELECT a.id aid, b.id bid, s.cnt
                    FROM a
                    CROSS JOIN b
                    INNER JOIN c ON c.aid = a.id AND c.bid = b.id
                    CROSS JOIN LATERAL (SELECT count() AS cnt FROM d WHERE d.v > a.x + b.y) s
                    ORDER BY aid, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid\tcnt
                            1\t10\t3
                            1\t20\t1
                            2\t20\t1
                            4\t10\t0
                            """);

            assertQuery("""
                    SELECT a.id aid, b.id bid, s.v
                    FROM a
                    CROSS JOIN b
                    INNER JOIN c ON c.aid = a.id AND c.bid = b.id
                    LEFT JOIN LATERAL (SELECT d.v FROM d WHERE d.v > a.x + b.y) s ON true
                    ORDER BY aid, bid, s.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid\tv
                            1\t10\t20
                            1\t10\t50
                            1\t10\t150
                            1\t20\t150
                            2\t20\t150
                            4\t10\tnull
                            """);
        });
    }

    @Test
    public void testScalarLateralTypedNullConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3), (4)");
            execute("CREATE TABLE i (k INT, v INT)");
            execute("INSERT INTO i VALUES (1, 10), (1, 20), (2, 30)");

            assertQuery("""
                    SELECT o.k, l.c, l.n
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT count() c, NULL::INT n FROM i WHERE i.k = o.k
                    ) l ON true
                    ORDER BY o.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc\tn
                            1\t2\tnull
                            2\t1\tnull
                            3\t0\tnull
                            4\t0\tnull
                            """);

            assertQuery("""
                    SELECT o.k, l.c, l.ni, l.ns, l.nt, l.tag
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT count() c, NULL::INT ni, NULL::STRING ns, NULL::TIMESTAMP nt, 7 tag
                        FROM i
                        WHERE i.k = o.k
                    ) l ON true
                    ORDER BY o.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc\tni\tns\tnt\ttag
                            1\t2\tnull\t\t\t7
                            2\t1\tnull\t\t\t7
                            3\t0\tnull\t\t\t7
                            4\t0\tnull\t\t\t7
                            """);

            assertQuery("""
                    SELECT o.k, l.c, l.n
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT count() c, NULL::INT n FROM i WHERE i.k = o.k
                    ) l
                    ORDER BY o.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc\tn
                            1\t2\tnull
                            2\t1\tnull
                            3\t0\tnull
                            4\t0\tnull
                            """);
        });
    }

    private static void collectCarrierProjects(LogicalPlan plan, ObjList<ProjectPlan> carriers) {
        if (plan instanceof ProjectPlan project) {
            for (int i = 0; i < project.getExpressions().size(); i++) {
                if (project.getExpressions().getQuick(i) instanceof FunctionExpression function && function.getName().equals("case")) {
                    carriers.add(project);
                    break;
                }
            }
        }
        for (int i = 0; i < plan.inputCount(); i++) {
            collectCarrierProjects(plan.inputAt(i), carriers);
        }
    }

    private static String withOuterValues(String body, int k, int k2) {
        return body.replace("o.k2", Integer.toString(k2)).replace("o.k", Integer.toString(k));
    }

    @Test
    public void testGuardedSymbolInLeftLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                    (1, 1, 'outer_a', '2024-01-01T00:00:01.000000Z'),
                    (2, 2, 'outer_b', '2024-01-01T00:00:02.000000Z'),
                    (3, 3, 'outer_c', '2024-01-01T00:00:03.000000Z'),
                    (4, 4, NULL, '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE i (k INT, s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO i VALUES
                    (1, 'alpha', 10, '2024-01-01T00:00:01.000000Z'),
                    (1, 'beta', 20, '2024-01-01T00:00:02.000000Z'),
                    (1, 'alpha', 30, '2024-01-01T00:00:03.000000Z'),
                    (2, 'beta', 40, '2024-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE j (s SYMBOL, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO j VALUES
                    ('alpha', 100, '2024-01-01T00:00:01.000000Z'),
                    ('beta', 200, '2024-01-01T00:00:02.000000Z'),
                    ('outer_a', 300, '2024-01-01T00:00:01.000000Z')
                    """);
            execute("CREATE TABLE r (id INT, tag INT)");
            execute("INSERT INTO r VALUES (1, 10), (5, 50)");

            final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
            try {
                for (boolean paranoia : new boolean[]{false, true}) {
                    ParanoiaState.PLAN_PARANOIA_MODE = paranoia;

                    // 1. Scalar aggregate first/last/mode + outer SYMBOL + ON predicate + LIMIT 1
                    final String baseSql = """
                            SELECT o.id, lat.g
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            """;
                    final String baseOracle = """
                            SELECT o.id, lat.g
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s::VARCHAR) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            """;

                    // Bare SELECT: verify getSymbolTable() and newSymbolTable() work on guarded SYMBOL
                    try (RecordCursorFactory factory = select(baseSql)) {
                        Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(1));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final SymbolTable st = cursor.getSymbolTable(1);
                            Assert.assertNotNull(st);
                            final SymbolTable cloned = cursor.newSymbolTable(1);
                            Assert.assertNotNull(cloned);
                            final Record rec = cursor.getRecord();
                            int rows = 0;
                            while (cursor.hasNext()) {
                                final int symKey = rec.getInt(1);
                                final CharSequence symVal = rec.getSymA(1);
                                if (symVal == null) {
                                    Assert.assertEquals(SymbolTable.VALUE_IS_NULL, symKey);
                                } else {
                                    Assert.assertEquals(symVal.toString(), st.valueOf(symKey).toString());
                                    Assert.assertEquals(symVal.toString(), cloned.valueOf(symKey).toString());
                                }
                                rows++;
                            }
                            Assert.assertEquals(4, rows);
                        }
                    }

                    // ORDER BY guarded SYMBOL
                    assertSqlCursors(
                            baseOracle + " ORDER BY lat.g, o.id",
                            "SELECT id, g::VARCHAR g FROM (" + baseSql + " ORDER BY lat.g, o.id)"
                    );
                    assertQuery(baseSql + " ORDER BY lat.g, o.id")
                            .noLeakCheck()
                            .returns("""
                                    id\tg
                                    3\t
                                    4\t
                                    1\talpha
                                    2\tbeta
                                    """);

                    // GROUP BY guarded SYMBOL
                    assertQuery("""
                            SELECT lat.g, count() n
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            GROUP BY lat.g
                            ORDER BY lat.g
                            """)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    g\tn
                                    \t2
                                    alpha\t1
                                    beta\t1
                                    """);

                    // DISTINCT guarded SYMBOL
                    assertQuery("""
                            SELECT DISTINCT lat.g
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT last(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            ORDER BY lat.g
                            """)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    g
                                    
                                    alpha
                                    beta
                                    """);

                    // mode(i.s) + JOIN on guarded SYMBOL
                    assertQuery("""
                            SELECT o.id, lat.g, j.w
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT mode(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            JOIN j ON j.s = lat.g
                            ORDER BY o.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg\tw
                                    1\talpha\t100
                                    2\tbeta\t200
                                    """);

                    // Keyed WINDOW JOIN over guarded SYMBOL
                    assertQuery("""
                            SELECT m.id, m.g, sum(j.w) sw
                            FROM (
                                SELECT o.id, o.ts, lat.g
                                FROM o
                                LEFT JOIN LATERAL (
                                    SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                                ) lat ON lat.c > 0
                            ) m
                            WINDOW JOIN j ON m.g = j.s
                            RANGE BETWEEN 10 SECONDS PRECEDING AND 10 SECONDS FOLLOWING
                            ORDER BY m.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg\tsw
                                    1\talpha\t100
                                    2\tbeta\t200
                                    3\t\tnull
                                    4\t\tnull
                                    """);

                    // WHERE lat.g = 'alpha', WHERE lat.g IS NOT NULL (unselected!), SELECT lat.g = 'alpha', IN
                    assertQuery("""
                            SELECT o.id, lat.g
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            WHERE lat.g = 'alpha'
                            ORDER BY o.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg
                                    1\talpha
                                    """);

                    assertQuery("""
                            SELECT o.id
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            WHERE lat.g IS NOT NULL
                            ORDER BY o.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id
                                    1
                                    2
                                    """);

                    assertQuery("""
                            SELECT o.id, lat.g = 'alpha' is_a
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            ORDER BY o.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tis_a
                                    1\ttrue
                                    2\tfalse
                                    3\tfalse
                                    4\tfalse
                                    """);

                    assertQuery("""
                            SELECT o.id, lat.g
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            WHERE lat.g IN ('alpha', 'beta')
                            ORDER BY o.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg
                                    1\talpha
                                    2\tbeta
                                    """);

                    // LIMIT 1 with outer SYMBOL + lifted ::SYMBOL + later RIGHT JOIN / FULL JOIN
                    assertQuery("""
                            SELECT o.id, lat.g, lat.lifted, r.tag
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT o.s g, ('p_' || o.id)::SYMBOL lifted
                                FROM i
                                WHERE i.k = o.k
                                ORDER BY i.v DESC
                                LIMIT 1
                            ) lat ON true
                            RIGHT JOIN r ON r.id = o.id
                            ORDER BY r.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg\tlifted\ttag
                                    1\touter_a\tp_1\t10
                                    null\t\t\t50
                                    """);

                    assertQuery("""
                            SELECT o.id, lat.g, r.tag
                            FROM o
                            LEFT JOIN LATERAL (
                                SELECT first(i.s) g, count() c FROM i WHERE i.k = o.k
                            ) lat ON lat.c > 0
                            FULL JOIN r ON r.id = o.id
                            ORDER BY o.id, r.id
                            """)
                            .noLeakCheck()
                            .returns("""
                                    id\tg\ttag
                                    null\t\t50
                                    1\talpha\t10
                                    2\tbeta\tnull
                                    3\t\tnull
                                    4\t\tnull
                                    """);

                    // FULL JOIN inside lateral referencing outer SYMBOL (OuterJoinCarriers.split)
                    final String fullCarrierSql = """
                            SELECT o.id, lat.ov, count() n
                            FROM o
                            CROSS JOIN LATERAL (
                                SELECT o.s ov
                                FROM i FULL JOIN j ON i.s = j.s AND j.s = o.s
                            ) lat
                            GROUP BY o.id, lat.ov
                            ORDER BY o.id
                            """;
                    final String fullCarrierOracle = """
                            SELECT o.id, lat.ov, count() n
                            FROM o
                            CROSS JOIN LATERAL (
                                SELECT o.s::VARCHAR ov
                                FROM i FULL JOIN j ON i.s = j.s AND j.s = o.s::VARCHAR
                            ) lat
                            GROUP BY o.id, lat.ov
                            ORDER BY o.id
                            """;
                    assertSqlCursors(fullCarrierOracle, "SELECT id, ov::VARCHAR ov, n FROM (" + fullCarrierSql + ")");
                    assertQuery(fullCarrierSql)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    id\tov\tn
                                    1\touter_a\t7
                                    2\touter_b\t7
                                    3\touter_c\t7
                                    4\t\t7
                                    """);
                }
            } finally {
                ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
            }
        });
    }

    /**
     * An ASOF or LT join in a body searches the rows of its right side that an outer column picks, as if the body
     * joined a sub-query that filters them by the value.
     */
    @Test
    public void testTemporalJoinKeyedByOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, m INT)");
            execute("CREATE TABLE q (ts TIMESTAMP, a INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (ts TIMESTAMP, c INT, w INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, 1, 100), (2, 2, 200), (3, 1, 0), (4, NULL, 0)");
            execute("""
                    INSERT INTO q VALUES
                    ('2024-01-01T01:00:00.000000Z', 1, 5),
                    ('2024-01-01T02:00:00.000000Z', 2, 15),
                    ('2024-01-01T05:00:00.000000Z', 1, 35),
                    ('2024-01-01T06:00:00.000000Z', NULL, 45)
                    """);
            execute("""
                    INSERT INTO p VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 100),
                    ('2024-01-01T02:00:00.000000Z', 2, 200),
                    ('2024-01-01T04:30:00.000000Z', 1, 300),
                    ('2024-01-01T05:30:00.000000Z', NULL, 400)
                    """);
            assertQuery("SELECT o.id, l.v, l.w FROM o JOIN LATERAL (SELECT q.v, p.w FROM q ASOF JOIN p ON p.c = o.k) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("AsOf Join Fast")
                    .withBatchPlanContaining("Asof Join Frame Lookup")
                    .expectSize()
                    .returns("""
                            id\tv\tw
                            1\t5\t100
                            1\t15\t100
                            1\t35\t300
                            1\t45\t300
                            2\t5\tnull
                            2\t15\t200
                            2\t35\t200
                            2\t45\t200
                            3\t5\t100
                            3\t15\t100
                            3\t35\t300
                            3\t45\t300
                            4\t5\tnull
                            4\t15\tnull
                            4\t35\tnull
                            4\t45\t400
                            """);
            final String[][] outers = {{"1", "1", "100"}, {"2", "2", "200"}, {"3", "1", "0"}, {"4", "NULL", "0"}};
            // the join, its ON clause, and the filter over p that stands for the conjuncts on outer columns
            final String[][] cases = {
                    {"LT", "o.k = p.c", "c = {k}", ""},
                    {"ASOF", "p.c = q.a AND p.c = o.k", "c = {k}", " ON p.c = q.a"},
                    {"LT", "p.w = o.m AND p.c = o.k", "w = {m} AND c = {k}", ""},
                    {"ASOF", "p.c = o.k TOLERANCE 1h", "c = {k}", " TOLERANCE 1h"},
            };
            for (String[] c : cases) {
                final StringBuilder reference = new StringBuilder();
                for (String[] outer : outers) {
                    reference.append(reference.isEmpty() ? "" : " UNION ALL ").append("SELECT ").append(outer[0]).append(" id, v, w FROM (SELECT q.v, p.w FROM q ")
                            .append(c[0]).append(" JOIN (SELECT * FROM p WHERE ").append(c[2].replace("{k}", outer[1] + "::INT").replace("{m}", outer[2]))
                            .append(") p").append(c[3]).append(')');
                }
                assertSqlCursors(
                        "(" + reference + ") ORDER BY 1, 2",
                        "SELECT o.id, l.v, l.w FROM o JOIN LATERAL (SELECT q.v, p.w FROM q " + c[0] + " JOIN p ON " + c[1] + ") l ORDER BY 1, 2"
                );
            }
            // no other condition on an outer column picks the rows of p as a key does
            final String body = "SELECT o.id FROM o JOIN LATERAL (SELECT q.v, p.w FROM q ASOF JOIN p ON ";
            assertException(body + "p.c = o.k AND p.w > o.m) l", body.length() + 18, "unsupported ASOF join expression [expr='p.w > o.m']");
            assertException(body + "q.a = o.k) l", body.length() + 4, "unsupported ASOF join expression [expr='q.a = o.k']");
        });
    }

    /**
     * An outer key of another type than the right-hand column it picks, one that a LEFT join before the LATERAL
     * null-extends, and a LEFT JOIN LATERAL whose body yields no rows for some outer rows.
     */
    @Test
    public void testTemporalJoinKeyedByOuterColumnAcrossTypesAndOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE q (ts TIMESTAMP, a INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (ts TIMESTAMP, c INT, w INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ps (ts TIMESTAMP, c SYMBOL, w INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO q VALUES
                    ('2024-01-01T01:00:00.000000Z', 1, 5),
                    ('2024-01-01T02:00:00.000000Z', 2, 15),
                    ('2024-01-01T05:00:00.000000Z', 1, 35),
                    ('2024-01-01T06:00:00.000000Z', NULL, 45)
                    """);
            execute("""
                    INSERT INTO p VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 100),
                    ('2024-01-01T02:00:00.000000Z', 2, 200),
                    ('2024-01-01T04:30:00.000000Z', 1, 300),
                    ('2024-01-01T05:30:00.000000Z', NULL, 400)
                    """);
            execute("""
                    INSERT INTO ps VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 100),
                    ('2024-01-01T02:00:00.000000Z', 'b', 200),
                    ('2024-01-01T04:30:00.000000Z', 'a', 300),
                    ('2024-01-01T05:30:00.000000Z', NULL, 400)
                    """);
            // 4_294_967_297 is 1 in its low 32 bits, and no INT key equals it
            execute("CREATE TABLE ol (id INT, k LONG, m INT)");
            execute("INSERT INTO ol VALUES (1, 1, 100), (2, 2, 200), (3, 4_294_967_297, 0), (4, NULL, 0), (5, 3, 0)");
            execute("CREATE TABLE ov (id INT, k VARCHAR, m INT)");
            execute("INSERT INTO ov VALUES (1, 'a', 100), (2, 'b', 200), (3, 'zz', 0), (4, NULL, 0), (5, '', 0)");
            // per key, the ASOF rows of q: key 1 or 'a' finds 100, 100, 300, 300; key 2 or 'b' finds null, 200,
            // 200, 200; NULL finds the NULL row of p, null, null, null, 400; any other key finds nothing
            final String asofRows = """
                    id\tv\tw
                    1\t5\t100
                    1\t15\t100
                    1\t35\t300
                    1\t45\t300
                    2\t5\tnull
                    2\t15\t200
                    2\t35\t200
                    2\t45\t200
                    3\t5\tnull
                    3\t15\tnull
                    3\t35\tnull
                    3\t45\tnull
                    4\t5\tnull
                    4\t15\tnull
                    4\t35\tnull
                    4\t45\t400
                    5\t5\tnull
                    5\t15\tnull
                    5\t35\tnull
                    5\t45\tnull
                    """;
            // LT skips the row of p at the time of q: key 2 finds null at 02:00
            final String ltRows = asofRows.replace("2\t15\t200", "2\t15\tnull");
            for (String outer : new String[]{"ol", "ov"}) {
                final String right = outer.equals("ol") ? "p" : "ps";
                for (String join : new String[]{"ASOF", "LT"}) {
                    assertQuery("SELECT o.id, l.v, l.w FROM " + outer + " o JOIN LATERAL (SELECT q.v, p.w FROM q " + join + " JOIN " + right + " p ON p.c = o.k) l ORDER BY 1, 2")
                            .noLeakCheck()
                            .expectSize()
                            .returns(join.equals("ASOF") ? asofRows : ltRows);
                }
            }

            // a filter on p.w drops every row of some outer rows, which the LEFT JOIN LATERAL keeps null-extended
            assertQuery("SELECT o.id, l.v, l.w FROM ol o LEFT JOIN LATERAL (SELECT q.v, p.w FROM q ASOF JOIN p ON p.c = o.k WHERE p.w > o.m) l ON true ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            id\tv\tw
                            1\t35\t300
                            1\t45\t300
                            2\tnull\tnull
                            3\tnull\tnull
                            4\t45\t400
                            5\tnull\tnull
                            """);
            assertQuery("SELECT o.id, l.v, l.w FROM ov o LEFT JOIN LATERAL (SELECT q.v, p.w FROM q LT JOIN ps p ON p.c = o.k WHERE p.w >= o.m) l ON true ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            id\tv\tw
                            1\t5\t100
                            1\t15\t100
                            1\t35\t300
                            1\t45\t300
                            2\t35\t200
                            2\t45\t200
                            3\tnull\tnull
                            4\t45\t400
                            5\tnull\tnull
                            """);

            // r null-extends ids 3 to 5, whose NULL key finds the NULL row of p as a NULL outer key does
            execute("CREATE TABLE r (id INT, k INT)");
            execute("INSERT INTO r VALUES (1, 1), (2, 2)");
            final String nullExtendedRows = """
                    id\tv\tw
                    1\t5\t100
                    1\t15\t100
                    1\t35\t300
                    1\t45\t300
                    2\t5\tnull
                    2\t15\t200
                    2\t35\t200
                    2\t45\t200
                    3\t5\tnull
                    3\t15\tnull
                    3\t35\tnull
                    3\t45\t400
                    4\t5\tnull
                    4\t15\tnull
                    4\t35\tnull
                    4\t45\t400
                    5\t5\tnull
                    5\t15\tnull
                    5\t35\tnull
                    5\t45\t400
                    """;
            assertQuery("SELECT o.id, l.v, l.w FROM ol o LEFT JOIN r ON r.id = o.id JOIN LATERAL (SELECT q.v, p.w FROM q ASOF JOIN p ON p.c = r.k) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns(nullExtendedRows);
            assertQuery("SELECT o.id, l.v, l.w FROM ol o LEFT JOIN r ON r.id = o.id LEFT JOIN LATERAL (SELECT q.v, p.w FROM q ASOF JOIN p ON p.c = r.k) l ON true ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns(nullExtendedRows);
            final StringBuilder ltReference = new StringBuilder();
            final String[] nullExtendedKeys = {"1", "2", "NULL", "NULL", "NULL"};
            for (int i = 0; i < nullExtendedKeys.length; i++) {
                ltReference.append(i == 0 ? "" : " UNION ALL ").append("SELECT ").append(i + 1)
                        .append(" id, v, w FROM (SELECT q.v, p.w FROM q LT JOIN (SELECT * FROM p WHERE c = ")
                        .append(nullExtendedKeys[i]).append("::INT) p)");
            }
            assertSqlCursors(
                    "(" + ltReference + ") ORDER BY 1, 2",
                    "SELECT o.id, l.v, l.w FROM ol o LEFT JOIN r ON r.id = o.id JOIN LATERAL (SELECT q.v, p.w FROM q LT JOIN p ON p.c = r.k) l ORDER BY 1, 2"
            );
        });
    }

    private void assertBodyPerOuterRow(String body, int scanCount) throws Exception {
        assertBodyPerOuterRow(body, scanCount, scanCount);
    }

    /**
     * Asserts that a LATERAL body over the tables of {@link #createOuterOfAllKinds()}, which returns the columns
     * {@code id} and {@code w}, yields the rows of the body run once per outer row with the outer values substituted,
     * and that the plan reads the outer table {@code innerScanCount} times for a JOIN LATERAL and {@code leftScanCount}
     * times for a LEFT JOIN LATERAL.
     */
    private void assertBodyPerOuterRow(String body, int innerScanCount, int leftScanCount) throws Exception {
        final String[][] outerRows = {
                {"1", "1::INT", "10::INT", "'a'::SYMBOL", "ARRAY[1.0]"},
                {"2", "2::INT", "20::INT", "'b'::SYMBOL", "NULL::DOUBLE[]"},
                {"3", "3::INT", "55::INT", "NULL::SYMBOL", "ARRAY[3.0, 4.0]"},
                {"4", "1::INT", "100::INT", "'c'::SYMBOL", "ARRAY[]::DOUBLE[]"},
                {"5", "NULL::INT", "1::INT", "'a'::SYMBOL", "ARRAY[5.0]"},
                {"6", "1::INT", "NULL::INT", "'b'::SYMBOL", "NULL::DOUBLE[]"},
                {"7", "9::INT", "3::INT", "'a'::SYMBOL", "ARRAY[7.0]"},
        };
        final String order = body.contains("o.arr") ? " ORDER BY 1, 2" : " ORDER BY 1, 2, 3";
        for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
            final StringBuilder reference = new StringBuilder("SELECT * FROM (");
            for (String[] row : outerRows) {
                reference.append(reference.length() > 15 ? " UNION ALL " : "")
                        .append("SELECT r.oid, l.id, l.w FROM (SELECT ").append(row[0]).append(" oid FROM long_sequence(1)) r ").append(join).append(" (")
                        .append(body.replace("o.k", row[1]).replace("o.m", row[2]).replace("o.s", row[3]).replace("o.arr", row[4]))
                        .append(") l ON true");
            }
            final String sql = "SELECT o.id oid, l.id, l.w FROM o " + join + " LATERAL (" + body + ") l ON true" + order;
            assertSqlCursors(reference.append(')').append(order).toString(), sql);
            final String plan = getPlanSink(sql).getSink().toString();
            final String scanRegex = isBatchEngine() ? "Table Scan table: o\\b" : "scan on: o\\b";
            Assert.assertEquals(sql + "\n" + plan, join.equals("JOIN") ? innerScanCount : leftScanCount, plan.split(scanRegex, -1).length - 1);
        }
    }

    private void assertCarrierWidths(SqlCompilerImpl compiler, String sql, String rows, int fullCount, boolean hasWrapper, boolean hasOutputs, boolean isFullFat) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final ObjList<ProjectPlan> carriers = new ObjList<>();
            final LogicalPlan root = compiler.getPlanForTesting();
            collectCarrierProjects(root, carriers);
            Assert.assertEquals(sql, fullCount, carriers.size());
            final ProjectPlan last = carriers.getQuick(0);
            final int width = hasOutputs ? fullCount + 2 : 1;
            Assert.assertEquals(sql, width, last.getOutput().getColumnCount());
            Assert.assertEquals(-1, last.getOutput().getTimestampIndex());
            LogicalPlan parent = root;
            while (!(parent instanceof JoinPlan)) {
                Assert.assertEquals(1, parent.inputCount());
                parent = parent.inputAt(0);
            }
            final int expectedParentWidth = isBatchEngine()
                    ? (sql.startsWith("SELECT COUNT(*)") ? 0 : width)
                    : width + 1;
            Assert.assertEquals(sql, expectedParentWidth, parent.getOutput().getColumnCount());
            if (hasWrapper) {
                Assert.assertEquals(sql, width, parent.inputAt(1).getOutput().getColumnCount());
            }
            if (fullCount == 2) {
                // The first split keeps c's later join key, its combined carrier and the next marker.
                Assert.assertEquals(sql, hasOutputs ? 4 : 3, carriers.getQuick(1).getOutput().getColumnCount());
                // Batch logical pruning drops unused join columns on the second FULL JOIN input when hasOutputs is false.
                Assert.assertEquals(sql, hasOutputs ? 6 : (isBatchEngine() ? 3 : 5), last.getChild().getOutput().getColumnCount());
            }
            if (isFullFat) {
                final TextPlanSink plan = new TextPlanSink();
                plan.of(factory, sqlExecutionContext);
                TestUtils.assertContains(plan.getSink(), "Hash Join");
                TestUtils.assertContains(plan.getSink(), isBatchEngine() ? "Hash Full Join" : "Hash Full Outer Join");
                Assert.assertFalse(plan.getSink().toString().contains("Hash Join Light"));
            }
            assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
        }
    }

    private void assertFullOutput(SqlCompiler compiler, String sql, String rows) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(rows);
        }
    }

    private void assertFullJoinCarrier(String type, String value1, String value2) throws Exception {
        execute("CREATE TABLE o (id INT, v " + type + ")");
        execute("CREATE TABLE a (id INT, v " + type + ")");
        execute("CREATE TABLE b (id INT, v " + type + ")");
        execute("INSERT INTO o VALUES (1, " + value1 + "), (2, " + value2 + ")");
        execute("INSERT INTO a VALUES (10, " + value1 + ")");
        execute("INSERT INTO b VALUES (20, " + value1 + "), (21, " + value2 + ")");
        assertQuery("""
                SELECT o.id, l.aid, l.bid FROM o JOIN LATERAL (
                    SELECT a.id aid, b.id bid FROM a FULL JOIN b ON a.v = b.v AND b.v = o.v
                ) l ORDER BY 1, 2, 3
                """)
                .noLeakCheck()
                .expectSize()
                .returns(FULL_JOIN_CARRIER_ROWS);
        execute("DROP TABLE o");
        execute("DROP TABLE a");
        execute("DROP TABLE b");
    }

    private void assertLimitBelowCorrelation(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .returns(expected);
    }

    private void assertNullOuterValueFindsDomainRow(String type, String value1, String value2) throws Exception {
        execute("CREATE TABLE o (id INT, x INT)");
        execute("INSERT INTO o VALUES (1, 1), (2, 2)");
        execute("CREATE TABLE c (v " + type + ", x INT)");
        execute("INSERT INTO c VALUES (" + value1 + ", 1)");
        execute("CREATE TABLE d (id INT, v " + type + ")");
        execute("INSERT INTO d VALUES (1, " + value1 + "), (2, " + value2 + ")");
        assertQuery("""
                SELECT o.id, t.did FROM o LEFT JOIN c ON c.x = o.x CROSS JOIN LATERAL (
                    SELECT d.id did FROM d WHERE d.v != c.v
                ) t ORDER BY 1, 2
                """)
                .noLeakCheck()
                .expectSize()
                .returns("""
                        id\tdid
                        1\t2
                        2\t1
                        2\t2
                        """);
        execute("DROP TABLE o");
        execute("DROP TABLE c");
        execute("DROP TABLE d");
    }

    private void assertOverCorrelatedHorizonSlave(String body, String expected) throws Exception {
        assertQuery("SELECT o.id, d.* FROM o JOIN LATERAL (" + body.formatted("o.k") + ") d ORDER BY 1, 2")
                .noLeakCheck()
                .returns(expected);
        assertQuery("""
                SELECT * FROM (
                    SELECT 1 id, * FROM (%s)
                    UNION ALL SELECT 2, * FROM (%s)
                    UNION ALL SELECT 3, * FROM (%s)
                    UNION ALL SELECT 4, * FROM (%s)
                    UNION ALL SELECT 5, * FROM (%s)
                ) ORDER BY 1, 2
                """.formatted(body.formatted("1"), body.formatted("2"), body.formatted("3"), body.formatted("10"), body.formatted("NULL")))
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void assertOverCorrelatedSlave(String body, String expected) throws Exception {
        assertQuery("SELECT a.k, l.id, l.x FROM a JOIN LATERAL (" + body.formatted("a.k") + ") l ORDER BY 1, 2")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
        assertQuery("SELECT a.k, l.id, l.x FROM a LEFT JOIN LATERAL (" + body.formatted("a.k") + ") l ON true ORDER BY 1, 2")
                .noLeakCheck()
                .returns(expected);
    }

    private void assertOverCorrelatedSlaveAndPerKeyUnion(String body, String expected) throws Exception {
        assertOverCorrelatedSlave(body, expected);
        assertQuery("""
                SELECT * FROM (
                    SELECT 1 k, id, x FROM (%s)
                    UNION ALL SELECT 2, id, x FROM (%s)
                    UNION ALL SELECT 3, id, x FROM (%s)
                    UNION ALL SELECT NULL::INT, id, x FROM (%s)
                ) ORDER BY 1, 2
                """.formatted(body.formatted("1"), body.formatted("2"), body.formatted("3"), body.formatted("NULL")))
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void assertOverOuterArrays(String body, String expected) throws Exception {
        assertQuery("SELECT o.id, d.v, d.x FROM arrs o JOIN LATERAL (" + body.formatted("o.arr") + ") d ORDER BY 1, 3, 2")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
        assertQuery("""
                SELECT * FROM (
                    SELECT 1 id, v, x FROM (%s)
                    UNION ALL SELECT 2, v, x FROM (%s)
                    UNION ALL SELECT 3, v, x FROM (%s)
                    UNION ALL SELECT 4, v, x FROM (%s)
                    UNION ALL SELECT 5, v, x FROM (%s)
                ) ORDER BY 1, 3, 2
                """.formatted(body.formatted("ARRAY[1.0, 2.0]"), body.formatted("ARRAY[3.0]"), body.formatted("ARRAY[]::DOUBLE[]"),
                body.formatted("NULL::DOUBLE[]"), body.formatted("ARRAY[9.0]")))
                .noLeakCheck()
                .returns(expected);
    }

    /**
     * Asserts that the LATERAL body returns, for the rows {@code (1, 1, 5), (2, 1, 2), (3, 2, 5), (4, 2, 1)} of
     * {@code o (id, k, k2)}, the rows of the body run once per outer row with the outer values substituted.
     */
    private void assertPerOuterRow(String body) throws Exception {
        final String order = body.contains("s3id") ? "1, 2, 3, 4, 5" : "1, 2, 3, 4";
        printSql("""
                SELECT * FROM (
                    SELECT 1 id, l.* FROM (%s) l
                    UNION ALL SELECT 2, l.* FROM (%s) l
                    UNION ALL SELECT 3, l.* FROM (%s) l
                    UNION ALL SELECT 4, l.* FROM (%s) l
                ) ORDER BY %s
                """.formatted(withOuterValues(body, 1, 5), withOuterValues(body, 1, 2), withOuterValues(body, 2, 5),
                withOuterValues(body, 2, 1), order));
        final String expected = sink.toString();
        assertQuery("SELECT o.id, l.* FROM o JOIN LATERAL (" + body + ") l ORDER BY " + order)
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    private void assertQueryReturns(SqlCompiler compiler, String sql, String expected) throws Exception {
        assertQueryReturns(compiler, sql, expected, false, true);
    }

    private void assertQueryReturns(SqlCompiler compiler, String sql, String expected, boolean isSizeKnown, boolean supportsRandomAccess) throws Exception {
        assertQuery(sql)
                .withCompiler(compiler)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .expectSize(isSizeKnown)
                .supportsRandomAccess(supportsRandomAccess)
                .returns(expected);
    }

    private void assertRowsOf(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertFactoryRows(RecordCursorFactory factory, String expected) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            sink.clear();
            println(factory.getMetadata(), cursor, sink);
            TestUtils.assertEquals(expected, sink);
            cursor.toTop();
            sink.clear();
            println(factory.getMetadata(), cursor, sink);
            TestUtils.assertEquals(expected, sink);
        }
    }

    /**
     * Asserts that the LATERAL query over {@code o_sp (k, lo)}, whose body reads o_sp.k as {K} and o_sp.lo as {LO},
     * returns {@code expected}, as the body run once per outer row of {@code outerRows}, with that row's values as
     * constants, does.
     */
    private void assertSplicePerOuterRow(String body, String join, String on, String expected, String... outerRows) throws Exception {
        final StringBuilder perOuterRow = new StringBuilder("SELECT * FROM (");
        for (int i = 0; i < outerRows.length; i++) {
            final String row = outerRows[i];
            final int comma = row.indexOf(',');
            final String k = row.substring(1, comma).trim();
            final String lo = row.substring(comma + 1, row.length() - 1).trim();
            perOuterRow.append(i > 0 ? " UNION ALL SELECT " : "SELECT ").append(k).append(i > 0 ? "" : " k")
                    .append(", a.x, s.y FROM ").append(body.replace("{K}", k).replace("{LO}", lo));
        }
        perOuterRow.append(") ORDER BY 1, 2, 3");
        assertQuery(perOuterRow.toString()).noLeakCheck().sizeMayVary().returns(expected);
        assertQuery("SELECT o_sp.k, lat.x, lat.y FROM o_sp " + join + " (SELECT a.x, s.y FROM "
                + body.replace("{K}", "o_sp.k").replace("{LO}", "o_sp.lo") + ") lat" + on + " ORDER BY 1, 2, 3")
                .noLeakCheck()
                .sizeMayVary()
                .returns(expected);
    }

    private void createA(String rows) throws Exception {
        execute("CREATE TABLE a (id INT, x INT)");
        execute("INSERT INTO a VALUES " + rows);
    }

    private void createAKeyOnly(String rows) throws Exception {
        execute("CREATE TABLE a (id INT, k INT)");
        execute("INSERT INTO a VALUES " + rows);
    }

    private void createAKeyed(String rows) throws Exception {
        execute("CREATE TABLE a (id INT, k INT, x INT)");
        execute("INSERT INTO a VALUES " + rows);
    }

    private void createB(String rows) throws Exception {
        execute("CREATE TABLE b (id INT, k INT, x INT)");
        execute("INSERT INTO b VALUES " + rows);
    }

    private void createCommaGroupTables() throws Exception {
        execute("CREATE TABLE a (k INT)");
        execute("CREATE TABLE b (k INT)");
        execute("CREATE TABLE c (k INT)");
        execute("INSERT INTO a VALUES (7)");
        execute("INSERT INTO b VALUES (1)");
        execute("INSERT INTO c VALUES (1), (2)");
    }

    private void createCorrelationPointTables() throws Exception {
        execute("CREATE TABLE t (x INT, k INT)");
        execute("INSERT INTO t VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 3), (6, 3), (7, 1), (8, 2)");
        execute("CREATE TABLE o (id INT, k INT)");
        execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3), (4, 10)");
        execute("CREATE TABLE e (x INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO e VALUES
                (1, 1, 'a', '2024-01-01T00:00:00.000000Z'),
                (2, 1, 'b', '2024-01-01T01:00:00.000000Z'),
                (3, 2, 'a', '2024-01-01T02:00:00.000000Z'),
                (4, 2, 'b', '2024-01-01T03:00:00.000000Z'),
                (5, 3, 'a', '2024-01-01T04:00:00.000000Z'),
                (6, 3, 'b', '2024-01-01T05:00:00.000000Z'),
                (7, 1, 'a', '2024-01-01T06:00:00.000000Z'),
                (8, 2, 'b', '2024-01-01T07:00:00.000000Z')
                """);
        execute("CREATE TABLE q (s SYMBOL, k INT, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO q VALUES
                ('a', 1, 10.0, '2024-01-01T00:30:00.000000Z'),
                ('b', 2, 20.0, '2024-01-01T01:30:00.000000Z'),
                ('a', 3, 30.0, '2024-01-01T03:30:00.000000Z'),
                ('b', 1, 40.0, '2024-01-01T05:30:00.000000Z')
                """);
    }

    private void createOrdersTradesRefunds() throws Exception {
        execute("CREATE TABLE orders (id INT, k INT)");
        execute("CREATE TABLE trades (id INT, x INT)");
        execute("CREATE TABLE refunds (id INT, k INT)");
        execute("CREATE TABLE xs (k INT, v INT)");
        execute("INSERT INTO orders VALUES (1, 1), (2, 2)");
        execute("INSERT INTO trades VALUES (10, 1)");
        execute("INSERT INTO refunds VALUES (100, 1), (101, 2)");
        execute("INSERT INTO xs VALUES (1, 100)");
    }

    private void createOuter(String rows) throws Exception {
        execute("CREATE TABLE o (id INT, x INT)");
        execute("INSERT INTO o VALUES " + rows);
    }

    private void createOuterArrays() throws Exception {
        execute("CREATE TABLE arrs (id INT, arr DOUBLE[])");
        execute("""
                INSERT INTO arrs VALUES
                (1, ARRAY[1.0, 2.0]),
                (2, ARRAY[3.0]),
                (3, ARRAY[]::DOUBLE[]),
                (4, NULL),
                (5, ARRAY[9.0])
                """);
    }

    private void createOuterKeyed(String rows) throws Exception {
        execute("CREATE TABLE o (id INT, k INT, x INT)");
        execute("INSERT INTO o VALUES " + rows);
    }

    private void createOuterOfAllKinds() throws Exception {
        execute("CREATE TABLE o (id INT, k INT, m INT, s SYMBOL, arr DOUBLE[])");
        execute("""
                INSERT INTO o VALUES
                (1, 1, 10, 'a', ARRAY[1.0]), (2, 2, 20, 'b', NULL), (3, 3, 55, NULL, ARRAY[3.0, 4.0]), (4, 1, 100, 'c', ARRAY[]),
                (5, NULL, 1, 'a', ARRAY[5.0]), (6, 1, NULL, 'b', NULL), (7, 9, 3, 'a', ARRAY[7.0])
                """);
        execute("CREATE TABLE a (id INT, k INT, v INT)");
        execute("INSERT INTO a VALUES (1, 1, 100), (2, 2, 200), (3, 1, 11), (4, 3, 40), (5, NULL, 6), (6, 1, NULL), (7, 1, 5), (8, 2, 20), (9, 3, 56)");
        execute("CREATE TABLE b (id INT, k INT, v INT)");
        execute("INSERT INTO b VALUES (51, 1, 15), (52, 2, 25), (53, 3, 35), (54, 1, 45), (55, NULL, 4), (58, 2, NULL), (60, 7, 1)");
    }

    private void createTemporalJoinTables() throws Exception {
        execute("CREATE TABLE a (k INT)");
        execute("INSERT INTO a VALUES (1), (2), (3), (null)");
        execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO b VALUES
                (1, 1, '2024-01-01T00:00:10.000000Z'),
                (2, 2, '2024-01-01T00:00:30.000000Z'),
                (3, 1, '2024-01-01T00:00:50.000000Z'),
                (4, null, '2024-01-01T00:00:50.000000Z')
                """);
        execute("CREATE TABLE c (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("""
                INSERT INTO c VALUES
                (1, 10, '2024-01-01T00:00:00.000000Z'),
                (2, 20, '2024-01-01T00:00:20.000000Z'),
                (null, 30, '2024-01-01T00:00:25.000000Z'),
                (1, 11, '2024-01-01T00:00:40.000000Z'),
                (2, 21, '2024-01-01T00:00:45.000000Z'),
                (1, 12, '2024-01-01T00:00:50.000000Z'),
                (null, 31, '2024-01-01T00:00:50.000000Z')
                """);
    }
}
