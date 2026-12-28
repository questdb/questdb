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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.GroupByCallSweep;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeSet;

public class LateralNonNullEmptyAggregateTest extends AbstractCairoTest {
    private static final String AGGREGATES = "isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h";
    private static final String EXPECTED = """
            k\to\ti\th
            1\tfalse\tfalse\t155.94336875296912
            2\ttrue\ttrue\t0.0
            3\ttrue\ttrue\t0.0
            """;

    @Test
    public void testArrayScalarArithmeticKeepsItsValueOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE arr_a (k INT, arr DOUBLE[])");
            execute("INSERT INTO arr_a VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[3.0])");
            execute("CREATE TABLE arr_b (k INT, v DOUBLE)");
            execute("INSERT INTO arr_b VALUES (1, 10.0)");
            final String lateral = """
                    SELECT a.k, l.x, l.y FROM arr_a a, LATERAL (
                        SELECT max(v) + a.arr x, a.arr * min(v) y FROM arr_b b WHERE b.k = a.k
                    ) l ORDER BY a.k
                    """;
            assertQuery(lateral)
                    .noLeakCheck()
                    .returns("""
                            k\tx\ty
                            1\t[11.0,12.0]\t[10.0,20.0]
                            2\t[null]\t[null]
                            """);
            assertSqlCursors(
                    """
                            SELECT 1 k, * FROM (SELECT max(v) + ARRAY[1.0, 2.0] x, ARRAY[1.0, 2.0] * min(v) y FROM arr_b WHERE k = 1)
                            UNION ALL
                            SELECT 2 k, * FROM (SELECT max(v) + ARRAY[3.0] x, ARRAY[3.0] * min(v) y FROM arr_b WHERE k = 2)
                            """,
                    lateral
            );
        });
    }

    @Test
    public void testCountNextToMarkedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.c, l.o FROM a, LATERAL (SELECT count() c, isOrdered(v) o FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .withPlanContaining("functions: [a.k,coalesce(l.c,0L),case([l.__qdb_row_marker__0,l.o,true])]")
                    .withBatchPlanContaining("columns: [a.k, coalesce(l.c, 0) AS c, case(l.__qdb_row_marker__0, l.o, true) AS o]")
                    .returns("""
                            k\tc\to
                            1\t2\tfalse
                            2\t0\ttrue
                            3\t1\ttrue
                            """);
        });
    }

    @Test
    public void testCountAndSumCarryNoRowMarker() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.c, l.s FROM a, LATERAL (SELECT count() c, sum(v) s FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .withPlanContaining("functions: [a.k,coalesce(l.c,0L),l.s]")
                    .withBatchPlanContaining("columns: [a.k, coalesce(l.c, 0) AS c, l.s]")
                    .returns("""
                            k\tc\ts
                            1\t2\t8
                            2\t0\tnull
                            3\t1\t7
                            """);
        });
    }

    @Test
    public void testCrossLateralRestoresEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.o, l.i, l.h FROM a, LATERAL (SELECT " + AGGREGATES + " FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns(EXPECTED);
            assertQuery("SELECT a.k, l.o, l.i, l.h FROM a CROSS JOIN LATERAL (SELECT " + AGGREGATES + " FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns(EXPECTED);
        });
    }

    @Test
    public void testNoNullSentinelColumnsInLateralCompensation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE la (id INT, v INT)");
            execute("INSERT INTO la VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE lc (id INT, s SHORT, b BYTE)");
            execute("INSERT INTO lc VALUES (1, 5::short, 3::byte)");

            assertQuery("""
                    SELECT la.id, l.rs, l.rb
                    FROM la
                    LEFT JOIN LATERAL (
                        SELECT la.v + lc.s AS rs, la.v + lc.b AS rb
                        FROM lc
                        WHERE lc.id = la.id
                    ) l ON true
                    ORDER BY la.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\trs\trb
                            1\t105\t103
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT la.id, l.rs, l.rb
                    FROM la
                    CROSS JOIN LATERAL (
                        SELECT la.v + first(lc.s) AS rs, la.v + first(lc.b) AS rb
                        FROM lc
                        WHERE lc.id = la.id
                    ) l
                    ORDER BY la.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\trs\trb
                            1\t105\t103
                            2\t200\t200
                            """);
        });
    }

    @Test
    public void testBareNoNullSentinelAggregatesInLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, outer_flag BOOLEAN, outer_b BYTE)");
            execute("INSERT INTO t VALUES (1, true, 7::byte), (2, false, 9::byte), (3, true, 11::byte)");
            execute("CREATE TABLE c (id INT, flag BOOLEAN, b BYTE, s SHORT, ch CHAR, price INT)");
            execute("""
                    INSERT INTO c VALUES
                        (1, false, 3::byte, 10::short, 'a', 50),
                        (1, true, 5::byte, 20::short, 'z', 150),
                        (3, true, 8::byte, 30::short, 'm', 200)
                    """);

            final String expected = """
                    id\tf_flag\tl_flag\tbo\tba\tf_b\tl_b\tf_s\tl_s\tf_ch\tl_ch
                    1\tfalse\ttrue\ttrue\tfalse\t3\t5\t10\t20\ta\tz
                    2\tfalse\tfalse\tfalse\tfalse\t0\t0\t0\t0\t\t
                    3\ttrue\ttrue\ttrue\ttrue\t8\t8\t30\t30\tm\tm
                    """;

            final String body = """
                    (
                        SELECT
                            first(c.flag) AS f_flag,
                            last(c.flag) AS l_flag,
                            bool_or(c.price > 100) AS bo,
                            bool_and(c.price > 100) AS ba,
                            first(c.b) AS f_b,
                            last(c.b) AS l_b,
                            first(c.s) AS f_s,
                            last(c.s) AS l_s,
                            first(c.ch) AS f_ch,
                            last(c.ch) AS l_ch
                        FROM c
                        WHERE c.id = t.id
                    ) l
                    """;

            final String crossSql = "SELECT t.id, l.f_flag, l.l_flag, l.bo, l.ba, l.f_b, l.l_b, l.f_s, l.l_s, l.f_ch, l.l_ch "
                    + "FROM t CROSS JOIN LATERAL " + body + " ORDER BY t.id";
            final String leftSql = "SELECT t.id, l.f_flag, l.l_flag, l.bo, l.ba, l.f_b, l.l_b, l.f_s, l.l_s, l.f_ch, l.l_ch "
                    + "FROM t LEFT JOIN LATERAL " + body + " ON true ORDER BY t.id";
            final String referenceSql = """
                    SELECT 1 id, first(flag) f_flag, last(flag) l_flag, bool_or(price > 100) bo, bool_and(price > 100) ba,
                           first(b) f_b, last(b) l_b, first(s) f_s, last(s) l_s, first(ch) f_ch, last(ch) l_ch
                    FROM c WHERE id = 1
                    UNION ALL
                    SELECT 2 id, first(flag) f_flag, last(flag) l_flag, bool_or(price > 100) bo, bool_and(price > 100) ba,
                           first(b) f_b, last(b) l_b, first(s) f_s, last(s) l_s, first(ch) f_ch, last(ch) l_ch
                    FROM c WHERE id = 2
                    UNION ALL
                    SELECT 3 id, first(flag) f_flag, last(flag) l_flag, bool_or(price > 100) bo, bool_and(price > 100) ba,
                           first(b) f_b, last(b) l_b, first(s) f_s, last(s) l_s, first(ch) f_ch, last(ch) l_ch
                    FROM c WHERE id = 3
                    """;

            assertQuery(crossSql).noLeakCheck().returns(expected);
            assertQuery(leftSql).noLeakCheck().returns(expected);
            assertSqlCursors(referenceSql, crossSql);
            assertSqlCursors(referenceSql, leftSql);

            // Wrapped scalar projection over bare no-NULL-sentinel aggregates.
            assertQuery("""
                    SELECT t.id, l.f_flag, l.l_b
                    FROM t
                    CROSS JOIN LATERAL (
                        SELECT f_flag, l_b
                        FROM (
                            SELECT last(c.flag) AS f_flag, last(c.b) AS l_b
                            FROM c
                            WHERE c.id = t.id
                        )
                    ) l
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tf_flag\tl_b
                            1\ttrue\t5
                            2\tfalse\t0
                            3\ttrue\t8
                            """);

            // Outer no-NULL-sentinel columns projected alongside bare no-NULL-sentinel aggregates must keep outer values.
            assertQuery("""
                    SELECT t.id, l.of_val, l.ob_val, l.f_flag, l.bo
                    FROM t
                    CROSS JOIN LATERAL (
                        SELECT t.outer_flag AS of_val, t.outer_b AS ob_val, last(c.flag) AS f_flag, bool_or(c.price > 100) AS bo
                        FROM c
                        WHERE c.id = t.id
                    ) l
                    ORDER BY t.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tof_val\tob_val\tf_flag\tbo
                            1\ttrue\t7\ttrue\ttrue
                            2\tfalse\t9\tfalse\tfalse
                            3\ttrue\t11\ttrue\ttrue
                            """);
        });
    }

    @Test
    public void testDirectAggregatesAgreeWithLateral() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertSqlCursors(
                    """
                            SELECT 1 k, * FROM (SELECT isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h FROM b WHERE k = 1)
                            UNION ALL
                            SELECT 2 k, * FROM (SELECT isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h FROM b WHERE k = 2)
                            UNION ALL
                            SELECT 3 k, * FROM (SELECT isOrdered(v) o, isOrdered(ip) i, haversine_dist_deg(lat, lon, ts) h FROM b WHERE k = 3)
                            """,
                    "SELECT a.k, l.o, l.i, l.h FROM a, LATERAL (SELECT " + AGGREGATES + " FROM b WHERE b.k = a.k) l ORDER BY a.k"
            );
        });
    }

    @Test
    public void testDrivenScalarRestoresEachEmptyValue() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{"CROSS", "LEFT"}) {
                assertQuery("SELECT a.k, l.s, l.n, l.h, l.o, l.t FROM a " + join + " JOIN LATERAL ("
                        + "SELECT x.s, y.n, y.h, y.o, y.t FROM (SELECT sum(v) s FROM b WHERE b.k = a.k) x "
                        + "CROSS JOIN (SELECT count() n, haversine_dist_deg(lat, lon, ts) h, isOrdered(v) o, sum(v) t FROM b WHERE b.k = a.k) y"
                        + ") l ORDER BY a.k")
                        .noLeakCheck()
                        .expectSize(join.equals("CROSS"))
                        .returns("""
                                k\ts\tn\th\to\tt
                                1\t8\t2\t155.94336875296912\tfalse\t8
                                2\tnull\t0\t0.0\ttrue\tnull
                                3\t7\t1\t0.0\ttrue\t7
                                """);
                assertQuery("SELECT a.k, l.s, l.h FROM a " + join + " JOIN LATERAL ("
                        + "SELECT x.s, y.h FROM (SELECT sum(v) s FROM b WHERE b.k = a.k) x "
                        + "CROSS JOIN (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) y"
                        + ") l ORDER BY a.k")
                        .noLeakCheck()
                        .expectSize(join.equals("CROSS"))
                        .returns("""
                                k\ts\th
                                1\t8\t155.94336875296912
                                2\tnull\t0.0
                                3\t7\t0.0
                                """);
            }
        });
    }

    @Test
    public void testEveryNonNullEmptyAggregateRestoresItsValueOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO czw_prices SELECT " + GroupByCallSweep.PRICES_VALUES + ", timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(3)");
            execute("CREATE TABLE czw_none (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (3), (9), (NULL)");
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(
                    engine.getFunctionFactoryCache(),
                    "p.",
                    factory -> factory.isGroupBy() && factory.getEmptyGroupValue() != FunctionFactory.EmptyGroupValue.NULL,
                    calls,
                    functionNames
            );
            final String[] joins = {"LEFT JOIN LATERAL # ON true", ", LATERAL #", "CROSS JOIN LATERAL #", "JOIN LATERAL #"};
            for (String table : new String[]{"czw_prices", "czw_none"}) {
                final TreeSet<String> comparedFunctionNames = new TreeSet<>();
                for (String call : calls) {
                    final String body = "(SELECT " + call + " a FROM " + table + " p WHERE p.i = ";
                    final String reference = "SELECT NULL::INT k, a FROM " + body + "NULL) UNION ALL SELECT 1 k, a FROM " + body + "1) UNION ALL SELECT 3 k, a FROM "
                            + body + "3) UNION ALL SELECT 9 k, a FROM " + body + "9)";
                    try (RecordCursorFactory ignored = select(reference)) {
                        comparedFunctionNames.add(call.substring(0, call.indexOf('(')));
                    } catch (SqlException e) {
                        // the aggregate rejects these arguments, e.g. a precision out of range
                        continue;
                    }
                    for (String join : joins) {
                        final String lateral = "SELECT o.k, l.a FROM o " + join.replace("#", body + "o.k) l") + " ORDER BY o.k";
                        try {
                            assertSqlCursors(reference, lateral);
                        } catch (AssertionError e) {
                            throw new AssertionError(lateral, e);
                        }
                    }
                }
                Assert.assertEquals(functionNames, comparedFunctionNames);
            }
        });
    }

    @Test
    public void testExpressionsOverAggregatesRestoreEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.n, l.h1, l.c, l.e FROM a, LATERAL (
                        SELECT NOT isOrdered(v) n, haversine_dist_deg(lat, lon, ts) + 1 h1, count() c, isOrdered(v) AND count() = 0 e
                        FROM b WHERE b.k = a.k
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tn\th1\tc\te
                            1\ttrue\t156.94336875296912\t2\tfalse
                            2\tfalse\t1.0\t0\ttrue
                            3\tfalse\t1.0\t1\tfalse
                            """);
        });
    }

    @Test
    public void testHaversineAntipodalStepKeepsItsDistance() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("CREATE TABLE b (k INT, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO b VALUES (1, 12.0, 0.0, 1_000_000), (1, -12.0, 180.0, 2_000_000)");
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .withPlanContaining("functions: [a.k,coalesce(l.h,0.0)]")
                    .withBatchPlanContaining("columns: [a.k, coalesce(l.h, 0.0) AS h]")
                    .returns("""
                            k\th
                            1\t20015.36325617409
                            2\t0.0
                            """);
        });
    }

    @Test
    public void testHaversineRestoresZeroAsACountDoes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String allRows = """
                    k\th
                    1\t155.94336875296912
                    2\t0.0
                    3\t0.0
                    """;
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .withPlanContaining("functions: [a.k,coalesce(l.h,0.0)]")
                    .withBatchPlanContaining("columns: [a.k, coalesce(l.h, 0.0) AS h]")
                    .returns(allRows);
            assertQuery("""
                    SELECT a.k, l.h, l.x FROM a LEFT JOIN LATERAL (
                        SELECT s.h, y.x FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) s
                        CROSS JOIN long_sequence(1) y
                    ) l ON true ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\th\tx
                            1\t155.94336875296912\t1
                            2\t0.0\t1
                            3\t0.0\t1
                            """);
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT h FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) WHERE h > 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\th
                            1\t155.94336875296912
                            """);
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT h FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) WHERE h >= 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns(allRows);
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT h FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) WHERE NOT h < 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns(allRows);
        });
    }

    @Test
    public void testHavingReadsOuterColumnOverAlias() throws Exception {
        // a bare name reads the outer column in HAVING as it does in WHERE, whatever alias the select list gives it
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE o (k INT, x LONG)");
            execute("INSERT INTO o VALUES (1, 0), (2, 5), (3, 5)");
            final String expected = """
                    k\tx
                    2\t0
                    3\t1
                    """;
            for (String name : new String[]{"x", "o.x"}) {
                assertQuery("SELECT o.k, l.x FROM o, LATERAL (SELECT count() x FROM b WHERE b.k = o.k HAVING " + name + " > 1) l ORDER BY o.k")
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
            assertQuery("SELECT o.k, l.x FROM o, LATERAL (SELECT count() x FROM b WHERE b.k = o.k HAVING count() > 1) l ORDER BY o.k")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t2
                            """);
            // a column of the inner table hides the outer one, and one that is not grouped leaves the name to the alias
            assertQuery("SELECT o.k, l.k k2 FROM o, LATERAL (SELECT count() k FROM b WHERE b.k = o.k HAVING k > 1) l ORDER BY o.k")
                    .noLeakCheck()
                    .returns("""
                            k\tk2
                            1\t2
                            """);
            assertQuery("SELECT o.k FROM o, LATERAL (SELECT count_distinct(v) c FROM b HAVING k = 1) l")
                    .noLeakCheck()
                    .fails(69, "column must appear in GROUP BY clause or aggregate function");
            // a key and the expression that repeats it may qualify the outer column differently
            assertQuery("SELECT o.k, l.s, l.v FROM o, LATERAL (SELECT x + v s, count() v FROM b WHERE b.k = o.k GROUP BY o.x + v HAVING x + v > 3) l ORDER BY o.k, l.s")
                    .noLeakCheck()
                    .returns("""
                            k\ts\tv
                            1\t5\t1
                            3\t12\t1
                            """);
            // also when the select list gives the outer column's name, or the inner one's, to a column
            execute("CREATE TABLE p AS (SELECT CASE WHEN x < 3 THEN 1 ELSE 5 END v FROM long_sequence(3))");
            for (String name : new String[]{"v", "s"}) {
                for (String having : new String[]{"x + v > 1", "o.x + v > 1", "NOT (x + v = 1)", "CASE x + v WHEN 1 THEN false ELSE true END"}) {
                    assertQuery("SELECT l." + name + " s FROM o, LATERAL (SELECT o.x, sum(v) " + name + " FROM p GROUP BY o.x + v HAVING " + having + ") l WHERE o.k = 1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("s\n5\n");
                }
            }
        });
    }

    @Test
    public void testHavingReadsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.c FROM a, LATERAL (SELECT count() c FROM b WHERE b.k = a.k HAVING count() = 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            2\t0
                            """);
            assertQuery("SELECT a.k, l.c FROM a, LATERAL (SELECT count() c FROM b WHERE b.k = a.k HAVING c < 2) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            2\t0
                            3\t1
                            """);
            assertQuery("SELECT a.k, l.c FROM a, LATERAL (SELECT count() c FROM b WHERE b.k = a.k HAVING count() > 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t2
                            3\t1
                            """);
            assertQuery("SELECT a.k, l.o FROM a, LATERAL (SELECT isOrdered(v) o FROM b WHERE b.k = a.k HAVING isOrdered(v)) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\to
                            2\ttrue
                            3\ttrue
                            """);
            assertQuery("SELECT a.k, l.s FROM a, LATERAL (SELECT sum(v) s FROM b WHERE b.k = a.k HAVING count() > a.k - 2) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts
                            1\t8
                            """);
            assertQuery("SELECT a.k, l.c, l.s FROM a LEFT JOIN LATERAL (SELECT count() c, sum(v) s FROM b WHERE b.k = a.k HAVING sum(v) IS NULL) l ON true ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc\ts
                            1\tnull\tnull
                            2\t0\tnull
                            3\tnull\tnull
                            """);
            assertSqlCursors(
                    "SELECT a.k, l.c, l.m FROM a, LATERAL (SELECT * FROM (SELECT count() c, max(v) m FROM b WHERE b.k = a.k) WHERE m IS NULL OR c > 1) l ORDER BY a.k",
                    "SELECT a.k, l.c, l.m FROM a, LATERAL (SELECT count() c, max(v) m FROM b WHERE b.k = a.k HAVING max(v) IS NULL OR count() > 1) l ORDER BY a.k"
            );
            // keyed groups keep no row for an outer row without matches
            assertQuery("SELECT a.k, l.v, l.c FROM a, LATERAL (SELECT v, count() c FROM b WHERE b.k = a.k GROUP BY v HAVING count() = 1) l ORDER BY a.k, l.v")
                    .noLeakCheck()
                    .returns("""
                            k\tv\tc
                            1\t3\t1
                            1\t5\t1
                            3\t7\t1
                            """);
            // only HAVING reads the outer row, so the aggregate counts all of b for each of them
            assertQuery("SELECT a.k, l.c FROM a, LATERAL (SELECT count() c FROM b HAVING count() > a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t3
                            2\t3
                            """);
            assertSqlCursors(
                    "SELECT a.k, l.c FROM a, LATERAL (SELECT * FROM (SELECT count() c FROM (SELECT * FROM (SELECT count() c FROM b WHERE b.k = a.k) WHERE c = 0)) WHERE c = 1) l ORDER BY a.k",
                    "SELECT a.k, l.c FROM a, LATERAL (SELECT count() c FROM (SELECT count() c FROM b WHERE b.k = a.k HAVING count() = 0) HAVING count() = 1) l ORDER BY a.k"
            );
        });
    }

    @Test
    public void testInnerLateralOnReadsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.o, l.h FROM a JOIN LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l ON l.o = (a.k > 0) ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\to\th
                            2\ttrue\t0.0
                            3\ttrue\t0.0
                            """);
        });
    }

    @Test
    public void testLeftLateralOnReadsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.o, l.h FROM a LEFT JOIN LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l ON l.o = (a.k > 0) ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\to\th
                            1\tfalse\tnull
                            2\ttrue\t0.0
                            3\ttrue\t0.0
                            """);
        });
    }

    @Test
    public void testLeftLateralRestoresEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.o, l.i, l.h FROM a LEFT JOIN LATERAL (SELECT " + AGGREGATES + " FROM b WHERE b.k = a.k) l ON true ORDER BY a.k")
                    .noLeakCheck()
                    .returns(EXPECTED);
        });
    }

    @Test
    public void testLimitGuardsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.o, l.h FROM a, LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k LIMIT 1) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\to\th
                            1\tfalse\t155.94336875296912
                            2\ttrue\t0.0
                            3\ttrue\t0.0
                            """);
            assertQuery("SELECT a.k, l.o, l.h FROM a, LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k LIMIT 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns("k\to\th\n");
            assertQuery("SELECT a.k, l.o, l.h FROM a LEFT JOIN LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k LIMIT 0) l ON true ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\to\th
                            1\tfalse\tnull
                            2\tfalse\tnull
                            3\tfalse\tnull
                            """);
        });
    }

    @Test
    public void testNestedJoinInputRestoresEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.o, l.h, l.x FROM a LEFT JOIN LATERAL (
                        SELECT s.o, s.h, y.x FROM (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) s
                        CROSS JOIN long_sequence(1) y
                    ) l ON true ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\to\th\tx
                            1\tfalse\t155.94336875296912\t1
                            2\ttrue\t0.0\t1
                            3\ttrue\t0.0\t1
                            """);
            assertQuery("""
                    SELECT a.k, l.o, l.c, l.x FROM a LEFT JOIN LATERAL (
                        SELECT s.o, s.c, y.x FROM (SELECT isOrdered(v) o, count() c FROM b WHERE b.k = a.k) s
                        CROSS JOIN long_sequence(1) y
                    ) l ON true ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\to\tc\tx
                            1\tfalse\t2\t1
                            2\ttrue\t0\t1
                            3\ttrue\t1\t1
                            """);
        });
    }

    @Test
    public void testNullOnEmptyAggregatesNextToMarkedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.s, l.o, l.w, l.z, l.s1 FROM a, LATERAL (
                        SELECT sum(v) s, isOrdered(v) o, CASE WHEN isOrdered(v) THEN sum(v) ELSE -1 END w, coalesce(sum(v), 0) z, sum(v) + 1 s1
                        FROM b WHERE b.k = a.k
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\ts\to\tw\tz\ts1
                            1\t8\tfalse\t-1\t8\t9
                            2\tnull\ttrue\tnull\t0\tnull
                            3\t7\ttrue\t7\t7\t8
                            """);
        });
    }

    @Test
    public void testNullPropagatingCallsReadTheJoinNullOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE np_a (k INT)");
            execute("INSERT INTO np_a VALUES (1), (2)");
            execute("CREATE TABLE np_b (k INT, v DOUBLE, d DECIMAL(10,2), i INT)");
            execute("INSERT INTO np_b VALUES (1, 4.0, 2.50m, 7), (1, 2.0, 1.25m, 3)");
            assertQuery("""
                    SELECT a.k, l.n, l.s, l.r FROM np_a a, LATERAL (
                        SELECT -max(v) n, max(d) - min(d) s, max(i) % min(i) r FROM np_b b WHERE b.k = a.k
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .withPlanNotContaining("__qdb_count_carrier__")
                    .withBatchPlanContaining("columns: [a.k, l.n, l.s, l.r]")
                    .withBatchPlanNotContaining("__qdb_count_carrier__", "__qdb_row_marker__")
                    .returns("""
                            k\tn\ts\tr
                            1\t-4.0\t1.25\t1
                            2\tnull\t\tnull
                            """);
        });
    }

    @Test
    public void testOnAcceptingZeroKeepsZeroCountRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (k INT)");
            execute("INSERT INTO u VALUES (1), (2), (3), (NULL)");
            execute("CREATE TABLE w (k INT)");
            execute("INSERT INTO w VALUES (1), (2), (2)");
            execute("CREATE TABLE we (k INT)");
            final String allCounts = """
                    k\tc
                    null\t0
                    1\t1
                    2\t2
                    3\t0
                    """;
            final String zeroCounts = """
                    k\tc
                    null\t0
                    3\t0
                    """;
            final String zeroCountsLeft = """
                    k\tc
                    null\t0
                    1\tnull
                    2\tnull
                    3\t0
                    """;
            final String emptyCounts = """
                    k\tc
                    null\t0
                    1\t0
                    2\t0
                    3\t0
                    """;
            final String[][] cases = {
                    {"x.c >= 0", allCounts, allCounts},
                    {"x.c = 0", zeroCounts, zeroCountsLeft},
                    {"x.c < 1", zeroCounts, zeroCountsLeft},
                    {"x.c NOT BETWEEN 1 AND 3", zeroCounts, zeroCountsLeft},
                    {"x.c < $1", zeroCounts, zeroCountsLeft}
            };
            bindVariableService.setLong(0, 1);
            for (String[] c : cases) {
                final String counted = "(SELECT count(*) c FROM w WHERE w.k = u.k) x";
                assertQuery("SELECT u.k, x.c FROM u JOIN LATERAL " + counted + " ON " + c[0] + " ORDER BY u.k").noLeakCheck().returns(c[1]);
                assertQuery("SELECT u.k, x.c FROM u CROSS JOIN LATERAL " + counted + " WHERE " + c[0] + " ORDER BY u.k").noLeakCheck().returns(c[1]);
                assertQuery("SELECT u.k, x.c FROM u, LATERAL " + counted + " WHERE " + c[0] + " ORDER BY u.k").noLeakCheck().returns(c[1]);
                assertQuery("SELECT u.k, x.c FROM u LEFT JOIN LATERAL " + counted + " ON " + c[0] + " ORDER BY u.k").noLeakCheck().returns(c[2]);
                final String countedEmpty = "(SELECT count(*) c FROM we WHERE we.k = u.k) x";
                assertQuery("SELECT u.k, x.c FROM u JOIN LATERAL " + countedEmpty + " ON " + c[0] + " ORDER BY u.k").noLeakCheck().returns(emptyCounts);
                assertQuery("SELECT u.k, x.c FROM u LEFT JOIN LATERAL " + countedEmpty + " ON " + c[0] + " ORDER BY u.k").noLeakCheck().returns(emptyCounts);
            }
            assertQuery("SELECT u.k, x.c FROM u JOIN LATERAL (SELECT count(*) c FROM w WHERE w.k = u.k) x ON x.c <= u.k - 3 ORDER BY u.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            3\t0
                            """);
            assertQuery("SELECT u.k, x.c FROM u JOIN LATERAL (SELECT count_distinct(k) c FROM w WHERE w.k = u.k) x ON x.c = 0 ORDER BY u.k")
                    .noLeakCheck()
                    .returns(zeroCounts);
        });
    }

    @Test
    public void testOuterColumnNextToMarkedAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.kk, l.o FROM a, LATERAL (SELECT a.k kk, isOrdered(v) o FROM b WHERE b.k = a.k) l ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\tkk\to
                            1\t1\tfalse
                            2\t2\ttrue
                            3\t3\ttrue
                            """);
        });
    }

    @Test
    public void testRightJoinAfterLateralKeepsNullExtendedRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO c VALUES (2), (9)");
            assertQuery("""
                    SELECT c.k ck, a.k, l.o, l.h FROM a CROSS JOIN LATERAL (
                        SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k
                    ) l RIGHT JOIN c ON c.k = a.k ORDER BY c.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            ck\tk\to\th
                            2\t2\ttrue\t0.0
                            9\tnull\tfalse\tnull
                            """);
        });
    }

    @Test
    public void testSetOperationBranchRestoresEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.o FROM a, LATERAL (
                        SELECT isOrdered(v) o FROM b WHERE b.k = a.k
                        UNION ALL
                        SELECT false o FROM long_sequence(1)
                    ) l ORDER BY a.k, l.o
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\to
                            1\tfalse
                            1\tfalse
                            2\tfalse
                            2\ttrue
                            3\tfalse
                            3\ttrue
                            """);
        });
    }

    @Test
    public void testWhereOverNullOnEmptyAggregateDropsUnmatchedRow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.s FROM a, LATERAL (SELECT s FROM (SELECT sum(v) s FROM b WHERE b.k = a.k) WHERE s > 0) l ORDER BY a.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ts
                            1\t8
                            3\t7
                            """);
        });
    }

    @Test
    public void testWhereReadsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l WHERE l.o ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\th
                            2\t0.0
                            3\t0.0
                            """);
            assertQuery("SELECT a.k, l.h FROM a, LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l WHERE NOT l.o ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\th
                            1\t155.94336875296912
                            """);
            assertQuery("SELECT a.k, l.o FROM a, LATERAL (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k) l WHERE l.h = 0 ORDER BY a.k")
                    .noLeakCheck()
                    .returns("""
                            k\to
                            2\ttrue
                            3\ttrue
                            """);
        });
    }

    @Test
    public void testWrappedScalarRestoresEmptyValues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.k, l.o, l.h FROM a, LATERAL (
                        SELECT o, h FROM (SELECT isOrdered(v) o, haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\to\th
                            1\tfalse\t155.94336875296912
                            2\ttrue\t0.0
                            3\ttrue\t0.0
                            """);
            assertQuery("""
                    SELECT a.k, l.d FROM a, LATERAL (
                        SELECT h * 2 d FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\td
                            1\t311.88673750593824
                            2\t0.0
                            3\t0.0
                            """);
            assertQuery("""
                    SELECT a.k, l.d FROM a, LATERAL (
                        SELECT h + h d FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\td
                            1\t311.88673750593824
                            2\t0.0
                            3\t0.0
                            """);
            assertQuery("""
                    SELECT a.k, l.s, l.o FROM a, LATERAL (
                        SELECT s, o FROM (SELECT sum(v) s, isOrdered(v) o FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\ts\to
                            1\t8\tfalse
                            2\tnull\ttrue
                            3\t7\ttrue
                            """);
            assertQuery("""
                    SELECT a.k, l.d FROM a, LATERAL (
                        SELECT c + c d FROM (SELECT count() c FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\td
                            1\t4
                            2\t0
                            3\t2
                            """);
            assertQuery("""
                    SELECT a.k, l.d, l.h FROM a, LATERAL (
                        SELECT a.k + a.k d, h FROM (SELECT haversine_dist_deg(lat, lon, ts) h FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\td\th
                            1\t2\t155.94336875296912
                            2\t4\t0.0
                            3\t6\t0.0
                            """);
            assertQuery("""
                    SELECT a.k, l.d FROM a, LATERAL (
                        SELECT s + s d FROM (SELECT sum(v) s FROM b WHERE b.k = a.k)
                    ) l ORDER BY a.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\td
                            1\t16
                            2\tnull
                            3\t14
                            """);
        });
    }

    private static void createTables() throws SqlException {
        execute("CREATE TABLE a (k INT)");
        execute("INSERT INTO a VALUES (1), (2), (3)");
        execute("CREATE TABLE b (k INT, v LONG, ip IPV4, lat DOUBLE, lon DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO b VALUES
                    (1, 5, '1.1.1.5', 10.0, 20.0, '2024-01-01'),
                    (1, 3, '1.1.1.3', 11.0, 21.0, '2024-01-02'),
                    (3, 7, '1.1.1.7', 10.0, 20.0, '2024-01-03')
                """);
    }
}
