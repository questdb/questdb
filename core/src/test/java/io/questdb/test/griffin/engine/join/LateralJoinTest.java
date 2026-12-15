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
import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

public class LateralJoinTest extends AbstractCairoTest {

    @Test
    public void testBodyConjunctsKeepTheirOrderAfterDecorrelation() throws Exception {
        // s.v > m.y keeps the cast from reading 'abc', the text of s row 10, which m rows 1 and 3 join by k:
        // the later conjunct reads m.k, which the key equality maps to s.k, but must not run before the
        // earlier one, which reads m.y and joins after the body. Only m row 2 and s row 11 pass both.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, y DOUBLE)");
            execute("CREATE TABLE s (id INT, k INT, v DOUBLE, txt VARCHAR)");
            execute("INSERT INTO m VALUES (1, 1, 10.0), (2, 2, 3.0), (3, 1, NULL)");
            execute("INSERT INTO s VALUES (10, 1, 1.0, 'abc'), (11, 2, 5.0, '3.50')");
            assertQuery("SELECT m.id mid, x.id sid FROM m JOIN LATERAL (SELECT s.id FROM s WHERE s.k = m.k AND s.v > m.y AND s.txt::DECIMAL(10,2) + m.k > 0) x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("mid\tsid\n2\t11\n");
            assertQuery("SELECT m.id mid, x.id sid FROM m LEFT JOIN LATERAL (SELECT s.id FROM s WHERE s.k = m.k AND s.v > m.y AND s.txt::DECIMAL(10,2) + m.k > 0) x ORDER BY mid")
                    .noLeakCheck()
                    .returns("mid\tsid\n1\tnull\n2\t11\n3\tnull\n");
            assertQuery("SELECT m.id mid, x.id sid FROM m JOIN LATERAL (SELECT s.id FROM s WHERE s.k = m.k AND s.txt::DECIMAL(10,2) + m.k > 0 AND s.v > m.y) x")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `abc` [VARCHAR -> DECIMAL(10,2)]");
        });
    }

    @Test
    public void testConstantTextComparesAsLiteralWrittenInPlace() throws Exception {
        // A constant text column of a LEFT LATERAL subquery that decorrelation substitutes into the ON condition reads,
        // compared with a DATE, TIMESTAMP or TIMESTAMP_NS, as the same text written there as a literal, text finer than
        // the column included: the comparison rounds it as it reads it rather than truncating it to the column's
        // precision.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, t2 TIMESTAMP, tn TIMESTAMP_NS, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-02T00:00:00.000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', 1),
                        ('2024-01-02T00:00:00.001Z', '2024-01-02T00:00:00.000001Z', '2024-01-02T00:00:00.000000001Z', 2),
                        (NULL, NULL, NULL, 3)
                    """);
            // text between the first two rows of each column, text at the second row, and coarser text
            final String[][] texts = {
                    {"d", "2024-01-02T00:00:00.0005Z", "2024-01-02T00:00:00.0015Z"},
                    {"d", "2024-01-02T00:00:00.000500001Z", "2024-01-02T00:00:00.001Z"},
                    {"t2", "2024-01-02T00:00:00.0000005Z", "2024-01-02T00:00:00.0000015Z"},
                    {"tn", "2024-01-02T00:00:00.000000001Z", "2024-01-02T00:00:00.000000002Z"},
                    {"d", "2024-01", "2024-02"},
                    {"tn", "2024-01-02T00:00:00.000001Z", "2024-01-03"}
            };
            final String[] predicates = {
                    "t.# < y.s", "t.# <= y.s", "t.# > y.s", "t.# >= y.s", "t.# != y.s", "y.s < t.#", "y.s >= t.#",
                    "t.# BETWEEN y.s AND y.e", "t.# BETWEEN y.e AND y.s", "t.# NOT BETWEEN y.s AND y.e", "t.# IN (y.s, y.e)"
            };
            final String[] queries = {
                    "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT :s s, :e e, count() c FROM t t2 WHERE t2.v = t.v) y ON # ORDER BY t.v",
                    "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT :s s, :e e, max(t2.v) c FROM t t2 WHERE t2.v = t.v) y ON # ORDER BY t.v",
                    "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT :s s, :e e, count() c FROM t t2 WHERE t2.v = t.v) y ON # WHERE y.c IS NOT NULL ORDER BY t.v"
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String[] text : texts) {
                        final String start = "'" + text[1] + "'";
                        final String end = "'" + text[2] + "'";
                        for (String predicate : predicates) {
                            final String condition = predicate.replace("#", text[0]);
                            for (String query : queries) {
                                final String lateral = query.replace("#", condition).replace(":s", start).replace(":e", end);
                                final String literal = query.replace("#", condition.replace("y.s", start).replace("y.e", end))
                                        .replace(":s s, :e e, ", "");
                                printSql(literal);
                                assertQuery(lateral).noLeakCheck().sizeMayVary().returns(sink.toString());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
            // the row half a millisecond before the text, which a truncated reading of the text misses
            assertQuery("SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT '2024-01-02T00:00:00.0005Z' s, count() c FROM t t2 WHERE t2.v = t.v) y "
                    + "ON t.d < y.s ORDER BY t.v")
                    .noLeakCheck()
                    .returns("""
                            v\tc
                            1\t1
                            2\tnull
                            3\tnull
                            """);
        });
    }

    @Test
    public void testConstantSubstitutedIntoCallThatComparesNothing() throws Exception {
        // Decorrelation substitutes the value a LEFT LATERAL subquery selects into a call of the ON condition that
        // compares no text, which then reads only constants, or a bind variable: the call is constant, or runtime
        // constant, as the function built from it reports under plan paranoia, and keeps the rows the same call over
        // the value written in place keeps.
        final boolean isParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (t2 TIMESTAMP, s STRING, v INT)");
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000001Z', 1),
                            ('2024-01-02T00:00:00.000002Z', 'x', 2),
                            (NULL, NULL, 3)
                        """);
                final String[] conditions = {
                        "t.t2 < dateadd('s', 0, #)", "t.t2 < #::TIMESTAMP", "t.v < length(#) - 26", "t.s = concat(#, '')",
                        "t.t2 < dateadd('s', 0, #) AND t.v < length(#)", "length(#) > 26", "# IN ('x', 'y')"
                };
                final String lateral = "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT ~ x, count() c FROM t t2 WHERE t2.v = t.v) y ON # ORDER BY t.v";
                final String inPlace = "SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT count() c FROM t t2 WHERE t2.v = t.v) y ON # ORDER BY t.v";
                bindVariableService.clear();
                bindVariableService.setStr("b", "2024-01-02T00:00:00.000001Z");
                for (String value : new String[]{"'2024-01-02T00:00:00.000001Z'", ":b"}) {
                    for (String condition : conditions) {
                        printSql(inPlace.replace("#", condition.replace("#", value)));
                        assertQuery(lateral.replace("~", value).replace("#", condition.replace("#", "y.x")))
                                .noLeakCheck()
                                .returns(sink.toString());
                    }
                }
                assertQuery(lateral.replace("~", "'2024-01-02T00:00:00.000001Z'").replace("#", "t.t2 < dateadd('s', 0, y.x)"))
                        .noLeakCheck()
                        .returns("""
                                v\tc
                                1\t1
                                2\tnull
                                3\tnull
                                """);
                // a SYMBOL IN holds its bind variables outside its arguments
                bindVariableService.setStr("p", "x");
                bindVariableService.setStr("q", "y");
                for (String key : new String[]{"'x'::SYMBOL", ":p::SYMBOL", ":q::SYMBOL"}) {
                    printSql("SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT count() c FROM t t2 WHERE t2.v = t.v) y ON " + key
                            + " IN ('z', :p) AND t.v < 3 ORDER BY t.v");
                    assertQuery("SELECT t.v, y.c FROM t LEFT JOIN LATERAL (SELECT " + key + " x, count() c FROM t t2 WHERE t2.v = t.v) y "
                            + "ON y.x IN ('z', :p) AND t.v < 3 ORDER BY t.v")
                            .noLeakCheck()
                            .returns(sink.toString());
                }
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = isParanoia;
        }
    }

    @Test
    public void testCrossJoinLateralBooleanPredicateErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, flag BOOLEAN)");
            execute("CREATE TABLE t (v INT)");
            String sql = "SELECT o.id FROM o CROSS JOIN LATERAL (SELECT v FROM t WHERE %s) d";
            String invalidAlias = sql.formatted("missing.flag");
            assertException(invalidAlias, invalidAlias.indexOf("missing.flag"), "Invalid table name or alias");
            String invalidColumn = sql.formatted("missing");
            assertException(invalidColumn, invalidColumn.indexOf("missing"), "Invalid column: missing");
            String localColumn = sql.formatted("t.v");
            assertException(localColumn, localColumn.lastIndexOf("t.v"), "boolean expression expected");
            String qualifiedOuterColumn = sql.formatted("o.id");
            assertException(qualifiedOuterColumn, qualifiedOuterColumn.lastIndexOf("o.id"), "boolean expression expected");
            String outerColumn = sql.formatted("id");
            assertException(outerColumn, outerColumn.lastIndexOf("id"), "boolean expression expected");
        });
    }

    @Test
    public void testCrossJoinLateralBooleanPredicateLocalShadow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, flag BOOLEAN)");
            execute("INSERT INTO o VALUES (1, true), (2, false)");
            execute("CREATE TABLE t (v INT, flag BOOLEAN)");
            execute("INSERT INTO t VALUES (10, false), (20, true)");
            ObjList<String> predicates = new ObjList<>("flag", "t.flag");
            for (int i = 0; i < predicates.size(); i++) {
                assertQuery("SELECT o.id, d.v FROM o CROSS JOIN LATERAL (SELECT v FROM t WHERE "
                        + predicates.getQuick(i) + ") d ORDER BY o.id, d.v")
                        .noLeakCheck()
                        .returns("""
                                id\tv
                                1\t20
                                2\t20
                                """);
            }
            execute("CREATE TABLE numbers (v INT, flag INT)");
            String sql = "SELECT o.id FROM o CROSS JOIN LATERAL (SELECT v FROM numbers WHERE flag) d";
            assertException(sql, sql.indexOf("flag"), "boolean expression expected");
        });
    }

    @Test
    public void testCrossJoinLateralOuterBooleanPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, flag BOOLEAN)");
            execute("INSERT INTO o VALUES (1, true), (2, false)");
            execute("CREATE TABLE t (v INT)");
            execute("INSERT INTO t VALUES (10), (20)");
            ObjList<String> predicates = new ObjList<>("o.flag = true", "o.flag", "flag", "(o.flag)");
            for (int i = 0; i < predicates.size(); i++) {
                assertQuery("SELECT o.id, d.val FROM o CROSS JOIN LATERAL (SELECT v AS val FROM t WHERE "
                        + predicates.getQuick(i) + ") d ORDER BY o.id, d.val")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tval
                                1\t10
                                1\t20
                                """);
            }
            assertQuery("SELECT o.id, d.val FROM o CROSS JOIN LATERAL (SELECT v AS val FROM t WHERE NOT o.flag) d ORDER BY o.id, d.val")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            2\t10
                            2\t20
                            """);
            assertQuery("SELECT o.id, d.val FROM o LEFT JOIN LATERAL (SELECT v AS val FROM t WHERE o.flag) d ON true ORDER BY o.id, d.val")
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t20
                            2\tnull
                            """);
        });
    }

    @Test
    public void testCorrelatedGroupingSetsRejectedInSelectListAndNestedBlock() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (a INT, w LONG)");
            execute("CREATE TABLE t (a INT, b INT)");
            final String selected = "SELECT * FROM u CROSS JOIN LATERAL (SELECT b, u.w w2, count() c FROM t GROUP BY ROLLUP(b)) l";
            assertException(selected, selected.indexOf("GROUP BY"), "correlated GROUPING SETS are not supported with LATERAL");
            final String nested = "SELECT * FROM u CROSS JOIN LATERAL (SELECT b, count() c FROM (SELECT b FROM t WHERE t.a = u.a) GROUP BY ROLLUP(b)) l";
            assertException(nested, nested.indexOf("GROUP BY"), "correlated GROUPING SETS are not supported with LATERAL");
        });
    }

    @Test
    public void testGroupingSetsOverOwnLateralAreNotCorrelated() throws Exception {
        // The lateral reads the FROM of the block that groups it, so nothing outside the block is read.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (a INT, w LONG)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE t (a INT)");
            execute("INSERT INTO t VALUES (1), (1), (2)");
            assertQuery("SELECT t.a, sum(l.w) s FROM t JOIN LATERAL (SELECT max(w) w FROM u WHERE u.a = t.a) l ON true GROUP BY ROLLUP(t.a) ORDER BY t.a")
                    .expectSize()
                    .returns("""
                            a\ts
                            null\t400
                            1\t200
                            2\t200
                            """);
        });
    }

    @Test
    public void testCorrelatedGroupingSetsRejectedAndGroupByStillWorks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE t (k INT, a INT)");
            execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30)");
            execute("CREATE TABLE t_sample (ts TIMESTAMP, k INT) TIMESTAMP(ts)");

            String groupingSetsQuery = """
                    SELECT o.k, l.a, l.cnt
                    FROM o LEFT JOIN LATERAL (
                        SELECT a, count(*) AS cnt
                        FROM t
                        WHERE t.k = o.k
                        GROUP BY GROUPING SETS ((a), ())
                    ) l ON true
                    ORDER BY o.k, l.a
                    """;
            String rollupQuery = """
                    SELECT o.k, l.a, l.cnt
                    FROM o LEFT JOIN LATERAL (
                        SELECT a, count(*) AS cnt
                        FROM t
                        WHERE t.k = o.k
                        GROUP BY ROLLUP(a)
                    ) l ON true
                    ORDER BY o.k, l.a
                    """;
            String emptyGroupingSetQuery = """
                    SELECT o.k, l.cnt
                    FROM o LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t
                        WHERE t.k = o.k
                        GROUP BY GROUPING SETS (())
                    ) l ON true
                    ORDER BY o.k
                    """;
            String nestedEmptyGroupingSetQuery = """
                    SELECT o.k, l.c
                    FROM o LEFT JOIN LATERAL (
                        SELECT count(*) c FROM (
                            SELECT a FROM t WHERE t.k = o.k
                        ) GROUP BY GROUPING SETS (())
                    ) l ON true
                    ORDER BY o.k
                    """;
            String nestedSampleByGroupingSetQuery = """
                    SELECT o.k, l.ts, l.c
                    FROM o LEFT JOIN LATERAL (
                        SELECT ts, count(*) c FROM (
                            SELECT ts FROM t_sample WHERE t_sample.k = o.k
                        ) SAMPLE BY 1h GROUPING SETS (())
                    ) l ON true
                    ORDER BY o.k
                    """;
            String nestedRollupQuery = """
                    SELECT o.k, l.c
                    FROM o LEFT JOIN LATERAL (
                        SELECT count(*) c FROM (
                            SELECT a FROM t WHERE t.k = o.k
                        ) GROUP BY ROLLUP(a)
                    ) l ON true
                    ORDER BY o.k
                    """;
            String sampleByGroupingSetsQuery = """
                    SELECT o.k, l.ts, l.cnt
                    FROM o LEFT JOIN LATERAL (
                        SELECT ts, count(*) AS cnt
                        FROM t_sample
                        WHERE t_sample.k = o.k
                        SAMPLE BY 1h GROUPING SETS (())
                    ) l ON true
                    ORDER BY o.k, l.ts
                    """;
            String groupByQuery = """
                    SELECT o.k, l.a, l.cnt
                    FROM o LEFT JOIN LATERAL (
                        SELECT a, count(*) AS cnt
                        FROM t
                        WHERE t.k = o.k
                        GROUP BY a
                    ) l ON true
                    ORDER BY o.k, l.a
                    """;
            String groupByExpected = """
                    k\ta\tcnt
                    1\t10\t1
                    1\t20\t1
                    2\t30\t1
                    """;
            String uncorrelatedGroupingSetsQuery = """
                    SELECT o.k, l.cnt
                    FROM o CROSS JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t
                        GROUP BY GROUPING SETS (())
                    ) l
                    ORDER BY o.k
                    """;
            String uncorrelatedGroupingSetsExpected = """
                    k\tcnt
                    1\t3
                    2\t3
                    """;

            assertException(groupingSetsQuery, groupingSetsQuery.indexOf("GROUP BY"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(rollupQuery, rollupQuery.indexOf("GROUP BY"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(sampleByGroupingSetsQuery, sampleByGroupingSetsQuery.indexOf("1h"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(emptyGroupingSetQuery, emptyGroupingSetQuery.indexOf("GROUP BY"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(nestedEmptyGroupingSetQuery, nestedEmptyGroupingSetQuery.indexOf("GROUP BY"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(nestedSampleByGroupingSetQuery, nestedSampleByGroupingSetQuery.indexOf("1h"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertException(nestedRollupQuery, nestedRollupQuery.indexOf("GROUP BY"),
                    "correlated GROUPING SETS are not supported with LATERAL");
            assertQuery(groupByQuery).withContext(sqlExecutionContext).returns(groupByExpected);
            assertQuery(uncorrelatedGroupingSetsQuery).withContext(sqlExecutionContext).expectSize()
                    .returns(uncorrelatedGroupingSetsExpected);
        });
    }

    @Test
    public void testCrossJoinLateral() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    CROSS JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t10.0
                            2\t20.0
                            """);
        });
    }

    @Test
    public void testCrossLateralPlainScalarAggregateRuntimeLimitDropsRows() throws Exception {
        assertMemoryLeak(() -> assertPlainScalarAggregateRuntimeLimit(
                """
                        SELECT t1.k, l.m
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT max(v) AS m
                            FROM t2
                            WHERE t2.k = t1.k
                            LIMIT :lim
                        ) l
                        ORDER BY t1.k
                        """,
                "k\tm\n1\t20\n2\t30\n",
                "k\tm\n"
        ));
    }

    @Test
    public void testCrossLateralScalarCountWrapperNegatedFilterKeepsPlan() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    CROSS JOIN LATERAL (
                        SELECT cnt
                        FROM (SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a) counted
                        WHERE NOT (cnt < 1)
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [a]
                                SelectedRecord
                                    Hash Join Light
                                      condition: l1.__qdb_outer_ref__0_a=t0.a
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t0
                                        Hash
                                            SelectedRecord
                                                Filter filter: not (cnt<1)
                                                    GroupBy vectorized: true workers: 1
                                                      keys: [x]
                                                      values: [count(*)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t2
                            """)
                    .returns("""
                            a\tcnt
                            1\t2
                            """);
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    CROSS JOIN LATERAL (
                        SELECT cnt
                        FROM (SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a) counted
                        WHERE NOT (cnt < 0)
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [a]
                                VirtualRecord
                                  functions: [t0.a,coalesce(l1.cnt,0L)]
                                    Hash Left Outer Join Light
                                      condition: l1.__qdb_outer_ref__0_a=t0.a
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t0
                                        Hash
                                            SelectedRecord
                                                Filter filter: not (cnt<0)
                                                    GroupBy vectorized: true workers: 1
                                                      keys: [x]
                                                      values: [count(*)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t2
                            """)
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testCrossLateralScalarCountWrapperFilterRejectsRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (a INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1)");

            String sql = """
                    SELECT o.a, l.cnt
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t
                            WHERE t.x = o.a
                        ) counted
                        WHERE cnt > 1
                    ) l
                    ORDER BY o.a
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            """);

            execute("INSERT INTO t VALUES (1)");
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            """);

            assertQuery("""
                    SELECT o.a, l.cnt
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t
                            WHERE t.x = o.a
                        ) counted
                        WHERE cnt >= 0
                    ) l
                    ORDER BY o.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefIntermediateWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.total
                    FROM t1
                    JOIN LATERAL (
                        SELECT sum(val) AS total
                        FROM (SELECT val, t1_id FROM t2 WHERE t2.t1_id = t1.a)
                        WHERE t1_id = t1.a
                        GROUP BY t1.a
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\ttotal
                            1\t13
                            2\t50
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftExpressionWithOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a, x.result
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            1\t110
                            2\t230
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftPureOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.b
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT t1.b AS b
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold OR val < 10
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb
                            1\t100
                            1\t100
                            2\t200
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftSelectAliasMatchesWindowSpelling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, a INT, b INT)");
            execute("INSERT INTO o VALUES (1, 'x', 100, 1000), (2, 'y', 200, 2000), (3, 'z', 300, 3000)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('x', 1), ('x', 2), ('y', 3)");

            final String expected = """
                    id\tv\ta\tc
                    1\t1\t101\t111
                    1\t2\t101\t111
                    2\t3\t201\t211
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + 1 AS a, a + 10 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, l.v, l.a, l.c
                    FROM o, LATERAL (SELECT v, a + 1 AS a, a + 10 AS c, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, l.v, l.a, l.c
                    FROM o, LATERAL (SELECT v, a + 1 AS a, a + 10 AS c, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym ORDER BY c) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .returns(expected);

            final String expectedLeft = """
                    id\tv\ta\tc
                    1\t1\t101\t111
                    1\t2\t101\t111
                    2\t3\t201\t211
                    3\tnull\tnull\tnull
                    """;
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT v, a + 1 AS a, a + 10 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns(expectedLeft);
            assertQuery("""
                    SELECT o.id, l.v, l.a, l.c
                    FROM o LEFT JOIN LATERAL (SELECT v, a + 1 AS a, a + 10 AS c, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .returns(expectedLeft);

            final String expectedCast = """
                    id\tv\ta\tc
                    1\t1\t100\t110
                    1\t2\t100\t110
                    2\t3\t200\t210
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a::LONG AS a, a + 10 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedCast);
            assertQuery("""
                    SELECT o.id, l.v, l.a, l.c
                    FROM o, LATERAL (SELECT v, a::LONG AS a, a + 10 AS c, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedCast);

            final String expectedChain = """
                    id\tv\ta\tb\tc
                    1\t1\t101\t102\t103
                    1\t2\t101\t102\t103
                    2\t3\t201\t202\t203
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + 1 AS a, a + 1 AS b, b + 1 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedChain);
            assertQuery("""
                    SELECT o.id, l.v, l.a, l.b, l.c
                    FROM o, LATERAL (SELECT v, a + 1 AS a, a + 1 AS b, b + 1 AS c, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedChain);

            final String expectedSameColumn = """
                    id\tv\tc\tb
                    1\t1\t1001\t1000
                    1\t2\t1001\t1000
                    2\t3\t2001\t2000
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 1 AS c, b FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSameColumn);
            assertQuery("""
                    SELECT o.id, l.v, l.c, l.b
                    FROM o, LATERAL (SELECT v, b + 1 AS c, b, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedSameColumn);
        });
    }

    @Test
    public void testEliminateOuterRefLiftSelectAliasReadBySibling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, a INT, b INT)");
            execute("INSERT INTO o VALUES (1, 'x', 100, 1000), (2, 'y', 200, 2000), (3, 'z', 300, 3000)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('x', 1), ('x', 2), ('y', 3)");

            final String expected = """
                    id\tv\ta\tc
                    1\t1\t101\t111
                    1\t2\t101\t111
                    2\t3\t201\t211
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + 1 AS a, a + 10 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, o.a + 1 AS a, o.a + 11 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o CROSS JOIN LATERAL (SELECT v, a + 1 AS a, a + 10 AS c FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + 1 AS a, a + 10 AS c FROM t WHERE t.sym = o.sym ORDER BY c) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 0 AS x, x + 0 AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx\ty
                            1\t1\t1000\t1000
                            1\t2\t1000\t1000
                            2\t3\t2000\t2000
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + 1 AS a FROM t WHERE t.sym = o.sym AND a > 150) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ta
                            2\t3\t201
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftSelectAliasSwapFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, a INT, b INT)");
            execute("INSERT INTO o VALUES (1, 'x', 100, 1000), (2, 'y', 200, 2000), (3, 'z', 300, 3000)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('x', 1), ('x', 2), ('y', 3)");

            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS a, a AS b FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS a, a AS b, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 0 AS a, a + 0 AS b FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 0 AS a, a + 0 AS b, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT v, b AS a, a AS b FROM t WHERE t.sym = o.sym) l")
                    .fails(53, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT * FROM (SELECT v, b AS a, a AS b FROM t WHERE t.sym = o.sym) WHERE b > 1500) l")
                    .fails(59, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 1 AS c, v * 2 AS b FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 1 AS c, v AS b FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: b");
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b + 1 AS c, o.b AS b FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tc\tb
                            1\t1\t1001\t1000
                            1\t2\t1001\t1000
                            2\t3\t2001\t2000
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftSelectPlainAliasReadBySibling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, a INT, b INT)");
            execute("INSERT INTO o VALUES (1, 'x', 100, 1000), (2, 'y', 200, 2000), (3, 'z', 300, 3000)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('x', 1), ('x', 2), ('y', 3)");

            final String expected = """
                    id\tv\tx\ty
                    1\t1\t1000\t1000
                    1\t2\t1000\t1000
                    2\t3\t2000\t2000
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS x, x AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS x, b AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b::LONG AS x, x AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS x, x AS y, y AS z FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx\ty\tz
                            1\t1\t1000\t1000\t1000
                            1\t2\t1000\t1000\t1000
                            2\t3\t2000\t2000\t2000
                            """);
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT v, b AS x, x AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv\tx\ty
                            1\t1\t1000\t1000
                            1\t2\t1000\t1000
                            2\t3\t2000\t2000
                            3\tnull\tnull\tnull
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT * FROM (SELECT v, b AS x, x AS y FROM t WHERE t.sym = o.sym) WHERE y > 1500) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx\ty
                            2\t3\t2000\t2000
                            """);
            assertQuery("""
                    SELECT o.id, l.*, m.w
                    FROM o, LATERAL (SELECT v, b AS x, x AS y FROM t WHERE t.sym = o.sym) l, LATERAL (SELECT l.y + v AS w FROM t WHERE t.v = l.v) m
                    ORDER BY o.id, l.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tx\ty\tw
                            1\t1\t1000\t1000\t1001
                            1\t2\t1000\t1000\t1002
                            2\t3\t2000\t2000\t2003
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefLiftedColumnReadInBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, a INT, b INT)");
            execute("INSERT INTO o VALUES (1, 'x', 100, 1000), (2, 'y', 200, 2000), (3, 'z', 300, 3000)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('x', 1), ('x', 2), ('y', 3)");
            execute("CREATE TABLE u (v INT, a INT)");
            execute("INSERT INTO u VALUES (1, 150), (2, 250)");

            final String expected = """
                    id\tv\tx
                    1\t1\t101
                    1\t2\t102
                    2\t3\t203
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym ORDER BY x DESC) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT * FROM (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) WHERE x > 150) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx
                            2\t3\t203
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT a + v AS x, count() n FROM t WHERE t.sym = o.sym GROUP BY x) l ORDER BY o.id, l.x")
                    .noLeakCheck()
                    .returns("""
                            id\tx\tn
                            1\t101\t1
                            1\t102\t1
                            2\t203\t1
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, v * 2 AS x, x + a AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx\ty
                            1\t1\t2\t102
                            1\t2\t4\t104
                            2\t3\t6\t206
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, b AS x, x + a AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tx\ty
                            1\t1\t1000\t1100
                            1\t2\t1000\t1100
                            2\t3\t2000\t2200
                            """);

            final String expectedChained = """
                    id\tx\tw
                    1\t101\t102
                    1\t102\t104
                    2\t203\t206
                    """;
            assertQuery("""
                    SELECT o.id, l.x, m.w
                    FROM o, LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) l, LATERAL (SELECT l.x + v AS w FROM t WHERE t.v = l.v) m
                    ORDER BY o.id, l.x
                    """)
                    .noLeakCheck()
                    .returns(expectedChained);
            assertQuery("""
                    SELECT o.id, l.x, l.x + l.v AS w
                    FROM o, LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) l
                    ORDER BY o.id, l.x
                    """)
                    .noLeakCheck()
                    .returns(expectedChained);
            assertQuery("""
                    SELECT o.id, l.x, m.w
                    FROM o LEFT JOIN LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) l LEFT JOIN LATERAL (SELECT l.x + v AS w FROM t WHERE t.v = l.v) m
                    ORDER BY o.id, l.x
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx\tw
                            1\t101\t102
                            1\t102\t104
                            2\t203\t206
                            3\tnull\tnull
                            """);
            assertQuery("""
                    SELECT o.id, l.x, m.v
                    FROM o, LATERAL (SELECT v, a + v AS x FROM t WHERE t.sym = o.sym) l, LATERAL (SELECT v FROM u WHERE u.a < l.x) m
                    ORDER BY o.id, l.x, m.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx\tv
                            2\t203\t1
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefNoExtraColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result, val + t1.b AS result1
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            1\t110
                            2\t230
                            """);
        });
    }

    @Test
    public void testEliminateOuterRefOrCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold OR val < 5
                    ) x
                    ORDER BY t1.a, x.result
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            1\t103
                            1\t110
                            2\t230
                            """);
        });
    }

    @Test
    public void testInnerLateralPlainScalarAggregateRuntimeLimitDropsRows() throws Exception {
        assertMemoryLeak(() -> assertPlainScalarAggregateRuntimeLimit(
                """
                        SELECT t1.k, l.s
                        FROM t1
                        JOIN LATERAL (
                            SELECT sum(v) AS s
                            FROM t2
                            WHERE t2.k = t1.k
                            LIMIT :lim
                        ) l ON true
                        ORDER BY t1.k
                        """,
                "k\ts\n1\t30\n2\t30\n",
                "k\ts\n"
        ));
    }

    @Test
    public void testInnerLateralScalarAggregateJoinBranchOnRejectsRow() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.m
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.m
                        FROM t1
                        JOIN LATERAL (
                            SELECT max(v) AS m
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.m > 0
                        WHERE t1.k = t0.a
                    ) l1 ON true
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tm
                            1\t1\t10
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountDistinctJoinBranchOnRejectsRowNonPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count_distinct(t2.x) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 0
                        WHERE t1.k = t0.a
                    ) l1 ON true
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountDistinctJoinBranchOnRejectsRowPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count_distinct(t2.x) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 0
                    ) l1 ON true
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            1\t2\t1
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountJoinBranchOnRejectsRowKeepsBareCount() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 0
                        WHERE t1.k = t0.a
                    ) l1 ON true
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT c AS v
                            FROM (
                                SELECT count(*) AS c
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2 ON l2.v > 0
                        WHERE t1.k = t0.a
                    ) l1 ON true
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 0
                    ) l1 ON true
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            1\t2\t1
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountJoinBranchOnRejectsRowNonPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) + 2 AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 2
                        WHERE t1.k = t0.a
                    ) l1 ON true
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t3
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountJoinBranchOnRejectsRowPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) + 2 AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON l2.v > 2
                    ) l1 ON true
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv
                            1\t1\t3
                            1\t2\t3
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountJoinBranchTrivialOnDoesNotRetainFilter() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON true
                        WHERE t1.k = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .withPlanContaining(
                            "Hash Left Outer Join Light",
                            "condition: __qdb_outer_ref__0_a=__qdb_outer_ref__0_a"
                    )
                    .withPlanNotContaining("filter: true")
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            2\t2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT count(*) AS v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2 ON true
                    ) l1
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .withPlanContaining(
                            "Hash Left Outer Join Light",
                            "condition: __qdb_outer_ref__0_a=__qdb_outer_ref__0_a"
                    )
                    .withPlanNotContaining("filter: true")
                    .returns("""
                            a\tk\tv
                            1\t1\t1
                            1\t2\t1
                            2\t1\t0
                            2\t2\t0
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarAggregateConstantTrueOnKeepsEmptyRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10), (1, 20)");

            final String expected = """
                    k\ts
                    1\t30
                    2\tnull
                    """;
            assertQuery("SELECT t1.k, l.s FROM t1 JOIN LATERAL (SELECT sum(v) AS s FROM t2 WHERE t2.k = t1.k) l ON 1 = 1 ORDER BY t1.k")
                    .noLeakCheck()
                    .withPlanContaining("Hash Left Outer Join Light")
                    .returns(expected);
            assertQuery("SELECT t1.k, l.s FROM t1 JOIN LATERAL (SELECT sum(v) AS s FROM t2 WHERE t2.k = t1.k) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testInnerLateralSameTypeCastOfOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k LONG)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            assertQuery("SELECT o.k, x.c FROM o CROSS JOIN LATERAL (SELECT CAST(o.k AS LONG) c FROM long_sequence(2)) x ORDER BY o.k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t1
                            1\t1
                            2\t2
                            2\t2
                            3\t3
                            3\t3
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarPivotKeepsEmptyRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT)");
            execute("INSERT INTO orders VALUES (1), (2)");
            execute("CREATE TABLE trades (order_id INT, side SYMBOL, qty DOUBLE)");
            execute("INSERT INTO trades VALUES (1, 'buy', 10.0), (1, 'sell', 20.0)");

            assertQuery("SELECT * FROM (SELECT side, sum(qty) AS total FROM trades WHERE order_id = 2 GROUP BY side) PIVOT (sum(total) FOR side IN ('buy', 'sell'))")
                    .expectSize()
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            buy\tsell
                            null\tnull
                            """);
            assertQuery("""
                    SELECT o.id, t.buy, t.sell
                    FROM orders o
                    JOIN LATERAL (
                        SELECT * FROM (
                            SELECT side, sum(qty) AS total
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY side
                        ) PIVOT (sum(total) FOR side IN ('buy', 'sell'))
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbuy\tsell
                            1\t10.0\t20.0
                            2\tnull\tnull
                            """);
        });
    }

    // An ON condition reading the scalar body applies to the values the body takes over no rows (0 for a count,
    // NULL for a sum, which equals a NULL outer value) unless it drops that row, when the join stays INNER.
    @Test
    public void testInnerLateralScalarCountOnReadsRestoredValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n LONG, i INT, x LONG)");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 2, 2, 21), (1, 0, 0, NULL), (2, 1, 1, 20), (3, 0, 0, NULL), (3, 1, 1, 1), (NULL, 1, 1, NULL), (4, 0, 0, 5)
                    """);
            execute("CREATE TABLE t2 (k INT, v LONG)");
            execute("INSERT INTO t2 VALUES (1, 10), (1, 11), (2, 20), (NULL, 7), (0, 1)");

            final String matchingCounts = """
                    k\tn\tc
                    null\t1\t1
                    1\t2\t2
                    2\t1\t1
                    3\t0\t0
                    4\t0\t0
                    """;
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c = t1.n ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(matchingCounts);
            assertQuery("SELECT t1.k, t1.i n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c = t1.i::LONG ORDER BY t1.k, t1.i")
                    .noLeakCheck()
                    .returns(matchingCounts);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c = t1.n AND t1.n < 2 ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            null\t1\t1
                            2\t1\t1
                            3\t0\t0
                            4\t0\t0
                            """);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c = t1.n ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            null\t1\t1
                            1\t0\tnull
                            1\t2\t2
                            2\t1\t1
                            3\t0\t0
                            3\t1\tnull
                            4\t0\t0
                            """);
            assertQuery("SELECT t1.k, t1.x, l.s FROM t1 JOIN LATERAL (SELECT sum(v) s FROM t2 WHERE t2.k = t1.k) l ON l.s = t1.x ORDER BY t1.k, t1.x")
                    .noLeakCheck()
                    .returns("""
                            k\tx\ts
                            1\t21\t21
                            2\t20\t20
                            3\tnull\tnull
                            """);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c > 0")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.__qdb_outer_ref__0_k=t1.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t1
                                    Hash
                                        SelectedRecord
                                            Filter filter: 0<c
                                                GroupBy vectorized: true workers: 1
                                                  keys: [k]
                                                  values: [count(*)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                            """);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k) l ON l.c > 0 ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            null\t1\t1
                            1\t0\t2
                            1\t2\t2
                            2\t1\t1
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountOnRejectsRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1)");

            assertQuery("""
                    SELECT t1.k, l.c
                    FROM t1
                    JOIN LATERAL (
                        SELECT count(*) AS c
                        FROM t2
                        WHERE t2.k = t1.k
                    ) l ON l.c > 0
                    ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t2
                            """);
        });
    }

    @Test
    public void testInnerLateralScalarCountRuntimeLimitDropsRows() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1)");

            String crossSql = "SELECT t1.k, l.c FROM t1 CROSS JOIN LATERAL "
                    + "(SELECT count(*) AS c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ORDER BY t1.k";
            String innerSql = "SELECT t1.k, l.c FROM t1 JOIN LATERAL "
                    + "(SELECT count(*) AS c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true ORDER BY t1.k";

            bindVariableService.clear();
            bindVariableService.setLong("lim", 1);
            assertQuery(crossSql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t0
                    """);
            assertQuery(innerSql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t0
                    """);

            bindVariableService.setLong("lim", 0);
            assertQuery(crossSql).noLeakCheck().returns("""
                    k\tc
                    """);
            assertQuery(innerSql).noLeakCheck().returns("""
                    k\tc
                    """);
        });
    }

    @Test
    public void testInnerLateralScalarCountWrapperFilterRejectsRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (a INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1)");

            String sql = """
                    SELECT o.a, l.cnt
                    FROM o
                    JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t
                            WHERE t.x = o.a
                        ) counted
                        WHERE cnt > 1
                    ) l ON true
                    ORDER BY o.a
                    """;

            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            """);

            execute("INSERT INTO t VALUES (1)");
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionCarrierNotLeakedWhenNotEliminable() throws Exception {
        // Correlation through an expression (t0.a + 0) cannot be eliminated, so the
        // hidden __qdb_outer_ref__ carrier column survives in the decorrelated join
        // model. SELECT * and l1.* must not expose it, and the scalar count must still
        // coalesce to 0 for non-matching outer rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT *
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a + 0) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a + 0) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionCountAliasedAsCorrelationColumn() throws Exception {
        // The user aliases the scalar count with the correlation column name (x). The
        // decorrelated sub-query carries its own hidden x-derived key column; neither
        // wildcard shape may expose it, and the count keeps 0-for-no-match semantics.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT *
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) AS x FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tx
                            1\t10\t1
                            2\t20\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) AS x FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tx
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionFunctionStealsCorrelationColumn() throws Exception {
        // Inside the lateral body a function takes the correlation column's name that
        // GROUP BY also refers to. Grouped (non-scalar) count keeps SQL
        // NULL semantics for unmatched outer rows - a contrast to the scalar-count
        // coalesce - and no helper columns may leak into either wildcard.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (SELECT abs(x) x, count(*) cnt FROM t2 WHERE t2.x = t0.a GROUP BY x) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tx\tcnt
                            1\t1\t1
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT *
                    FROM t0
                    LEFT JOIN LATERAL (SELECT abs(x) x, count(*) cnt FROM t2 WHERE t2.x = t0.a GROUP BY x) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tx\tcnt
                            1\t10\t1\t1
                            2\t20\tnull\tnull
                            """);
        });
    }

    // A bare (unqualified) reference to the lateral scalar-count column keeps its
    // coalesce-to-zero compensation even when an outer projection alias steals the
    // column name: the parser dedupes the bare ref (cnt -> cnt1), and the scalar-count
    // marking must follow the join column the data comes from, not the same-named
    // projection alias. See also the qualified-reference twin
    // (testLateralAliasCollisionScalarCountVsOuterProjection) and the collision-free
    // baseline (testLateralAliasCollisionScalarCountBareReferenceBaseline).
    @Test
    public void testLateralAliasCollisionScalarCountBareRefStolenAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT abs(t0.b) cnt, cnt
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt1
                            10\t1
                            20\t0
                            """);

            // same shape with a non-eliminable correlation
            assertQuery("""
                    SELECT abs(t0.b) cnt, cnt
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a + 0) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt1
                            10\t1
                            20\t0
                            """);

            // bare reference inside an expression, same stolen alias: the coalesced
            // count feeds the arithmetic, so the unmatched row yields 0, not NULL
            assertQuery("""
                    SELECT abs(t0.b) cnt, cnt + 0 c2
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tc2
                            10\t1
                            20\t0
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionScalarCountBareReferenceBaseline() throws Exception {
        // A bare (unqualified) reference to the lateral scalar-count column must carry
        // the coalesce-to-zero semantics the same way a qualified reference does.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT cnt, abs(t0.b) cnt2
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY cnt
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt2
                            0\t20
                            1\t10
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionScalarCountVsOuterProjection() throws Exception {
        // The outer projection declares a function column with the same alias as the
        // lateral scalar-count column. The count reference is renamed (cnt -> cnt1) to
        // stay unique, and must keep scalar-count semantics: 0 for a non-matching outer
        // row, never NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT abs(t0.b) cnt, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt1
                            10\t1
                            20\t0
                            """);

            // same collision with a non-eliminable correlation (expression forces the
            // decorrelated outer-ref carrier to survive into the execution plan)
            assertQuery("""
                    SELECT abs(t0.b) cnt, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt FROM t2 WHERE t2.x = t0.a + 0) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt1
                            10\t1
                            20\t0
                            """);
        });
    }

    @Test
    public void testLateralAliasCollisionUserColumnOccupiesCarrierName() throws Exception {
        // The user declares a column whose alias matches the generated correlation
        // carrier name. The rewriter must keep the two apart: the user column stays
        // visible under its name, the internal carrier stays hidden, and scalar count
        // still coalesces to 0. The compensation rebuilds the row the aggregate body
        // yields for an empty input, so the deterministic sibling constant
        // materializes alongside the zero count for the unmatched outer row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 42)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (SELECT count(*) cnt, 1 __qdb_outer_ref__0_a FROM t2 WHERE t2.x = t0.a) l1
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\t__qdb_outer_ref__0_a
                            1\t1\t1
                            2\t0\t1
                            """);
        });
    }

    // A chain LIMIT on a per-side-push-eligible NON-count body must apply per
    // outer row, not globally over the decorrelated result.
    @Test
    public void testLateralChainLimitPerSideShapePerOuterRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t0 (k INT, x INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (1, 11), (1, 12), (2, 20)");
            createT3("(1), (2), (3)");

            // a global LIMIT 2 would keep two rows TOTAL; per outer row it keeps
            // two rows for k=1, one for k=2, and LEFT preserves k=3
            assertQuery("SELECT t1.k, l.x FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT t0.x FROM t0 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t0.k "
                    + " ORDER BY t0.x LIMIT 2) l ON true ORDER BY t1.k, l.x")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t10
                            1\t11
                            2\t20
                            3\tnull
                            """);

            // INNER lateral: same per-outer-row limiting, no row preservation
            assertQuery("SELECT t1.k, l.x FROM t1 JOIN LATERAL "
                    + "(SELECT t0.x FROM t0 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t0.k "
                    + " ORDER BY t0.x LIMIT 2) l ON true ORDER BY t1.k, l.x")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t10
                            1\t11
                            2\t20
                            """);
        });
    }

    // Chain LIMITs on the per-side-eligible shape follow the general-path contracts:
    // a negative constant LIMIT and an outer-column LIMIT over a scalar count apply per
    // outer row, for LEFT and INNER laterals alike.
    @Test
    public void testLateralChainLimitPerSideShape() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1, 1), (2, 1), (3, 1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            final String counts = """
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """;
            assertQuery("""
                    SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (
                        SELECT count() c FROM t2
                        JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k
                        LIMIT -1
                    ) l ON true ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns(counts);
            assertQuery("""
                    SELECT t1.k, l.x FROM t1 JOIN LATERAL (
                        SELECT t2.k x FROM t2
                        JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k
                        LIMIT -1
                    ) l ON true ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t1
                            2\t2
                            """);
            assertQuery("""
                    SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (
                        SELECT count() c FROM t2
                        JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k
                        LIMIT t1.n
                    ) l ON true ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns(counts);
        });
    }

    // The LIMIT reads o.k through the inner key it equals, also for the t2 rows with k = 0 that no outer row has,
    // where o.k - 1 would be negative; the step rejects a negative LIMIT per outer row only.
    @Test
    public void testLateralExceptIntersectOverDifferentOuterColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String equality = """
                    SELECT id, s FROM ol o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %s
                        SELECT s FROM b WHERE b.y = o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(equality.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            3\tr
                            """);
            assertQuery(equality.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            3\tp
                            3\tq
                            """);
            assertQuery(equality.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            2\tq
                            2\tr
                            3\tp
                            3\tq
                            3\tr
                            """);
            final String nonEquality = """
                    SELECT id, s, x FROM ol o, LATERAL (
                        SELECT s, x FROM a WHERE a.x <= o.k
                        %s
                        SELECT s, y::INT FROM b WHERE b.y <= o.id
                    ) ORDER BY id, s, x
                    """;
            assertQuery(nonEquality.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tx
                            2\tq\t2
                            3\tq\t2
                            3\tr\t3
                            """);
            assertQuery(nonEquality.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tx
                            1\tp\t1
                            2\tp\t1
                            3\tp\t1
                            3\tp\t3
                            3\tq\t3
                            """);
            assertQuery(nonEquality.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tx
                            1\tp\t1
                            1\tp\t1
                            1\tp\t1
                            2\tp\t1
                            2\tp\t1
                            2\tp\t1
                            2\tq\t2
                            2\tr\t2
                            3\tp\t1
                            3\tp\t1
                            3\tp\t1
                            3\tp\t3
                            3\tp\t3
                            3\tq\t2
                            3\tq\t3
                            3\tq\t3
                            3\tr\t2
                            3\tr\t3
                            4\tp\t1
                            4\tp\t3
                            4\tq\t3
                            4\tr\t2
                            """);
        });
    }

    @Test
    public void testLateralExceptIntersectOverDifferentOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String differentColumns = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %s
                        SELECT s FROM b WHERE b.y = o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(differentColumns.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            3\tr
                            """);
            assertQuery(differentColumns.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            3\tr
                            """);
            assertQuery(differentColumns.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            3\tp
                            3\tq
                            """);
            assertQuery(differentColumns.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            3\tp
                            3\tq
                            """);
            assertQuery(differentColumns.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            2\tq
                            2\tr
                            3\tp
                            3\tq
                            3\tr
                            """);
            assertQuery(differentColumns.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            1\tp
                            2\tq
                            2\tr
                            3\tp
                            3\tp
                            3\tq
                            3\tq
                            3\tr
                            """);
            final String nonEquality = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x <= o.k
                        %s
                        SELECT s FROM b WHERE b.y <= o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(nonEquality.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            """);
            assertQuery(nonEquality.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            """);
            assertQuery(nonEquality.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            2\tp
                            3\tp
                            3\tq
                            3\tr
                            """);
            assertQuery(nonEquality.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            2\tp
                            2\tp
                            3\tp
                            3\tp
                            3\tp
                            3\tq
                            3\tq
                            3\tr
                            """);
            final String mixed = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %s
                        SELECT s FROM b WHERE b.y >= o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(mixed.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            3\tr
                            """);
            assertQuery(mixed.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            2\tq
                            3\tp
                            3\tq
                            """);
        });
    }

    @Test
    public void testLateralExceptIntersectOverThreeBranches() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String correlated = """
                    SELECT id, s FROM ol o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %1$s
                        SELECT s FROM b WHERE b.y = o.id
                        %1$s
                        SELECT s FROM c WHERE c.z <= o.k
                    ) ORDER BY id, s
                    """;
            assertQuery(correlated.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            """);
            assertQuery(correlated.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tq
                            """);
            assertQuery(correlated.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            3\tp
                            3\tq
                            """);
            assertQuery(correlated.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            3\tp
                            3\tq
                            """);
            final String middleUncorrelated = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x <= o.k
                        %1$s
                        SELECT s FROM b
                        %1$s
                        SELECT s FROM c WHERE c.z = o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(middleUncorrelated.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tp
                            3\tq
                            """);
            assertQuery(middleUncorrelated.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tp
                            2\tp
                            3\tq
                            3\tq
                            """);
        });
    }

    @Test
    public void testLateralExceptIntersectWithUncorrelatedBranch() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String leftUncorrelated = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a
                        %s
                        SELECT s FROM b WHERE b.y = o.id
                    ) ORDER BY id, s
                    """;
            assertQuery(leftUncorrelated.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tq
                            1\tr
                            2\tp
                            2\tq
                            3\tr
                            4\tp
                            4\tq
                            4\tr
                            """);
            assertQuery(leftUncorrelated.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tq
                            1\tq
                            1\tr
                            2\tp
                            2\tp
                            2\tp
                            2\tq
                            2\tq
                            3\tr
                            4\tp
                            4\tp
                            4\tp
                            4\tq
                            4\tq
                            4\tr
                            """);
            assertQuery(leftUncorrelated.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            2\tr
                            3\tp
                            3\tq
                            """);
            assertQuery(leftUncorrelated.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tq
                            1\tr
                            2\tp
                            2\tq
                            2\tr
                            3\tp
                            3\tq
                            3\tr
                            4\tp
                            4\tq
                            4\tr
                            """);
            final String rightUncorrelated = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %s
                        SELECT s FROM b
                    ) ORDER BY id, s
                    """;
            assertQuery(rightUncorrelated.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            """);
            assertQuery(rightUncorrelated.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            2\tq
                            3\tp
                            3\tq
                            3\tr
                            """);
        });
    }

    @Test
    public void testLateralIntersectDomainReadByJoinedBlock() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String joined = """
                    SELECT id, s FROM o, LATERAL (
                        SELECT t.s FROM (
                            SELECT s FROM a WHERE a.x <= o.k
                            %s
                            SELECT s FROM b WHERE b.y <= o.id
                        ) t
                        JOIN (SELECT s s2 FROM c WHERE c.z <= o.id) u ON u.s2 = t.s
                    ) ORDER BY id, s
                    """;
            assertQuery(joined.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tp
                            3\tp
                            3\tq
                            3\tr
                            """);
            assertQuery(joined.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            2\tp
                            2\tp
                            3\tp
                            3\tp
                            3\tp
                            3\tq
                            3\tq
                            3\tr
                            """);
        });
    }

    @Test
    public void testLateralSetOperationJoinsJointDomain() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            assertQuery("""
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        EXCEPT
                        SELECT s FROM b WHERE b.y = o.id
                    ) ORDER BY id, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [id, s]
                                SelectedRecord
                                    Hash Join
                                      condition: _xQdbA1.__qdb_outer_ref__0_k=o.k and _xQdbA1.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                                        Hash
                                            Except
                                                SelectedRecord
                                                    Hash Join Light
                                                      condition: __qdb_outer_ref__0_k=x
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: a
                                                        Hash
                                                            Async Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_k,__qdb_outer_ref__0_id]
                                                              filter: null
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: o
                                                Hash
                                                    SelectedRecord
                                                        Hash Join Light
                                                          condition: __qdb_outer_ref__0_id=y
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: b
                                                            Hash
                                                                SelectedRecord
                                                                    (Shared)
                                                                        Async Group By workers: 1
                                                                          keys: [__qdb_outer_ref__0_k,__qdb_outer_ref__0_id]
                                                                          filter: null
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\ts
                            2\tq
                            3\tr
                            """);
            assertQuery("""
                    SELECT id, s FROM o, LATERAL (
                        SELECT s FROM a WHERE a.x <= o.k
                        UNION ALL
                        SELECT s FROM b WHERE b.y <= o.id
                    ) ORDER BY id, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [id, s]
                                SelectedRecord
                                    Hash Join
                                      condition: _xQdbA1.__qdb_outer_ref__0_k=o.k and _xQdbA1.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                                        Hash
                                            UnionSymbolCast
                                              functions: [s::symbol,__qdb_outer_ref__0_k,__qdb_outer_ref__0_id]
                                                Union All
                                                    SelectedRecord
                                                        Hash Join Light
                                                          condition: __qdb_outer_ref__0_k=__qdb_outer_ref__0_k
                                                            SelectedRecord
                                                                Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k>=x
                                                                    Cross Join
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: a
                                                                        GroupBy vectorized: true workers: 1
                                                                          keys: [k]
                                                                          values: [count(*)]
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: o
                                                            Hash
                                                                Async Group By workers: 1
                                                                  keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_k]
                                                                  filter: null
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: o
                                                    SelectedRecord
                                                        Hash Join Light
                                                          condition: __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                            SelectedRecord
                                                                Filter filter: __qdb_outer_ref__0_2.__qdb_outer_ref__0_id>=y
                                                                    Cross Join
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: b
                                                                        GroupBy vectorized: true workers: 1
                                                                          keys: [id]
                                                                          values: [count(*)]
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: o
                                                            Hash
                                                                SelectedRecord
                                                                    (Shared)
                                                                        Async Group By workers: 1
                                                                          keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_k]
                                                                          filter: null
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: o
                            """)
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            1\tp
                            2\tp
                            2\tp
                            2\tp
                            2\tq
                            2\tr
                            3\tp
                            3\tp
                            3\tp
                            3\tp
                            3\tp
                            3\tq
                            3\tq
                            3\tq
                            3\tr
                            3\tr
                            4\tp
                            4\tp
                            4\tq
                            4\tr
                            """);
        });
    }

    @Test
    public void testLateralSetOperationCountBranchesNonEquality() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            final String nonEquality = """
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x > o.k
                        %s
                        SELECT count() c FROM b WHERE b.y < o.id
                    ) ORDER BY o.id, c
                    """;
            assertQuery(nonEquality.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            2\t1
                            3\t0
                            3\t1
                            4\t0
                            4\t3
                            5\t0
                            5\t4
                            """);
            assertQuery(nonEquality.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            3\t0
                            3\t1
                            4\t0
                            4\t3
                            5\t0
                            5\t4
                            """);
            assertQuery(nonEquality.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            3\t0
                            4\t0
                            5\t0
                            """);
            assertQuery(nonEquality.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            3\t0
                            4\t0
                            5\t0
                            """);
            assertQuery(nonEquality.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            """);
            assertQuery(nonEquality.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            """);
        });
    }

    @Test
    public void testLateralSetOperationCountBranchesNullComparisons() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (NULL, 2), (3, NULL), (2, 3), (NULL, NULL), (4, 0)");
            execute("CREATE TABLE a (s SYMBOL, x INT)");
            execute("INSERT INTO a VALUES ('p', 1), ('q', NULL), ('r', 3), ('p', 2)");
            execute("CREATE TABLE b (s SYMBOL, y INT)");
            execute("INSERT INTO b VALUES ('p', 1), ('q', NULL), ('r', 2), ('q', 3)");
            final String nullComparisons = """
                    SELECT o.id, o.k, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x <= o.k
                        %s
                        SELECT count() c FROM b WHERE b.y >= o.id
                    ) ORDER BY o.id, o.k, c
                    """;
            assertQuery(nullComparisons.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tc
                            null\tnull\t1
                            null\tnull\t1
                            null\t2\t1
                            null\t2\t2
                            1\t1\t1
                            1\t1\t3
                            2\t3\t2
                            2\t3\t3
                            3\tnull\t1
                            3\tnull\t1
                            4\t0\t0
                            4\t0\t0
                            """);
            assertQuery(nullComparisons.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tc
                            null\tnull\t1
                            3\tnull\t1
                            4\t0\t0
                            """);
        });
    }

    @Test
    public void testLateralSetOperationCountBranchesOverDifferentOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            final String differentColumns = """
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        %s
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """;
            assertQuery(differentColumns.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [id, c]
                                SelectedRecord
                                    Hash Join
                                      condition: _xQdbA1.__qdb_outer_ref__0_k=o.k and _xQdbA1.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: o
                                        Hash
                                            Union All
                                                VirtualRecord
                                                  functions: [coalesce(c,0L),__qdb_outer_ref__0.__qdb_outer_ref__0_k,__qdb_outer_ref__0.__qdb_outer_ref__0_id]
                                                    Hash Left Outer Join Light
                                                      condition: __qdb_outer_ref__0_k=__qdb_outer_ref__0_k
                                                        Async Group By workers: 1
                                                          keys: [__qdb_outer_ref__0_k,__qdb_outer_ref__0_id]
                                                          filter: null
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: o
                                                        Hash
                                                            SelectedRecord
                                                                GroupBy vectorized: true workers: 1
                                                                  keys: [x]
                                                                  values: [count(*)]
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: a
                                                SelectedRecord
                                                    VirtualRecord
                                                      functions: [coalesce(c,0L),__qdb_outer_ref__0_1.__qdb_outer_ref__0_id,__qdb_outer_ref__0_1.__qdb_outer_ref__0_k]
                                                        Hash Left Outer Join Light
                                                          condition: __qdb_outer_ref__0_id=__qdb_outer_ref__0_id
                                                            SelectedRecord
                                                                (Shared)
                                                                    Async Group By workers: 1
                                                                      keys: [__qdb_outer_ref__0_k,__qdb_outer_ref__0_id]
                                                                      filter: null
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: o
                                                            Hash
                                                                SelectedRecord
                                                                    GroupBy vectorized: true workers: 1
                                                                      keys: [y]
                                                                      values: [count(*)]
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: b
                            """)
                    .returns("""
                            id\tc
                            1\t1
                            1\t2
                            2\t0
                            2\t1
                            3\t1
                            3\t2
                            4\t0
                            4\t1
                            5\t0
                            5\t0
                            """);
            assertQuery(differentColumns.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t2
                            2\t0
                            2\t1
                            3\t1
                            3\t2
                            4\t0
                            4\t1
                            5\t0
                            """);
            assertQuery(differentColumns.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            2\t1
                            3\t1
                            4\t0
                            """);
            assertQuery(differentColumns.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            2\t1
                            3\t1
                            4\t0
                            """);
            assertQuery(differentColumns.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            5\t0
                            """);
            assertQuery(differentColumns.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            5\t0
                            """);
        });
    }

    @Test
    public void testLateralSetOperationCountBranchesOverSameOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            final String sameColumn = """
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        %s
                        SELECT count() c FROM b WHERE b.y = o.k
                    ) ORDER BY o.id, c
                    """;
            assertQuery(sameColumn.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            2\t1
                            3\t0
                            3\t1
                            4\t0
                            4\t0
                            5\t0
                            5\t0
                            """);
            assertQuery(sameColumn.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            3\t0
                            3\t1
                            4\t0
                            5\t0
                            """);
            assertQuery(sameColumn.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            3\t1
                            """);
            assertQuery(sameColumn.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            3\t1
                            """);
            assertQuery(sameColumn.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            4\t0
                            5\t0
                            """);
            assertQuery(sameColumn.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            4\t0
                            5\t0
                            """);
        });
    }

    @Test
    public void testLateralSetOperationCountBranchesUnderConsumers() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            assertQuery("""
                    SELECT o.id, c FROM o CROSS JOIN LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.id
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.k
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t1
                            1\t2
                            2\t0
                            2\t1
                            2\t1
                            3\t0
                            3\t1
                            3\t2
                            4\t0
                            4\t0
                            4\t1
                            5\t0
                            5\t0
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, d FROM o CROSS JOIN LATERAL (
                        SELECT c * 10 d FROM (
                            SELECT count() c FROM a WHERE a.x = o.k
                            UNION ALL
                            SELECT count() c FROM b WHERE b.y = o.id
                        )
                    ) ORDER BY o.id, d
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\td
                            1\t10
                            1\t20
                            2\t0
                            2\t10
                            3\t10
                            3\t20
                            4\t0
                            4\t10
                            5\t0
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o CROSS JOIN LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) l WHERE c = 0 ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t0
                            4\t0
                            5\t0
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o CROSS JOIN LATERAL (
                        (SELECT count() c FROM a WHERE a.x = o.k LIMIT 1)
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t2
                            2\t0
                            2\t1
                            3\t1
                            3\t2
                            4\t0
                            4\t1
                            5\t0
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o CROSS JOIN LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k AND a.v = o.id
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t1
                            2\t0
                            2\t0
                            3\t0
                            3\t2
                            4\t0
                            4\t1
                            5\t0
                            5\t0
                            """);
        });
    }

    @Test
    public void testLateralSetOperationEmptyInputAggregateBranches() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count(v) c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT sum(w) c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t7
                            2\tnull
                            2\t1
                            3\t0
                            3\t17
                            4\t0
                            4\t3
                            5\tnull
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT min(v) c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT count() + 1 c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t2
                            2\t1
                            2\t5
                            3\tnull
                            3\t3
                            4\tnull
                            4\t2
                            5\tnull
                            5\t1
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT coalesce(sum(v), -1) c FROM a WHERE a.x = o.k
                        UNION
                        SELECT count(w) c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            2\t0
                            2\t5
                            3\t-1
                            3\t2
                            4\t-1
                            4\t1
                            5\t-1
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c, n FROM o, LATERAL (
                        SELECT count() c, min(v) n FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT count() c, sum(w) n FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c, n
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\tn
                            1\t1\t7
                            1\t2\t1
                            2\t0\tnull
                            2\t1\t5
                            3\t1\tnull
                            3\t2\t17
                            4\t0\tnull
                            4\t1\t3
                            5\t0\tnull
                            5\t0\tnull
                            """);
        });
    }

    @Test
    public void testLateralSetOperationMixedCountAndRowBranches() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            final String rowsAndCount = """
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT w - 3 c FROM b WHERE b.y = o.id
                        %s
                        SELECT count() c FROM a WHERE a.x = o.k
                    ) ORDER BY o.id, c
                    """;
            assertQuery(rowsAndCount.formatted("UNION ALL"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t4
                            2\t1
                            3\t1
                            3\t5
                            3\t6
                            4\t0
                            4\t0
                            5\t0
                            """);
            assertQuery(rowsAndCount.formatted("UNION"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t4
                            2\t1
                            3\t1
                            3\t5
                            3\t6
                            4\t0
                            5\t0
                            """);
            assertQuery(rowsAndCount.formatted("EXCEPT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t4
                            3\t5
                            3\t6
                            """);
            assertQuery(rowsAndCount.formatted("INTERSECT"))
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            4\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT w c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            2\t1
                            3\t1
                            3\t8
                            3\t9
                            4\t0
                            4\t3
                            5\t0
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT 42 c FROM long_sequence(1)
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t42
                            2\t1
                            2\t42
                            3\t1
                            3\t42
                            4\t0
                            4\t42
                            5\t0
                            5\t42
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o, LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k GROUP BY a.v
                        UNION ALL
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t1
                            1\t1
                            2\t0
                            2\t1
                            3\t1
                            3\t2
                            4\t1
                            5\t0
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillLeftJoinKeepsOuterRowWithEmptyBody() throws Exception {
        // Outer row 2 starts after every lt row, so its lateral body is empty. LEFT JOIN
        // LATERAL must keep that outer row with NULLs while row 1 still gets its gap row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z'), (2, '2024-01-02T00:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lt VALUES ('a', 1.0, '2024-01-01T00:10:00Z'), ('b', 2.0, '2024-01-01T02:10:00Z')");

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o LEFT JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(NULL)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T01:00:00.000000Z\tnull
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            2\t\tnull
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillNoneLeavesRowsUnfilled() throws Exception {
        // FILL(NONE) under the same LATEST ON ranking: SampleByBinder plans no fill for
        // NONE, as outside LATERAL. No gap row, no fill node.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lt VALUES ('a', 1.0, '2024-01-01T00:10:00Z'), ('b', 2.0, '2024-01-01T02:10:00Z')");

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(NONE)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: _latest_rn=1")
                    .withPlanNotContaining("Sample By Fill")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillNullKeepsGapRows() throws Exception {
        // LATEST ON with a non-equality correlation becomes a per-outer-row row_number
        // ranking (CorrelatedChainRewriter), a window and a filter below the SAMPLE BY.
        // The fill SampleByBinder planned above the aggregate must keep every gap row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lt VALUES ('a', 1.0, '2024-01-01T00:10:00Z'), ('b', 2.0, '2024-01-01T02:10:00Z')");

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(NULL)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T01:00:00.000000Z\tnull
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillSkipsOuterRowWithEmptyBody() throws Exception {
        // Outer row 2 starts after every lt row, so its lateral body is empty and the
        // inner join drops it. Row 1 must still get its gap row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z'), (2, '2024-01-02T00:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lt VALUES ('a', 1.0, '2024-01-01T00:10:00Z'), ('b', 2.0, '2024-01-01T02:10:00Z')");

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(NULL)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T01:00:00.000000Z\tnull
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillUnderOuterGroupBy() throws Exception {
        // An outer GROUP BY over the lateral join must still see the inner gap row
        // (3 rows for id 1, not 2): the fill belongs to the lateral body's query block
        // and survives under an outer aggregate. The SampleByFill*Test classes pin the
        // outer GROUP BY shapes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lt VALUES ('a', 1.0, '2024-01-01T00:10:00Z'), ('b', 2.0, '2024-01-01T02:10:00Z')");

            assertQuery("""
                    SELECT id, count() AS n FROM (
                      SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                        SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                        LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(NULL)) x)
                    GROUP BY id ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tn
                            1\t3
                            """);
        });
    }

    @Test
    public void testLateralLatestOnSampleByFillValueAndPrevTwoOuterRows() throws Exception {
        // Same fallback as testLateralLatestOnSampleByFillNullKeepsGapRows, with two outer
        // rows and the value and PREV fill modes. Each fill must match the rows the same
        // LATERAL body returns without LATEST ON. Those rows follow the keyed fill grid
        // of the decorrelated query: the outer row is a group key, so every key gets
        // every bucket between the global first and last bucket, which is why outer row
        // 2 also gets the 00:00 and 01:00 buckets that precede its own start_ts. That is
        // master's behaviour for the body without LATEST ON too; this test pins only
        // that the fallback matches it, not that a per-outer-row grid would be wrong.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO o VALUES (1, '2023-12-31T00:00:00Z', '2024-01-01T00:00:00Z'), (2, '2024-01-01T01:00:00Z', '2024-01-01T00:00:00Z')");
            execute("CREATE TABLE lt (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO lt VALUES
                    ('a', 1.0, '2024-01-01T00:10:00Z'),
                    ('b', 2.0, '2024-01-01T02:10:00Z'),
                    ('c', 3.0, '2024-01-01T04:10:00Z')
                    """);

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(0)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T01:00:00.000000Z\t0.0
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            1\t2024-01-01T03:00:00.000000Z\t0.0
                            1\t2024-01-01T04:00:00.000000Z\t3.0
                            2\t2024-01-01T00:00:00.000000Z\t0.0
                            2\t2024-01-01T01:00:00.000000Z\t0.0
                            2\t2024-01-01T02:00:00.000000Z\t2.0
                            2\t2024-01-01T03:00:00.000000Z\t0.0
                            2\t2024-01-01T04:00:00.000000Z\t3.0
                            """);

            assertQuery("""
                    SELECT o.id, x.ts, x.val FROM o JOIN LATERAL (
                      SELECT ts, avg(val) AS val FROM lt WHERE ts > o.start_ts
                      LATEST ON ts PARTITION BY k SAMPLE BY 1h FILL(PREV)) x
                    ORDER BY o.id, x.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Filter filter: _latest_rn=1")
                    .returns("""
                            id\tts\tval
                            1\t2024-01-01T00:00:00.000000Z\t1.0
                            1\t2024-01-01T01:00:00.000000Z\t1.0
                            1\t2024-01-01T02:00:00.000000Z\t2.0
                            1\t2024-01-01T03:00:00.000000Z\t2.0
                            1\t2024-01-01T04:00:00.000000Z\t3.0
                            2\t2024-01-01T00:00:00.000000Z\tnull
                            2\t2024-01-01T01:00:00.000000Z\tnull
                            2\t2024-01-01T02:00:00.000000Z\t2.0
                            2\t2024-01-01T03:00:00.000000Z\t2.0
                            2\t2024-01-01T04:00:00.000000Z\t3.0
                            """);
        });
    }

    @Test
    public void testLateralLimitDescendingBindVariableBoundsMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            final String secondAndThird = """
                    k\tv
                    null\t8
                    1\t11
                    1\t12
                    2\t21
                    """;
            final String firstThree = """
                    k\tv
                    null\t7
                    null\t8
                    1\t10
                    1\t11
                    1\t12
                    2\t20
                    2\t21
                    3\t30
                    """;
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(limitBounds("descending bounds", secondAndThird, 3, 1));
            cases.add(limitBounds("ascending bounds", secondAndThird, 1, 3));
            cases.add(limitBounds("equal bounds", "k\tv\n", 2, 2));
            cases.add(limitBounds("descending bounds down to zero", firstThree, 3, 0));
            cases.add(limitBounds("NULL first bound", firstThree, Numbers.LONG_NULL, 3));
            cases.add(limitBounds("NULL second bound", "k\tv\n", 3, Numbers.LONG_NULL));
            cases.add(limitBounds("NULL bounds", "k\tv\n", Numbers.LONG_NULL, Numbers.LONG_NULL));
            cases.add(limitBounds("descending bounds again", secondAndThird, 3, 1));
            assertLateralBodyMatchesOracle("SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT :lo, :hi", cases);

            final ObjList<BindVarTuple> constantFirstCases = new ObjList<>();
            constantFirstCases.add(limitBounds("second bound below the first", secondAndThird, 0, 1));
            constantFirstCases.add(limitBounds("second bound above the first", "k\tv\n1\t13\n", 0, 5));
            constantFirstCases.add(limitBounds("NULL second bound", "k\tv\n", 0, Numbers.LONG_NULL));
            assertLateralBodyMatchesOracle("SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT 3, :hi", constantFirstCases);

            bindVariableService.setLong("lo", 3);
            bindVariableService.setLong("hi", 1);
            assertQuery("SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT :lo, :hi) l ON true")
                    .noLeakCheck()
                    .assertsPlanContaining("Filter filter: (least[LONG]([coalesce(:lo::long,0L),:hi::long])<__lateral_rn"
                            + " and greatest[LONG]([coalesce(:lo::long,0L),:hi::long])>=__lateral_rn)");
        });
    }

    @Test
    public void testLateralLimitDescendingConstantBoundsMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            final String secondAndThird = """
                    k\tv
                    null\t8
                    1\t11
                    1\t12
                    2\t21
                    """;
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 3, 1", secondAndThird);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 1, 3", secondAndThird);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 2, 2", "k\tv\n");
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 3, 0", """
                    k\tv
                    null\t7
                    null\t8
                    1\t10
                    1\t11
                    1\t12
                    2\t20
                    2\t21
                    3\t30
                    """);
            assertQuery("SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT 3, 1) l ON true")
                    .noLeakCheck()
                    .assertsPlanContaining("Filter filter: (1L<__lateral_rn and 3L>=__lateral_rn)");
        });
    }

    @Test
    public void testLateralLimitDescendingOuterColumnBoundsMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            assertLateralBodyMatchesOracle("SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT t1.k + 1, 1", """
                    k\tv
                    null\t7
                    1\t11
                    2\t21
                    """);
            assertLateralBodyMatchesOracle("SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT 3, t1.k - 1", """
                    k\tv
                    1\t10
                    1\t11
                    1\t12
                    2\t21
                    """);
            assertLateralBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT 1, t1.k - 1", """
                    k\tv
                    1\t4
                    """);
        });
    }

    @Test
    public void testLateralLimitDescendingScalarBoundsMatchOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            final String counts = """
                    k\tv
                    null\t2
                    1\t4
                    2\t2
                    3\t1
                    4\t0
                    """;
            final String maxima = """
                    k\tv
                    null\t8
                    1\t13
                    2\t21
                    3\t30
                    4\tnull
                    """;
            assertLateralScalarBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT 1, 0", counts);
            assertLateralScalarBodyMatchesOracle("SELECT max(v) v FROM t2 WHERE t2.k = t1.k LIMIT 1, 0", maxima);
            assertLateralScalarBodyMatchesOracle("SELECT c * 2 v FROM (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT 1, 0)", """
                    k\tv
                    null\t4
                    1\t8
                    2\t4
                    3\t2
                    4\t0
                    """);
            assertLateralScalarBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT 3, 1", "k\tv\n");
            assertLateralScalarBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT 2, 2", "k\tv\n");
            assertLateralScalarBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT 1, 3", "k\tv\n");

            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(limitBounds("descending bounds down to zero", counts, 1, 0));
            cases.add(limitBounds("descending bounds", "k\tv\n", 3, 1));
            cases.add(limitBounds("ascending bounds", counts, 0, 1));
            cases.add(limitBounds("NULL second bound", "k\tv\n", 1, Numbers.LONG_NULL));
            cases.add(limitBounds("NULL bounds", "k\tv\n", Numbers.LONG_NULL, Numbers.LONG_NULL));
            cases.add(limitBounds("descending bounds down to zero again", counts, 3, 0));
            assertLateralBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT :lo, :hi", cases);

            final ObjList<BindVarTuple> lateralCases = new ObjList<>();
            lateralCases.add(limitBounds("NULL first bound reads 0", counts, Numbers.LONG_NULL, 1));
            lateralCases.add(limitBounds("NULL first bound reads 0 up to 0", "k\tv\n", Numbers.LONG_NULL, 0));
            lateralCases.add(BindVarTuple.fails("negative second bound", "negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]",
                    bindVariableService -> {
                        bindVariableService.setLong("lo", 1);
                        bindVariableService.setLong("hi", -1);
                    }));
            lateralCases.add(BindVarTuple.fails("negative first bound", "negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]",
                    bindVariableService -> {
                        bindVariableService.setLong("lo", -1);
                        bindVariableService.setLong("hi", 0);
                    }));
            assertQuery(lateralBodyQuery("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT :lo, :hi")).noLeakCheck().assertBinds(lateralCases);
        });
    }

    @Test
    public void testLateralLimitNullFirstBoundMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            final String firstThree = """
                    k\tv
                    null\t7
                    null\t8
                    1\t10
                    1\t11
                    1\t13
                    2\t20
                    2\t21
                    3\t30
                    """;
            bindVariableService.setLong("lo", Numbers.LONG_NULL);
            bindVariableService.setLong("hi", 3);
            for (String limit : new String[]{"LIMIT NULL::LONG, 3", "LIMIT :lo, :hi"}) {
                final String body = "SELECT v FROM t2 WHERE t2.k = t1.k " + limit;
                assertQuery(lateralBodyQuery(body)).noLeakCheck().expectSize().returns(firstThree);
                assertQuery(lateralBodyOracle(body)).noLeakCheck().sizeMayVary().returns(firstThree);
            }
        });
    }

    @Test
    public void testLateralLimitNullSecondBoundMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            createLimitOracleTables();
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -2, NULL::LONG", """
                    k\tv
                    1\t10
                    1\t11
                    """);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 3, NULL::LONG", "k\tv\n");
            assertLateralScalarBodyMatchesOracle("SELECT count() v FROM t2 WHERE t2.k = t1.k LIMIT -1, NULL::LONG", "k\tv\n");
        });
    }

    @Test
    public void testLateralLimitOuterColumnCheckedPerOuterRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3), (NULL), (4)");
            execute("CREATE TABLE t2 (k INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10), (1, 11), (2, 20), (2, 21), (3, 30), (0, 1), (0, 2), (NULL, 7)");

            final String cross = "SELECT t1.k, l.v FROM t1 CROSS JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT t1.k - 1) l ORDER BY t1.k, l.v";
            final String left = "SELECT t1.k, l.v FROM t1 LEFT JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT t1.k - 1) l ON true ORDER BY t1.k, l.v";
            assertQuery(cross)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            null\t7
                            2\t20
                            3\t30
                            """);
            assertQuery(left)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            null\t7
                            1\tnull
                            2\t20
                            3\t30
                            4\tnull
                            """);
            assertQuery("SELECT t1.k, l.v FROM t1 CROSS JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT t1.k - 1) l")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.__qdb_outer_ref__0_k=t1.k
                                    Async Filter workers: 1
                                      filter: __lateral_limit(k-1,0L)>=0
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                    Hash
                                        SelectedRecord
                                            Filter filter: coalesce(k-1,9223372036854775807L)>=__lateral_rn
                                                CachedWindowLight
                                                  orderedFunctions: [[v] => [row_number() over (partition by [k])]]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                            """);

            execute("INSERT INTO t1 VALUES (0)");
            assertQuery(cross).noLeakCheck().failsWith("negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
            assertQuery(left).noLeakCheck().failsWith("negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
        });
    }

    // A negative LIMIT keeps the last rows of each outer row's body; over a scalar count
    // it keeps the single row. An uncorrelated body and a non-lateral LIMIT apply it as is.
    @Test
    public void testLateralNegativeLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t2
                            2\t1
                            3\t0
                            """);
            assertQuery("SELECT t1.k, l.x FROM t1 LEFT JOIN LATERAL (SELECT t2.k x FROM t2 WHERE t2.k = t1.k LIMIT -1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t1
                            2\t2
                            3\tnull
                            """);
            assertQuery("SELECT t1.k, l.x FROM t1 LEFT JOIN LATERAL (SELECT t2.k x FROM t2 LIMIT -1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tx
                            1\t2
                            2\t2
                            3\t2
                            """);
            assertQuery("SELECT k FROM t2 LIMIT -1").noLeakCheck().expectSize().returns("""
                    k
                    2
                    """);
        });
    }

    // Every case keeps, per outer row, the rows the same body keeps for the outer value as a
    // literal; the outer key 4 has no inner rows and the NULL key matches the NULL inner rows.
    @Test
    public void testLateralNegativeLimitMatchesOracle() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3), (NULL), (4)");
            execute("CREATE TABLE t2 (k INT, v INT)");
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10), (1, 13), (1, 11), (1, 12), (2, 21), (2, 20), (3, 30), (NULL, 7), (NULL, 8)
                    """);

            assertQuery("SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT -2) l ON true")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: l.__qdb_outer_ref__0_k=t1.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t1
                                    Hash
                                        SelectedRecord
                                            Filter filter: -2L<__lateral_rn-__lateral_count
                                                CachedWindowLight
                                                  orderedFunctions: [[v] => [row_number() over (partition by [k])]]
                                                  unorderedFunctions: [count(*) over (partition by [k])]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                            """);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -2", """
                    k\tv
                    null\t7
                    null\t8
                    1\t12
                    1\t13
                    2\t20
                    2\t21
                    3\t30
                    """);
            final String lastButOne = """
                    k\tv
                    null\t7
                    1\t11
                    1\t12
                    2\t20
                    """;
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -3, -1", lastButOne);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -1, -3", lastButOne);
            final String innerRows = """
                    k\tv
                    1\t11
                    1\t12
                    """;
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT 1, -1", innerRows);
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -0", "k\tv\n");
            assertLateralLimitMatchesOracle("ORDER BY v LIMIT -100", """
                    k\tv
                    null\t7
                    null\t8
                    1\t10
                    1\t11
                    1\t12
                    1\t13
                    2\t20
                    2\t21
                    3\t30
                    """);
            assertLateralLimitMatchesOracle("LIMIT -2", """
                    k\tv
                    null\t7
                    null\t8
                    1\t11
                    1\t12
                    2\t20
                    2\t21
                    3\t30
                    """);

            bindVariableService.setLong("lo", 1);
            assertQuery("SELECT t1.k, l.v FROM t1 JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT :lo, -1) l ON true ORDER BY t1.k, l.v")
                    .noLeakCheck()
                    .returns(innerRows);
            assertQuery("SELECT t1.k, l.v FROM t1 LEFT JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k ORDER BY v LIMIT -3, -1) l ON true ORDER BY t1.k, l.v")
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            null\t7
                            1\t11
                            1\t12
                            2\t20
                            3\tnull
                            4\tnull
                            """);
            assertQuery("SELECT t1.k, l.v FROM t1 LEFT JOIN LATERAL (SELECT v FROM t2 WHERE t2.k = t1.k LIMIT -2) l ON true ORDER BY t1.k, l.v")
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            null\t7
                            null\t8
                            1\t11
                            1\t12
                            2\t20
                            2\t21
                            3\t30
                            4\tnull
                            """);
        });
    }

    @Test
    public void testLateralNegativeLimitRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1, 0)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1)");

            final String negativePositive = "SELECT t1.k, l.x FROM t1 JOIN LATERAL (SELECT k x FROM t2 WHERE t2.k = t1.k LIMIT -1, 2) l ON true";
            assertException(negativePositive, negativePositive.indexOf("-1"), "LIMIT <negative>, <positive> is not allowed");
            final String countNegativePositive = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1, 2) l ON true";
            assertException(countNegativePositive, countNegativePositive.indexOf("-1"), "LIMIT <negative>, <positive> is not allowed");
            final String nonConstantUpper = "SELECT t1.k, l.x FROM t1 JOIN LATERAL (SELECT k x FROM t2 WHERE t2.k = t1.k LIMIT -2, t1.n) l ON true";
            assertException(nonConstantUpper, nonConstantUpper.indexOf("t1.n"),
                    "negative LIMIT with a non-constant upper bound is not supported in a correlated lateral sub-query");
        });
    }

    // The single row of a scalar count over N = 1 rows: LIMIT -1 keeps it, with 0 where
    // nothing matches, and LIMIT -2, -1 drops it. The step guard folds to a constant and
    // the body ranks nothing.
    @Test
    public void testLateralNegativeLimitScalarCount() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            final String counts = """
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """;
            assertQuery("SELECT t1.k, l.c FROM t1 CROSS JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1) l ORDER BY t1.k")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [k]
                                VirtualRecord
                                  functions: [t1.k,coalesce(l.c,0L)]
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k=t1.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: true workers: 1
                                                  keys: [k]
                                                  values: [count(*)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                            """)
                    .returns(counts);
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns(counts);
            assertQuery("SELECT t1.k, l.c FROM t1 CROSS JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -2, -1) l ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("k\tc\n");
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -2, -1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
        });
    }

    @Test
    public void testLateralRequiresSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            assertQuery("SELECT * FROM orders o JOIN LATERAL trades t")
                    .fails(36, "LATERAL requires a subquery");
        });
    }

    // A LIMIT BELOW the aggregate caps the counted input; it can never drop the
    // aggregate row, so the count must degrade to 0, not NULL, and the guard
    // must not include it.
    @Test
    public void testLateralScalarCountBelowAggregateLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM (SELECT k FROM t2 WHERE t2.k = t1.k LIMIT :m) z) l "
                    + "ON true ORDER BY t1.k";

            // emptied input still aggregates to a 0 row - never NULL
            bindVariableService.setLong("m", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t0
                    2\t0
                    3\t0
                    """);

            bindVariableService.setLong("m", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t1
                    2\t1
                    3\t0
                    """);

            // compile-time constant below the aggregate folds the same way
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM (SELECT k FROM t2 WHERE t2.k = t1.k LIMIT 0) z) l "
                    + "ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t0
                            2\t0
                            3\t0
                            """);

            // an outer-column LIMIT below the aggregate needs no guard, so it is
            // supported: each outer row caps its own counted input (k-1 rows)
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM (SELECT k FROM t2 WHERE t2.k = t1.k LIMIT t1.k - 1) z) l "
                    + "ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t0
                            2\t1
                            3\t0
                            """);
        });
    }

    // Same below-aggregate LIMIT, per-side-eligible shape: the chain LIMIT
    // disqualifies per-side push and the fallback applies it per outer row
    // beneath the count.
    @Test
    public void testLateralScalarCountBelowAggregateLimitPerSideShape() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM ("
                    + "   SELECT t2.k FROM t2 JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k LIMIT :m"
                    + " ) z) l ON true ORDER BY t1.k";

            bindVariableService.setLong("m", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t0
                    2\t0
                    3\t0
                    """);

            bindVariableService.setLong("m", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t1
                    2\t1
                    3\t0
                    """);
        });
    }

    // A bind variable is only runtime-constant: a cached plan may be re-executed with a
    // different value, so whether the aggregate row survives the LIMIT cannot be folded
    // at compile time. It is emitted as a SQL guard and re-evaluated per execution.
    @Test
    public void testLateralScalarCountBindVariableLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true ORDER BY t1.k";

            // row-preserving value: no-match outer row must still yield 0
            bindVariableService.setLong("lim", 2);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            // LIMIT 0 empties the body, so NULL - and this must be observed on the SAME
            // statement, proving the decision is not baked into the compiled plan
            bindVariableService.setLong("lim", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\tnull
                    2\tnull
                    3\tnull
                    """);

            // and back again, to rule out a one-way latch
            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);
        });
    }

    @Test
    public void testLateralScalarCountBindVariableLimitCachedPlan() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok(
                    "limit keeps the aggregate row",
                    "k\tc\n1\t2\n2\t1\n3\t0\n",
                    bindVariableService -> bindVariableService.setLong("lim", 2)
            ));
            cases.add(BindVarTuple.ok(
                    "limit drops the aggregate row",
                    "k\tc\n1\tnull\n2\tnull\n3\tnull\n",
                    bindVariableService -> bindVariableService.setLong("lim", 0)
            ));
            cases.add(BindVarTuple.ok(
                    "limit keeps the aggregate row again",
                    "k\tc\n1\t2\n2\t1\n3\t0\n",
                    bindVariableService -> bindVariableService.setLong("lim", 1)
            ));

            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .assertBinds(cases);

            final ObjList<BindVarTuple> outerWhereCases = new ObjList<>();
            outerWhereCases.add(BindVarTuple.ok(
                    "outer WHERE keeps the unmatched group",
                    "k\n3\n",
                    bindVariableService -> bindVariableService.setLong("lim", 2)
            ));
            outerWhereCases.add(BindVarTuple.ok(
                    "outer WHERE drops NULL counts",
                    "k\n",
                    bindVariableService -> bindVariableService.setLong("lim", 0)
            ));
            outerWhereCases.add(BindVarTuple.ok(
                    "outer WHERE keeps the unmatched group again",
                    "k\n3\n",
                    bindVariableService -> bindVariableService.setLong("lim", 1)
            ));

            assertQuery("SELECT t1.k FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true "
                    + "WHERE l.c = 0 ORDER BY t1.k")
                    .noLeakCheck()
                    .assertBinds(outerWhereCases);
        });
    }

    @Test
    public void testLateralScalarCountBindVariableLimitNegativeRejected() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            execute("CREATE TABLE t3 (k INT, v INT)");
            execute("INSERT INTO t3 VALUES (1, 10), (1, 20), (2, 30)");

            final ObjList<BindVarTuple> countCases = new ObjList<>();
            countCases.add(BindVarTuple.ok(
                    "positive limit keeps the aggregate row",
                    "k\tc\n1\t2\n2\t1\n3\t0\n",
                    bindVariableService -> bindVariableService.setLong("lim", 2)
            ));
            countCases.add(BindVarTuple.fails(
                    "negative limit is rejected at run time",
                    "negative LIMIT is not supported in a correlated lateral sub-query",
                    bindVariableService -> bindVariableService.setLong("lim", -1)
            ));
            countCases.add(BindVarTuple.ok(
                    "the factory survives the rejection",
                    "k\tc\n1\t2\n2\t1\n3\t0\n",
                    bindVariableService -> bindVariableService.setLong("lim", 1)
            ));
            countCases.add(BindVarTuple.ok(
                    "null limit keeps the aggregate row",
                    "k\tc\n1\t2\n2\t1\n3\t0\n",
                    bindVariableService -> bindVariableService.setLong("lim", Numbers.LONG_NULL)
            ));

            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .assertBinds(countCases);

            final ObjList<BindVarTuple> rowCases = new ObjList<>();
            rowCases.add(BindVarTuple.ok(
                    "positive limit keeps the first row per key",
                    "k\tv\n1\t10\n2\t30\n",
                    bindVariableService -> bindVariableService.setLong("lim", 1)
            ));
            rowCases.add(BindVarTuple.fails(
                    "negative limit is rejected at run time",
                    "negative LIMIT is not supported in a correlated lateral sub-query",
                    bindVariableService -> bindVariableService.setLong("lim", -1)
            ));
            rowCases.add(BindVarTuple.ok(
                    "the factory survives the rejection",
                    "k\tv\n1\t10\n1\t20\n2\t30\n",
                    bindVariableService -> bindVariableService.setLong("lim", 2)
            ));

            assertQuery("SELECT t1.k, l.v FROM t1 JOIN LATERAL "
                    + "(SELECT v FROM t3 WHERE t3.k = t1.k ORDER BY v LIMIT :lim) l ORDER BY t1.k, l.v")
                    .noLeakCheck()
                    .assertBinds(rowCases);
        });
    }

    // An outer WHERE over the compensated count hoists into the carrier scope with
    // the same run-time guard the column materializes with: when the bind-variable
    // LIMIT empties the body, the predicate judges NULL, not an unguarded 0.
    @Test
    public void testLateralScalarCountBindVariableLimitOuterWhere() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            String sql = "SELECT t1.k FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT :lim) l ON true "
                    + "WHERE l.c = 0 ORDER BY t1.k";

            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k
                    3
                    """);

            // LIMIT 0 empties the body: every count is NULL and NULL = 0 keeps no row
            bindVariableService.setLong("lim", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k
                    """);

            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k
                    3
                    """);
        });
    }

    // The count layer's OWN LIMIT on a per-side-push-eligible body (correlation
    // only inside a join branch, uncorrelated main chain). Per-side push cannot
    // key the chain per outer row, so a chain LIMIT disqualifies it and the body
    // takes the general path, which partitions the LIMIT per outer row and
    // guards the coalesce(count, 0) compensation.
    @Test
    public void testLateralScalarCountChainBindVarLimitPerSideShape() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k "
                    + " LIMIT :m) l ON true ORDER BY t1.k";

            // row-preserving value: every outer row keeps its own count, and the
            // no-match outer row yields 0, not NULL
            bindVariableService.setLong("m", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            // LIMIT 0 empties the body per outer row, so NULL - observed on the
            // SAME statement, proving the guard is not baked into the cached plan
            bindVariableService.setLong("m", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\tnull
                    2\tnull
                    3\tnull
                    """);

            // and back again, to rule out a one-way latch
            bindVariableService.setLong("m", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            // compile-time decidable values fold without a guard on the same shape
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k "
                    + " LIMIT 1) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t2
                            2\t1
                            3\t0
                            """);
            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k "
                    + " LIMIT 0) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
        });
    }

    // Two-sided runtime LIMIT on the count layer of a per-side-push-eligible
    // body: the guard mirrors the row_number filter at row 1, so lo >= 1 drops
    // the single aggregate row and NULL survives.
    @Test
    public void testLateralScalarCountChainTwoSidedBindVarLimitPerSideShape() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k) s ON s.k = t2.k "
                    + " LIMIT :lo,:hi) l ON true ORDER BY t1.k";

            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            // (lo, hi] = (1, 2] skips the single aggregate row -> NULL, on the
            // same statement
            bindVariableService.setLong("lo", 1);
            bindVariableService.setLong("hi", 2);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\tnull
                    2\tnull
                    3\tnull
                    """);

            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);
        });
    }

    // A LIMIT on a join branch INSIDE the lateral body never drops the aggregate
    // row, so it must not produce an outer NULL guard. The count layer's own rows
    // are limited by the branch, but count() over an empty join still returns 0.
    // Per-side push path: INNER branch, uncorrelated main chain.
    @Test
    public void testLateralScalarCountJoinBranchBindVarLimitPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT :n) s ON s.k = t2.k"
                    + ") l ON true ORDER BY t1.k";

            bindVariableService.setLong("n", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            // emptying the BRANCH empties the join, but the aggregate row survives:
            // count() = 0, never NULL; same statement, so a leaked guard baked into
            // the cached plan would flip the whole column here
            bindVariableService.setLong("n", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t0
                    2\t0
                    3\t0
                    """);
        });
    }

    // Two-sided branch LIMIT with lo=1: drops the branch's first row, but the
    // aggregate row above the join is untouched.
    @Test
    public void testLateralScalarCountJoinBranchTwoSidedBindVarLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (1), (2)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " LEFT JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT :lo,:hi) s ON s.k = t2.k "
                    + " WHERE t2.k = t1.k) l ON true ORDER BY t1.k";

            bindVariableService.setLong("lo", 1);
            bindVariableService.setLong("hi", 2);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    """);
        });
    }

    // Join-branch push path: LEFT branch plus correlated main-chain WHERE.
    @Test
    public void testLateralScalarCountLeftJoinBranchBindVarLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " LEFT JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT :n) s ON s.k = t2.k "
                    + " WHERE t2.k = t1.k) l ON true ORDER BY t1.k";

            // LEFT branch: emptying it must not change the count of t2 rows
            bindVariableService.setLong("n", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);

            bindVariableService.setLong("n", 2);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);
        });
    }

    // An outer-column LIMIT on a NON-count join branch inside a scalar count body limits
    // the branch per outer row.
    @Test
    public void testLateralScalarCountNonCountBranchOuterColumnLimitSupported() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1,1), (2,1), (3,1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " LEFT JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT t1.n) s ON s.k = t2.k "
                    + " WHERE t2.k = t1.k) l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    // Regression: a row-preserving LIMIT must keep the coalesce(count, 0) compensation
    // so a no-match outer row still yields 0 rather than NULL. Covers non-literal forms
    // (1+1, abs(1)) which the head revision silently dropped the compensation for.
    @Test
    public void testLateralScalarCountNonLiteralPositiveLimitKeepsCoalesce() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            for (String limit : new String[]{"LIMIT 1", "LIMIT 2", "LIMIT 1+1", "LIMIT abs(1)", "LIMIT 0,1", ""}) {
                assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                        + "(SELECT count() c FROM t2 WHERE t2.k = t1.k " + limit + ") l ON true ORDER BY t1.k")
                        .noLeakCheck()
                        .returns("""
                                k\tc
                                1\t2
                                2\t1
                                3\t0
                                """);
            }
        });
    }

    @Test
    public void testLateralScalarCountOuterColumnLimitExpressionWrapperFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1, 2), (2, 1), (3, 1), (4, 0)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2), (4)");

            assertQuery("""
                    SELECT t1.k, l.v
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT v
                        FROM (
                            SELECT count(*) + 2 AS v
                            FROM t2
                            WHERE t2.k = t1.k
                        ) counted
                        LIMIT t1.n
                    ) l ON true
                    ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            1\t4
                            2\t3
                            3\t2
                            4\tnull
                            """);

            assertQuery("""
                    SELECT t1.k, l.v
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT v
                        FROM (
                            SELECT count(*) + 2 AS v
                            FROM t2
                            WHERE t2.k = t1.k
                        ) counted
                        LIMIT t1.n
                    ) l
                    ORDER BY t1.k
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            1\t4
                            2\t3
                            3\t2
                            """);

            assertQuery("""
                    SELECT t1.k, l.v
                    FROM t1
                    JOIN LATERAL (
                        SELECT v
                        FROM (
                            SELECT count(*) + 2 AS v
                            FROM t2
                            WHERE t2.k = t1.k
                        ) counted
                        LIMIT t1.n
                    ) l ON true
                    ORDER BY t1.k
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            1\t4
                            2\t3
                            3\t2
                            """);
        });
    }

    @Test
    public void testLateralScalarCountExpressionOuterColumnLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1, 2), (2, 1), (3, 1), (4, 0)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2), (4)");

            final String bareBody = "SELECT count(*) + 2 AS v FROM t2 WHERE t2.k = t1.k LIMIT t1.n";
            final String wrappedBody = "SELECT v FROM (SELECT count(*) + 2 AS v FROM t2 WHERE t2.k = t1.k) counted LIMIT t1.n";
            final String leftExpected = """
                    k\tv
                    1\t4
                    2\t3
                    3\t2
                    4\tnull
                    """;
            final String crossExpected = """
                    k\tv
                    1\t4
                    2\t3
                    3\t2
                    """;
            assertQuery("SELECT t1.k, l.v FROM t1 LEFT JOIN LATERAL (" + bareBody + ") l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns(leftExpected);
            assertQuery("SELECT t1.k, l.v FROM t1 LEFT JOIN LATERAL (" + wrappedBody + ") l ON true ORDER BY t1.k")
                    .noLeakCheck()
                    .returns(leftExpected);
            assertQuery("SELECT t1.k, l.v FROM t1 CROSS JOIN LATERAL (" + bareBody + ") l ORDER BY t1.k")
                    .noLeakCheck()
                    .returns(crossExpected);
            assertQuery("SELECT t1.k, l.v FROM t1 CROSS JOIN LATERAL (" + wrappedBody + ") l ORDER BY t1.k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(crossExpected);
        });
    }

    // A LIMIT reading an outer column over a scalar count: the count's row exists for an
    // outer row when its LIMIT keeps rank 1 (a NULL LIMIT keeps it), and reads 0 where
    // nothing matches. t2 holds k = 0 rows no outer row has, whose LIMIT t1.k - 1 would be
    // negative; the step guard evaluates the LIMIT per outer row only.
    @Test
    public void testLateralScalarCountOuterColumnLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n INT)");
            execute("INSERT INTO t1 VALUES (1, 0), (1, 1), (2, 2), (2, NULL), (3, 1), (3, 0), (NULL, 1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2), (0), (0), (NULL)");

            final String keptRows = """
                    k\tn\tc
                    null\t1\t1
                    1\t1\t2
                    2\tnull\t1
                    2\t2\t1
                    3\t1\t0
                    """;
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 CROSS JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) l ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(keptRows);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(keptRows);
            final String leftRows = """
                    k\tn\tc
                    null\t1\t1
                    1\t0\tnull
                    1\t1\t2
                    2\tnull\t1
                    2\t2\t1
                    3\t0\tnull
                    3\t1\t0
                    """;
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(leftRows);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT c FROM (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) x) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(leftRows);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) l ON l.c < 2 ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            null\t1\t1
                            1\t0\tnull
                            1\t1\tnull
                            2\tnull\t1
                            2\t2\t1
                            3\t0\tnull
                            3\t1\t0
                            """);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() + 1 c FROM t2 WHERE t2.k = t1.k LIMIT t1.n) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            null\t1\t2
                            1\t0\tnull
                            1\t1\t3
                            2\tnull\t2
                            2\t2\t2
                            3\t0\tnull
                            3\t1\t1
                            """);

            final String leftKeyRows = """
                    k\tn\tc
                    null\t1\t1
                    1\t0\tnull
                    1\t1\tnull
                    2\tnull\t1
                    2\t2\t1
                    3\t0\t0
                    3\t1\t0
                    """;
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.k - 1) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [k, n]
                                VirtualRecord
                                  functions: [t1.k,t1.n,case([__lateral_limit(t1.k-1,9223372036854775807L)>=1,coalesce(l.c,0L),nullL])]
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k=t1.k
                                      filter: true
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t1
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: true workers: 1
                                                  keys: [k]
                                                  values: [count(*)]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                            """)
                    .returns(leftKeyRows);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 LEFT JOIN LATERAL (SELECT c FROM (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.k - 1) x) l ON true ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(leftKeyRows);
            final String crossKeyRows = """
                    k\tn\tc
                    null\t1\t1
                    2\tnull\t1
                    2\t2\t1
                    3\t0\t0
                    3\t1\t0
                    """;
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 CROSS JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.k - 1) l ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .returns(crossKeyRows);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 CROSS JOIN LATERAL (SELECT c FROM (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT t1.k - 1) x) l ORDER BY t1.k, t1.n")
                    .noLeakCheck()
                    .expectSize()
                    .returns(crossKeyRows);
            assertQuery("SELECT t1.k, t1.n, l.x FROM t1 LEFT JOIN LATERAL (SELECT t2.k x FROM t2 WHERE t2.k = t1.k ORDER BY t2.k LIMIT t1.n) l ON true ORDER BY t1.k, t1.n, l.x")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tx
                            null\t1\tnull
                            1\t0\tnull
                            1\t1\t1
                            2\tnull\t2
                            2\t2\t2
                            3\t0\tnull
                            3\t1\tnull
                            """);
        });
    }

    // An INNER LATERAL keyed on the count joins the count's row before its LIMIT applies: a
    // LIMIT that drops the row drops the outer row even where the key matches.
    @Test
    public void testLateralScalarCountOuterColumnLimitKeyedInner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, n LONG)");
            execute("INSERT INTO t1 VALUES (1, 2), (2, 1)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT 2 - t1.n) l ON l.c = t1.n ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            2\t1\t1
                            """);
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT 0) l ON l.c = t1.n ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("k\tn\tc\n");
            assertQuery("SELECT t1.k, t1.n, l.c FROM t1 JOIN LATERAL (SELECT count() c FROM t2 WHERE t2.k = t1.k LIMIT -1) l ON l.c = t1.n ORDER BY t1.k")
                    .noLeakCheck()
                    .returns("""
                            k\tn\tc
                            1\t2\t2
                            2\t1\t1
                            """);
        });
    }

    // The count layer's OWN LIMIT and a branch LIMIT together: the outer guard
    // must reflect the count layer's LIMIT (:m=0 drops the aggregate row -> NULL),
    // not be displaced by the branch-local one.
    @Test
    public void testLateralScalarCountOwnLimitWithJoinBranchLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " LEFT JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT :n) s ON s.k = t2.k "
                    + " WHERE t2.k = t1.k LIMIT :m) l ON true ORDER BY t1.k";

            // LIMIT 0 on the count layer drops the aggregate row: NULL for every
            // outer row, regardless of the branch's LIMIT
            bindVariableService.setLong("m", 0);
            bindVariableService.setLong("n", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\tnull
                    2\tnull
                    3\tnull
                    """);

            bindVariableService.setLong("m", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);
        });
    }

    // A step after the lateral reads the count before the projection over the join: through its key, its ON
    // condition, a WHERE that becomes its key or as an outer column of its own body. The count reads 0 for the outer
    // rows NULL and 7, which nothing matches, so they join the q row with n = 0.
    @Test
    public void testLateralScalarCountReadByLaterStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ok INT)");
            execute("INSERT INTO o VALUES (1), (2), (3), (NULL), (7)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1), (1), (2), (3), (5)");
            execute("CREATE TABLE q (n LONG, qk INT)");
            execute("INSERT INTO q VALUES (0, 7), (1, 1), (2, 2), (9, 9)");

            final String matched = """
                    ok\tc\tqk
                    null\t0\t7
                    1\t2\t2
                    2\t1\t1
                    3\t1\t1
                    7\t0\t7
                    """;
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b JOIN q ON q.n = b.c ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns(matched);
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b CROSS JOIN q WHERE q.n = b.c ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns(matched);
            assertQuery("SELECT o.ok, b.c, z.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b CROSS JOIN LATERAL (SELECT qk FROM q WHERE q.n = b.c) z ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns(matched);
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b LEFT JOIN q ON q.n = b.c AND q.qk > 1 ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns("""
                            ok\tc\tqk
                            null\t0\t7
                            1\t2\t2
                            2\t1\tnull
                            3\t1\tnull
                            7\t0\t7
                            """);
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b LEFT JOIN q ON q.n <= b.c AND q.qk = 7 ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns("""
                            ok\tc\tqk
                            null\t0\t7
                            1\t2\t7
                            2\t1\t7
                            3\t1\t7
                            7\t0\t7
                            """);
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b JOIN q ON q.n < b.c + 1 ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns("""
                            ok\tc\tqk
                            null\t0\t7
                            1\t2\t1
                            1\t2\t2
                            1\t2\t7
                            2\t1\t1
                            2\t1\t7
                            3\t1\t1
                            3\t1\t7
                            7\t0\t7
                            """);

            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b JOIN q ON q.qk = o.ok")
                    .noLeakCheck()
                    .assertsPlan("""
                            VirtualRecord
                              functions: [o.ok,coalesce(b.c,0L),q.qk]
                                Hash Join Light
                                  condition: q.qk=o.ok
                                    Hash Left Outer Join Light
                                      condition: b.__qdb_outer_ref__0_ok=o.ok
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
                                                        Frame forward scan on: i
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: q
                            """);
            assertQuery("SELECT o.ok, b.c, q.qk FROM o CROSS JOIN LATERAL (SELECT count() c FROM i WHERE k = o.ok) b JOIN q ON q.qk = o.ok ORDER BY 1")
                    .noLeakCheck()
                    .returns("""
                            ok\tc\tqk
                            1\t2\t1
                            2\t1\t2
                            7\t0\t7
                            """);
        });
    }

    // A limit that provably removes the single aggregate row must NOT be
    // compensated - NULL fill is the correct answer there.
    @Test
    public void testLateralScalarCountRowDroppingLimitYieldsNull() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");

            for (String limit : new String[]{"LIMIT 0", "LIMIT 1-1", "LIMIT 1,2"}) {
                assertQuery("SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                        + "(SELECT count() c FROM t2 WHERE t2.k = t1.k " + limit + ") l ON true ORDER BY t1.k")
                        .noLeakCheck()
                        .returns("""
                                k\tc
                                1\tnull
                                2\tnull
                                3\tnull
                                """);
            }
        });
    }

    // Two correlated branches with independent bind-variable LIMITs. Neither guard
    // may escape onto the outer count; the asymmetric bind sets would expose a
    // last-branch-wins leak ((:n1,:n2)=(1,0) nulls, (0,1) coincidentally passes).
    @Test
    public void testLateralScalarCountTwoJoinBranchesBindVarLimitsPerSide() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2), (3)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1), (1), (2)");
            createT3("(1), (2), (3)");
            execute("CREATE TABLE t4 (k INT)");
            execute("INSERT INTO t4 VALUES (1), (2), (3)");

            String sql = "SELECT t1.k, l.c FROM t1 LEFT JOIN LATERAL "
                    + "(SELECT count() c FROM t2 "
                    + " JOIN (SELECT k FROM t3 WHERE t3.k = t1.k LIMIT :n1) s1 ON s1.k = t2.k"
                    + " JOIN (SELECT k FROM t4 WHERE t4.k = t1.k LIMIT :n2) s2 ON s2.k = t2.k"
                    + ") l ON true ORDER BY t1.k";

            bindVariableService.setLong("n1", 0);
            bindVariableService.setLong("n2", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t0
                    2\t0
                    3\t0
                    """);

            bindVariableService.setLong("n1", 1);
            bindVariableService.setLong("n2", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t0
                    2\t0
                    3\t0
                    """);

            bindVariableService.setLong("n1", 1);
            bindVariableService.setLong("n2", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    k\tc
                    1\t2
                    2\t1
                    3\t0
                    """);
        });
    }

    @Test
    public void testLateralScalarExpressionsOverNoRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);
            final String body = """
                    SELECT coalesce(sum(qty), -1) s, coalesce(max(qty), 0) mx, CASE WHEN sum(qty) IS NULL THEN 'none' ELSE 'some' END tag,
                        sum(qty) + 1 inc, count() + coalesce(min(qty), 100) cm
                    FROM trades WHERE order_id = o.id""";
            final String expected = """
                    id\ts\tmx\ttag\tinc\tcm
                    1\t30\t20\tsome\t31\t12
                    2\t30\t30\tsome\t31\t31
                    3\t-1\t0\tnone\tnull\t100
                    """;
            for (String join : new String[]{"CROSS JOIN LATERAL (" + body + ")", "LEFT JOIN LATERAL (" + body + ")", "CROSS JOIN LATERAL (" + body + " LIMIT 1)",
                    "CROSS JOIN LATERAL (" + body + " LIMIT o.id)"}) {
                assertQuery("SELECT o.id, sub.s, sub.mx, sub.tag, sub.inc, sub.cm FROM orders o " + join + " sub ORDER BY o.id")
                        .noLeakCheck()
                        .returns(expected);
            }
            assertQuery("SELECT o.id, sub.s, sub.mx, sub.tag, sub.inc, sub.cm FROM orders o LEFT JOIN LATERAL (" + body + ") sub ON sub.s < 0 ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\ts\tmx\ttag\tinc\tcm
                            1\tnull\tnull\t\tnull\tnull
                            2\tnull\tnull\t\tnull\tnull
                            3\t-1\t0\tnone\tnull\t100
                            """);
            for (String join : new String[]{"CROSS", "LEFT"}) {
                assertQuery("SELECT o.id, sub.s, sub.n, sub.mx FROM orders o " + join + " JOIN LATERAL ("
                        + "SELECT x.s, y.n, y.mx FROM (SELECT coalesce(sum(qty), -1) s FROM trades WHERE order_id = o.id) x "
                        + "CROSS JOIN (SELECT count() n, coalesce(max(qty), 0) mx FROM trades WHERE order_id = o.id) y"
                        + ") sub ORDER BY o.id")
                        .noLeakCheck()
                        .expectSize(join.equals("CROSS"))
                        .returns("""
                                id\ts\tn\tmx
                                1\t30\t2\t20
                                2\t30\t1\t30
                                3\t-1\t0\t0
                                """);
            }
        });
    }

    // Test LATERAL keyword as standalone (LATERAL (subquery) alias — no JOIN keyword)
    @Test
    public void testLateralStandalone() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t10.0
                            2\t20.0
                            """);
        });
    }

    // Test LATERAL with unsupported join type (RIGHT JOIN LATERAL)
    @Test
    public void testLateralUnsupportedJoinType() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES (1, 1, '2024-01-01T00:30:00.000000Z')");

            assertQuery("""
                    SELECT * FROM orders o
                    RIGHT JOIN LATERAL (SELECT * FROM trades WHERE order_id = o.id) t
                    """)
                    .fails(34, "LATERAL is only supported with INNER, LEFT, or CROSS joins");
        });
    }

    @Test
    public void testLateralWithCorrelatedJoinModelSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_outer (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_a (oid INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_b (oid INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_outer VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_a VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_b VALUES
                    (1, 100, '2024-01-01T00:10:00.000000Z'),
                    (2, 200, '2024-01-01T01:10:00.000000Z')
                    """);

            // Both sides of the JOIN inside the lateral subquery have correlated references
            assertQuery("""
                    SELECT o.id, sub.val, sub.qty
                    FROM t_outer o
                    JOIN LATERAL (
                        SELECT a.val, b.qty
                        FROM (SELECT val FROM t_a WHERE t_a.oid = o.id) a
                        CROSS JOIN (SELECT qty FROM t_b WHERE t_b.oid = o.id) b
                    ) sub ON true
                    ORDER BY o.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval\tqty
                            1\t10\t100
                            1\t20\t100
                            2\t30\t200
                            """);
        });
    }

    @Test
    public void testLateralWithCorrelatedLeftJoinCriteria() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_outer (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_left (id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_right (id INT, ref_id INT, info STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_outer VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_left VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (3, 30, '2024-01-01T02:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_right VALUES
                    (1, 1, 'info_a', '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 'info_b', '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.val, sub.info
                    FROM t_outer o
                    JOIN LATERAL (
                        SELECT l.val, r.info
                        FROM t_left l
                        LEFT JOIN t_right r ON l.id = r.ref_id AND r.id = o.id
                        WHERE l.id = o.id
                    ) sub ON true
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval\tinfo
                            1\t10\tinfo_a
                            2\t20\tinfo_b
                            """);
        });
    }

    @Test
    public void testLateralWithUnionAllBuckets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z'),
                    (4, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 25.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 40.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 15.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z'),
                    (6, 3, 29.0, '2024-01-01T02:10:00.000000Z'),
                    (7, 3, 30.0, '2024-01-01T02:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty, t.bucket
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, 'small' AS bucket FROM trades
                            WHERE order_id = o.id AND qty < 30
                        UNION ALL
                        SELECT qty, 'large' AS bucket FROM trades
                            WHERE order_id = o.id AND qty >= 30
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tbucket
                            1\t10.0\tsmall
                            1\t25.0\tsmall
                            1\t40.0\tlarge
                            2\t15.0\tsmall
                            2\t50.0\tlarge
                            3\t29.0\tsmall
                            3\t30.0\tlarge
                            """);
        });
    }

    @Test
    public void testLateralWithUnionAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_outer (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_data (oid INT, val INT, src STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_outer VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_data VALUES
                    (1, 10, 'A', '2024-01-01T00:10:00.000000Z'),
                    (1, 20, 'A', '2024-01-01T00:20:00.000000Z'),
                    (1, 30, 'A', '2024-01-01T00:30:00.000000Z'),
                    (1, 40, 'B', '2024-01-01T00:40:00.000000Z'),
                    (1, 50, 'B', '2024-01-01T00:50:00.000000Z'),
                    (2, 60, 'A', '2024-01-01T01:10:00.000000Z'),
                    (2, 70, 'B', '2024-01-01T01:20:00.000000Z'),
                    (2, 80, 'B', '2024-01-01T01:30:00.000000Z')
                    """);

            // UNION branches with LIMIT
            assertQuery("""
                    SELECT o.id, sub.val
                    FROM t_outer o
                    JOIN LATERAL (
                        (SELECT val FROM t_data WHERE oid = o.id AND src = 'A' ORDER BY val LIMIT 1)
                        UNION ALL
                        (SELECT val FROM t_data WHERE oid = o.id AND src = 'B' ORDER BY val LIMIT 1)
                    ) sub ON true
                    ORDER BY o.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10
                            1\t40
                            2\t60
                            2\t70
                            """);
        });
    }

    @Test
    public void testLateralWithUnionDeepAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (x INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (x INT, b INT, cat STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (1, 100, 'A', '2024-01-01T00:10:00.000000Z'),
                    (1, 200, 'B', '2024-01-01T00:20:00.000000Z'),
                    (2, 300, 'A', '2024-01-01T01:10:00.000000Z'),
                    (2, 400, 'A', '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.x, sub.val FROM t1
                    CROSS JOIN LATERAL (
                        SELECT a AS val FROM t2 WHERE t2.x = t1.x
                        UNION ALL
                        SELECT total FROM (
                            SELECT sum(b) AS total FROM t3 WHERE t3.x = t1.x GROUP BY cat
                        ) agg WHERE agg.total > 100
                    ) sub
                    ORDER BY t1.x, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tval
                            1\t10
                            1\t200
                            2\t20
                            2\t700
                            """);
        });
    }

    // UNION branch with deeper nesting: correlated ref inside a subquery within a UNION branch
    @Test
    public void testLateralWithUnionDeepNesting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (x INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (x INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (1, 100, '2024-01-01T00:10:00.000000Z'),
                    (2, 200, '2024-01-01T01:10:00.000000Z'),
                    (2, 300, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.x, sub.val FROM t1
                    CROSS JOIN LATERAL (
                        SELECT sum(a) AS val FROM t2 WHERE t2.x = t1.x
                        UNION ALL
                        SELECT s FROM (
                            SELECT sum(b) AS s FROM t3 WHERE t3.x = t1.x
                        ) nested_sub
                    ) sub
                    ORDER BY t1.x, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tval
                            1\t30
                            1\t100
                            2\t30
                            2\t500
                            """);
        });
    }

    @Test
    public void testLateralWithUnionOnNonJoinLayer() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_outer (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_data (oid INT, val INT, src STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_outer VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t_data VALUES
                    (1, 10, 'A', '2024-01-01T00:10:00.000000Z'),
                    (1, 20, 'B', '2024-01-01T00:20:00.000000Z'),
                    (2, 30, 'A', '2024-01-01T01:10:00.000000Z'),
                    (2, 40, 'B', '2024-01-01T01:20:00.000000Z')
                    """);

            // UNION on a non-join layer (wrapped in a SELECT)
            assertQuery("""
                    SELECT o.id, sub.val
                    FROM t_outer o
                    JOIN LATERAL (
                        SELECT val FROM (
                            SELECT val FROM t_data WHERE oid = o.id AND src = 'A'
                            UNION ALL
                            SELECT val FROM t_data WHERE oid = o.id AND src = 'B'
                        )
                    ) sub ON true
                    ORDER BY o.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10
                            1\t20
                            2\t30
                            2\t40
                            """);
        });
    }

    @Test
    public void testLeftLateralApproxCountDistinctZeroOnNoMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fills (order_id INT, venue_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 10, '2024-01-01T00:30:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.venues
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT approx_count_distinct(venue_id) AS venues
                        FROM fills
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tvenues
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCoalesceSumBodyCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.s
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT coalesce(sum(qty), 0) AS s FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t30
                            2\t30
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            2\t3
                            3\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.c, sub.d
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS c, count(*) + 2 AS d
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\td
                            1\t2\t4
                            2\t1\t3
                            3\t0\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic * 10 AS scaled
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY sub.arithmetic, o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tscaled
                            3\t20
                            2\t30
                            1\t40
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticAggregateOverInnerLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT)");
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("INSERT INTO t1 VALUES (1)");
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS v
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS c FROM trades WHERE order_id = o.id
                        ) s
                        WHERE t1.k = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t3
                            2\t2
                            3\t2
                            """);
        });
    }

    // bind variables are captured by compensation templates, so the projection
    // remains compensated on unmatched rows
    @Test
    public void testLeftLateralCountArithmeticBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            bindVariableService.clear();
            bindVariableService.setLong(0, 2L);
            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + $1 AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t4
                            2\t3
                            3\t2
                            """);

            bindVariableService.clear();
            bindVariableService.setLong(0, 0L);
            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.cnt = $1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticConstantColumnCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, venue SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'LSE', '2024-01-01T00:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.c, sub.z, sub.oid
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS c, 5 AS z, o.id AS oid FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tz\toid
                            1\t1\t5\t1
                            2\t0\t5\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticDistinctConsumer() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT DISTINCT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            2\t3
                            3\t2
                            """);

            assertQuery("""
                    SELECT DISTINCT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t1
                            3\t0
                            """);

            assertQuery("""
                    SELECT DISTINCT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c.* FROM (
                            SELECT count(*) AS cnt
                            FROM trades
                            WHERE order_id = o.id
                        ) c
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticFilteredByParent() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic = 2
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.cnt = 0
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticGroupByOrderByQualified() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT sub.arithmetic, count(*) AS n
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    GROUP BY sub.arithmetic
                    ORDER BY sub.arithmetic
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            arithmetic\tn
                            2\t1
                            3\t1
                            4\t1
                            """);

            assertQuery("""
                    SELECT sub.arithmetic AS va, count(*) AS n
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    GROUP BY sub.arithmetic
                    ORDER BY sub.arithmetic DESC
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            va\tn
                            4\t1
                            3\t1
                            2\t1
                            """);

            assertQuery("""
                    SELECT sub.cnt, count(*) AS n
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    GROUP BY sub.cnt
                    ORDER BY sub.cnt
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            cnt\tn
                            0\t1
                            1\t1
                            2\t1
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY sub.arithmetic, o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            2\t3
                            1\t4
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticImplicitKeyNotCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, venue SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'LSE', '2024-01-01T00:10:00.000000Z')
                    """);

            // the body groups by venue, so an unmatched outer row yields no inner row at all
            assertQuery("""
                    SELECT o.id, sub.k, sub.c
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT venue AS k, count(*) + 2 AS c FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tk\tc
                            1\tLSE\t3
                            2\t\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.k, sub.c
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT venue AS k, approx_count_distinct(order_id) AS c FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tk\tc
                            1\tLSE\t1
                            2\t\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.c
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS c FROM trades WHERE order_id = o.id SAMPLE BY 1h
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t3
                            2\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticInCte() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    WITH w AS (
                        SELECT o.id AS id, sub.arithmetic AS v
                        FROM orders o
                        LEFT JOIN LATERAL (
                            SELECT count(*) + 2 AS arithmetic
                            FROM trades
                            WHERE order_id = o.id
                        ) sub
                    )
                    SELECT * FROM w ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t4
                            2\t3
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticMixedAggregates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.mixed
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + sum(qty) AS mixed
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tmixed
                            1\t32
                            2\t41
                            3\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.val
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT CASE WHEN count() = 0 THEN 2 ELSE sum(qty) END AS val
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t30
                            2\t40
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticMultipleJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE fills (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("INSERT INTO fills VALUES (1, '2024-01-01T00:10:00.000000Z')");

            assertQuery("""
                    SELECT o.id, s1.v, s2.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS v FROM trades WHERE order_id = o.id
                    ) s1
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 5 AS v FROM fills WHERE order_id = o.id
                    ) s2
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tv1
                            1\t4\t6
                            2\t3\t5
                            3\t2\t5
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticNegativeGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT sum(qty) + 1 AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .withPlanNotContaining("coalesce")
                    .returns("""
                            id\tv
                            1\t31
                            2\t41
                            3\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS v
                        FROM trades
                        WHERE order_id = o.id
                        LIMIT 0
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS v
                        FROM trades
                        WHERE order_id = o.id
                        GROUP BY order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t4
                            2\t3
                            3\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticNestedBodyDoesNotExplode() throws Exception {
        // Each level reads the level below twice; without the memoization the server runs with, a row would evaluate
        // the count 2^24 times.
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, venue SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'LSE', '2024-01-01T00:10:00.000000Z')
                    """);

            StringBuilder body = new StringBuilder("SELECT count(*) AS v0 FROM trades WHERE order_id = o.id");
            for (int i = 1; i <= 24; i++) {
                body.insert(0, "SELECT v" + (i - 1) + " + v" + (i - 1) + " AS v" + i + " FROM (").append(')');
            }
            assertQuery("SELECT o.id, sub.v24 FROM orders o LEFT JOIN LATERAL (" + body + ") sub ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tv24
                            1\t16777216
                            2\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticOnRejectsRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1)");

            assertQuery("""
                    SELECT t1.k, l.v
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS v
                        FROM t2
                        WHERE t2.k = t1.k
                    ) l ON l.v > 2
                    ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            1\t3
                            2\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticOrderByOnlyNotCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT 10 - count(*) AS inv
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY sub.inv, o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            3
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.val
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) * 10 + o.id AS val
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t21
                            2\t12
                            3\t3
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticRenamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic AS foo
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tfoo
                            1\t4
                            2\t3
                            3\t2
                            """);

            assertQuery("""
                    SELECT sub.arithmetic AS v, count(*) AS n
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    GROUP BY sub.arithmetic
                    ORDER BY v
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            v\tn
                            2\t1
                            3\t1
                            4\t1
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticRepeatedLeaf() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + count(*) AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .withPlanContaining("values: [count(*)]")
                    .returns("""
                            id\tv
                            1\t4
                            2\t2
                            3\t0
                            """);
        });
    }

    // A CROSS JOIN over a provably one-row relation above the aggregate keeps the
    // count row; the carrier column threads through the join-layer projection.
    @Test
    public void testLeftLateralCountArithmeticSingleRowJoinBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT)");
            execute("CREATE TABLE trades (order_id INT)");
            execute("INSERT INTO orders VALUES (1), (3)");
            execute("INSERT INTO trades VALUES (1)");

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c * 2 AS v
                        FROM (SELECT count(*) AS c FROM trades WHERE order_id = o.id) a
                        CROSS JOIN (SELECT 1 AS one) b
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t2
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticSumWithOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + sum(qty + o.id) AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t34
                            2\t43
                            3\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticUnaliased() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    )
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            2\t3
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticUnionConsumer() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    UNION ALL
                    SELECT o.id + 10, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            2\t3
                            3\t2
                            11\t4
                            12\t3
                            13\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    UNION
                    SELECT 99, 0 FROM long_sequence(1)
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t1
                            3\t0
                            99\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWhereAliasShadow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, x INT)");
            execute("INSERT INTO t1 VALUES (1, 10), (2, 1), (3, 1)");
            execute("CREATE TABLE t2 (id INT, y INT)");
            execute("INSERT INTO t2 VALUES (1, 1), (2, 10), (3, 10)");
            execute("CREATE TABLE t3 (id INT)");
            execute("INSERT INTO t3 VALUES (1), (2)");

            assertQuery("""
                    SELECT t2.y AS x, sub.cnt
                    FROM t1
                    JOIN t2 ON t2.id = t1.id
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t3
                        WHERE t3.id = t1.id
                    ) sub
                    WHERE sub.cnt = 0 OR x > 5
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            x\tcnt
                            1\t1
                            10\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWhereMemoizesCarrier() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '1970-01-01T00:00:00.000000Z'),
                    (2, '1970-01-01T00:00:00.000001Z'),
                    (3, '1970-01-01T00:00:00.000002Z')
                    """);
            execute("CREATE TABLE trades (order_id INT)");

            final String sql = """
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + test_timestamp_counter(o.ts)::long AS v
                        FROM trades
                        WHERE order_id = o.id
                        LIMIT :lim
                    ) sub
                    WHERE sub.v >= 0 AND sub.v >= 0
                    ORDER BY o.id
                    """;

            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().assertsPlanContaining(
                    "Filter filter: (v>=0 and v>=0)",
                    "memoize(case([__lateral_limit(:lim"
            );
            try (RecordCursorFactory factory = select(sql)) {
                TestTimestampCounterFactory.COUNTER.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("id\tv\n1\t0\n2\t1\n3\t2\n", cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(3, TestTimestampCounterFactory.COUNTER.get());

                bindVariableService.setLong("lim", 0);
                TestTimestampCounterFactory.COUNTER.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("id\tv\n", cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(0, TestTimestampCounterFactory.COUNTER.get());

                bindVariableService.setLong("lim", 1);
                TestTimestampCounterFactory.COUNTER.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("id\tv\n1\t0\n2\t1\n3\t2\n", cursor, factory.getMetadata(), true);
                }
                Assert.assertEquals(3, TestTimestampCounterFactory.COUNTER.get());
            }
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWhereMixedTerms() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic = 2 OR o.id = 1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            3\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic = 2 AND o.id > 1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic - o.id = -1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic - o.id = 1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            2\t3
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.arithmetic = 2 OR o.ts > '2024-06-01'
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWhereOnlyRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE sub.cnt = 0
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id
                            3
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWhereUnqualified() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    WHERE arithmetic = 2
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("INSERT INTO trades VALUES (1, '2024-01-01T00:10:00.000000Z')");

            assertQuery("""
                    SELECT o.id, sub.*
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t3
                            2\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWildcardRenamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.*
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c.other AS v, c.*
                        FROM (
                            SELECT min(qty) AS other, count(*) + 2 AS v
                            FROM trades
                            WHERE order_id = o.id
                        ) c
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv\tother\tv1
                            1\t10\t10\t4
                            2\t40\t40\t3
                            3\tnull\tnull\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.v1
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c.other AS v, c.*
                        FROM (
                            SELECT min(qty) AS other, count(*) + 2 AS v
                            FROM trades
                            WHERE order_id = o.id
                        ) c
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv1
                            1\t4
                            2\t3
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWrapped() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c + 2 AS arithmetic FROM (
                            SELECT count(*) AS c
                            FROM trades
                            WHERE order_id = o.id
                        )
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic
                            1\t4
                            2\t3
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountArithmeticWrappedSubqueryWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT * FROM (
                        SELECT o.id, sub.cnt
                        FROM orders o
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM trades
                            WHERE order_id = o.id
                        ) sub
                    ) WHERE cnt = 0
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tcnt
                            3\t0
                            """);

            assertQuery("""
                    SELECT * FROM (
                        SELECT o.id, sub.arithmetic
                        FROM orders o
                        LEFT JOIN LATERAL (
                            SELECT count(*) + 2 AS arithmetic
                            FROM trades
                            WHERE order_id = o.id
                        ) sub
                    ) WHERE arithmetic = 2
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tarithmetic
                            3\t2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountCarrierAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT)");
            execute("CREATE TABLE trades (order_id INT)");
            execute("INSERT INTO orders VALUES (1), (2)");
            execute("INSERT INTO trades VALUES (1)");

            assertQuery("""
                    SELECT o.id, sub.arithmetic, sub."__qdb_count_carrier__0"
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic, count(*) AS "__qdb_count_carrier__0"
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic\t__qdb_count_carrier__0
                            1\t3\t1
                            2\t2\t0
                            """);

            assertQuery("""
                    SELECT o.id, sub.arithmetic, sub."__qdb_count_carrier__0"
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT c.arithmetic, c.cnt AS "__qdb_count_carrier__0"
                        FROM (
                            SELECT count(*) + 2 AS arithmetic, count(*) AS cnt
                            FROM trades
                            WHERE order_id = o.id
                        ) c
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tarithmetic\t__qdb_count_carrier__0
                            1\t3\t1
                            2\t2\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountCase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.val
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT CASE WHEN count() = 0 THEN 7 ELSE count() END AS val
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t2
                            2\t1
                            3\t7
                            """);
        });
    }

    @Test
    public void testLeftLateralCountCoalesceWrapped() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.v
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT coalesce(count(*), 5) AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountCompensationRepeatedCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '1970-01-01T00:00:00.000001Z'),
                    (1, '1970-01-01T00:00:00.000002Z'),
                    (2, '1970-01-01T00:00:00.000003Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.later AND NOT sub.later AS never, sub.later OR NOT sub.later AS always, sub.later
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count()::timestamp > (SELECT min(ts) FROM trades) AS later
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tnever\talways\tlater
                            1\tfalse\ttrue\ttrue
                            2\tfalse\ttrue\tfalse
                            3\tfalse\ttrue\tfalse
                            """);
        });
    }

    @Test
    public void testLeftLateralCountCompensationRepeatedDescriptions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            bindVariableService.setLong("bonus", 10);
            assertQuery("""
                    SELECT o.id, sub.v * sub.v + sub.v AS w
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT (count() + :bonus + (2 * 3))::DECIMAL(10, 2) AS v
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tw
                            1\t342.0000
                            2\t306.0000
                            3\t272.0000
                            """);
        });
    }

    @Test
    public void testLeftLateralCountDistinctAndApproxCountDistinctOnRejectsRow() throws Exception {
        assertMemoryLeak(() -> {
            createT1("(1), (2)");
            execute("CREATE TABLE t2 (k INT)");
            execute("INSERT INTO t2 VALUES (1)");

            assertQuery("""
                    SELECT t1.k, l.v
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count_distinct(t2.k) AS v
                        FROM t2
                        WHERE t2.k = t1.k
                    ) l ON true
                    ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tv
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t1.k, l.exact_v, l.approx_v
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count_distinct(t2.k) AS exact_v, approx_count_distinct(t2.k) AS approx_v
                        FROM t2
                        WHERE t2.k = t1.k
                    ) l ON l.exact_v > 0 AND l.approx_v > 0
                    ORDER BY t1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\texact_v\tapprox_v
                            1\t1\t1
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountDistinctArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fills (order_id INT, venue_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 10, '2024-01-01T00:30:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.venues
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count_distinct(venue_id) + 1 AS venues
                        FROM fills
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .withPlanContaining("values: [count_distinct(venue_id)]")
                    .returns("""
                            id\tvenues
                            1\t3
                            2\t2
                            3\t1
                            """);
        });
    }

    @Test
    public void testLeftLateralCountDistinctZeroOnNoMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fills (order_id INT, venue_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 10, '2024-01-01T00:30:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.venues
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count_distinct(venue_id) AS venues
                        FROM fills
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tvenues
                            1\t2
                            2\t1
                            3\t0
                            """);

            assertQuery("""
                    SELECT o.id, sub.venues, sub.total
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count_distinct(venue_id) AS venues, sum(venue_id) AS total
                        FROM fills
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tvenues\ttotal
                            1\t2\t40
                            2\t1\t20
                            3\t0\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountMarkerAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM (
                            SELECT k, 100 + k AS "__qdb_count_marker__1"
                            FROM t1
                        ) t1
                        LEFT JOIN LATERAL (
                            SELECT c.*
                            FROM (
                                SELECT count(*) + t0.a AS val
                                FROM t2
                                WHERE t2.x = t0.a
                            ) c
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	val
                            1	3
                            2	2
                            """);
        });
    }

    @Test
    public void testLeftLateralCountMarkerAliasCollisionFromWildcardSibling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_tab (id INT)");
            execute("INSERT INTO outer_tab VALUES (1), (2)");
            execute("CREATE TABLE inner_tab (id INT)");
            execute("INSERT INTO inner_tab VALUES (1)");

            String lateralJoin = """
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT count(*) AS cnt
                            FROM inner_tab i
                            WHERE i.id = o.id
                        ) counted
                        CROSS JOIN (
                            SELECT 701 AS "__qdb_count_marker__0"
                            FROM long_sequence(1)
                        ) sibling
                    ) l ON l.cnt >= 0
                    """;

            assertQuery("SELECT o.id, l.cnt\n" + lateralJoin + "ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("SELECT o.id, l.\"__qdb_count_marker__0\"\n"
                    + lateralJoin
                    + "WHERE o.id = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\t__qdb_count_marker__0
                            1\t701
                            """);
        });
    }

    @Test
    public void testLeftLateralCountMixedPrefixColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fx_trades (timestamp TIMESTAMP, symbol SYMBOL, price DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY");
            execute("""
                    INSERT INTO fx_trades VALUES
                    ('2024-01-01T00:00:00.000000Z', 'EUR/USD', 1.10),
                    ('2024-01-01T01:00:00.000000Z', 'EUR/USD', 1.20),
                    ('2024-01-01T02:00:00.000000Z', 'GBP/USD', 1.30)
                    """);

            assertQuery("""
                    SELECT timestamp, t.symbol, price, c FROM fx_trades t
                    LEFT JOIN LATERAL (
                        SELECT count() c FROM fx_trades
                        WHERE symbol = t.symbol AND price > (t.price * 1.01)
                    ) u
                    ORDER BY timestamp
                    """)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            timestamp\tsymbol\tprice\tc
                            2024-01-01T00:00:00.000000Z\tEUR/USD\t1.1\t1
                            2024-01-01T01:00:00.000000Z\tEUR/USD\t1.2\t0
                            2024-01-01T02:00:00.000000Z\tGBP/USD\t1.3\t0
                            """);

            assertQuery("""
                    SELECT timestamp, t.symbol, price, c FROM fx_trades t
                    LEFT JOIN LATERAL (
                        SELECT count() c FROM fx_trades
                        WHERE symbol = t.symbol AND price > (t.price * 1.01)
                    )
                    ORDER BY timestamp
                    """)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            timestamp\tsymbol\tprice\tc
                            2024-01-01T00:00:00.000000Z\tEUR/USD\t1.1\t1
                            2024-01-01T01:00:00.000000Z\tEUR/USD\t1.2\t0
                            2024-01-01T02:00:00.000000Z\tGBP/USD\t1.3\t0
                            """);

            assertQuery("""
                    SELECT timestamp, t.symbol, price, u.symbol, c FROM fx_trades t
                    LEFT JOIN LATERAL (
                        SELECT symbol, count() c FROM fx_trades
                        WHERE symbol = t.symbol AND price > (t.price * 1.01)
                    ) u
                    ORDER BY timestamp
                    """)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .noRandomAccess()
                    .returns("""
                            timestamp\tsymbol\tprice\tsymbol1\tc
                            2024-01-01T00:00:00.000000Z\tEUR/USD\t1.1\tEUR/USD\t1
                            2024-01-01T01:00:00.000000Z\tEUR/USD\t1.2\t\tnull
                            2024-01-01T02:00:00.000000Z\tGBP/USD\t1.3\t\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralCountQuotedDottedAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub."c.dot"
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS "c.dot"
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc.dot
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    // Every column of a scalar aggregate body takes its empty-group value for an
    // unmatched outer row, not just the bare count (#7460).
    @Test
    public void testLeftLateralCountSiblingColumnsCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT)");
            execute("CREATE TABLE trades (order_id INT, qty LONG)");
            execute("INSERT INTO orders VALUES (1), (3)");
            execute("INSERT INTO trades VALUES (1, 10)");

            assertQuery("""
                    SELECT o.id, sub.cnt, sub.tag
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, 'T' AS tag
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\ttag
                            1\t1\tT
                            3\t0\tT
                            """);

            assertQuery("""
                    SELECT o.id, sub.tag, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT 'T' AS tag, count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttag\tcnt
                            1\tT\t1
                            3\tT\t0
                            """);

            assertQuery("""
                    SELECT o.id, sub.cnt, sub.arith
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, count(*) + 2 AS arith
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\tarith
                            1\t1\t3
                            3\t0\t2
                            """);

            assertQuery("""
                    SELECT o.id, sub.cnt, sub.mx
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, max(qty) AS mx
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\tmx
                            1\t1\t10
                            3\t0\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.mx, sub.tag
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT max(qty) AS mx, 'T' AS tag
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tmx\ttag
                            1\t10\tT
                            3\tnull\tT
                            """);
        });
    }

    @Test
    public void testLeftLateralCountWildcardNonTrivialOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_tab (id INT)");
            execute("INSERT INTO outer_tab VALUES (1), (2)");
            execute("CREATE TABLE inner_tab (id INT)");
            execute("INSERT INTO inner_tab VALUES (1)");

            assertQuery("""
                    SELECT o.id, x.c
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT count(*) AS c
                            FROM inner_tab i
                            WHERE i.id = o.id
                        ) counted
                    ) x ON 1 = 1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT o.id, x.c
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT *
                            FROM (
                                SELECT count(*) AS c
                                FROM inner_tab i
                                WHERE i.id = o.id
                            ) counted
                        ) wrapped
                    ) x ON x.c >= 0
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT o.id, x.d
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT c AS d
                            FROM (
                                SELECT *
                                FROM (
                                    SELECT count(*) AS c
                                    FROM inner_tab i
                                    WHERE i.id = o.id
                                ) counted
                            ) passed
                        ) renamed
                    ) x ON 1 = 1
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\td
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testLeftLateralCountWildcardRepeatedStarLayers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_tab (id INT)");
            execute("INSERT INTO outer_tab VALUES (1), (2)");
            execute("CREATE TABLE inner_tab (id INT)");
            execute("INSERT INTO inner_tab VALUES (1)");

            assertQuery("""
                    SELECT o.id, x.c, x.c_plus_one
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT wrapped2.*, wrapped2.*
                        FROM (
                            SELECT wrapped1.*, wrapped1.*
                            FROM (
                                SELECT counted.*, counted.*
                                FROM (
                                    SELECT count(*) AS c, count(*) + 1 AS c_plus_one
                                    FROM inner_tab i
                                    WHERE i.id = o.id
                                ) counted
                            ) wrapped1
                        ) wrapped2
                    ) x ON true
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tc_plus_one
                            1\t1\t2
                            2\t0\t1
                            """);

            assertQuery("""
                    SELECT o.id, x.c, x.c_plus_one
                    FROM outer_tab o
                    LEFT JOIN LATERAL (
                        SELECT *, *
                        FROM (
                            SELECT *, *
                            FROM (
                                SELECT *, *
                                FROM (
                                    SELECT count(*) AS c, count(*) + 1 AS c_plus_one
                                    FROM inner_tab i
                                    WHERE i.id = o.id
                                ) counted
                            ) wrapped1
                        ) wrapped2
                    ) x ON true
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tc_plus_one
                            1\t1\t2
                            2\t0\t1
                            """);
        });
    }

    @Test
    public void testLeftLateralExceptIntersectOverDifferentOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            createSetOperationTables();
            final String equality = """
                    SELECT id, s FROM o LEFT JOIN LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %s
                        SELECT s FROM b WHERE b.y = o.id
                    ) t ON true ORDER BY id, s
                    """;
            assertQuery(equality.formatted("EXCEPT"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t
                            2\tq
                            3\tr
                            4\t
                            """);
            assertQuery(equality.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\tp
                            1\tp
                            2\t
                            3\tp
                            3\tq
                            4\t
                            """);
            final String nonEquality = """
                    SELECT id, s FROM ol o LEFT JOIN LATERAL (
                        SELECT s FROM a WHERE a.x <= o.k
                        %s
                        SELECT s FROM b WHERE b.y > o.id
                    ) t ON true ORDER BY id, s
                    """;
            assertQuery(nonEquality.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t
                            2\t
                            3\tp
                            3\tp
                            3\tp
                            3\tq
                            3\tq
                            3\tr
                            4\t
                            """);
            assertQuery(nonEquality.formatted("INTERSECT"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\tp
                            2\tp
                            2\tq
                            3\t
                            4\t
                            """);
            final String threeBranches = """
                    SELECT id, s FROM o LEFT JOIN LATERAL (
                        SELECT s FROM a WHERE a.x = o.k
                        %1$s
                        SELECT s FROM b WHERE b.y = o.id
                        %1$s
                        SELECT s FROM c WHERE c.z <= o.id
                    ) t ON true ORDER BY id, s
                    """;
            assertQuery(threeBranches.formatted("EXCEPT"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t
                            2\tq
                            3\t
                            4\t
                            """);
            assertQuery(threeBranches.formatted("INTERSECT"))
                    .noLeakCheck()
                    .returns("""
                            id\ts
                            1\t
                            2\t
                            3\tp
                            3\tq
                            4\t
                            """);
        });
    }

    @Test
    public void testLeftLateralLiftedColumnAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2), (3)");
            execute("CREATE TABLE t1 (k INT, x INT)");
            execute("INSERT INTO t1 VALUES (10, 1), (20, 2)");
            // the correlation lifts t1.x above the projection, whose visible column already takes the name x, and whose
            // other aliases take the first names the lifted column would be given next
            assertQuery("""
                    SELECT t0.a, l.x, l."__qdb_lifted_0_x", l."__qdb_lifted_1_x"
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT k AS x, k + 1 AS "__qdb_lifted_0_x", k + 2 AS "__qdb_lifted_1_x"
                        FROM t1
                        WHERE t1.x = t0.a
                    ) l
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	x	__qdb_lifted_0_x	__qdb_lifted_1_x
                            1	10	11	12
                            2	20	21	22
                            3	null	null	null
                            """);
        });
    }

    @Test
    public void testLeftLateralRowMarkerAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");
            execute("CREATE TABLE t3 (y INT)");
            execute("INSERT INTO t3 VALUES (1), (3)");
            // the count of the unmatched row of t3 reads NULL, not 0, by the row marker of the first input, whose name the
            // sub-query aliases; a = 1 counts 2 rows and matches y = 1, and y = 3 matches no row
            assertQuery("""
                    SELECT t0.a, t0."__qdb_row_marker__0", t0."__qdb_row_marker__1", t0."__qdb_row_marker__2", l.n, t3.y
                    FROM (
                        SELECT a, a AS "__qdb_row_marker__0", a AS "__qdb_row_marker__1", a AS "__qdb_row_marker__2"
                        FROM t0
                    ) t0
                    LEFT JOIN LATERAL (SELECT count(*) n FROM t2 WHERE t2.x = t0.a) l
                    RIGHT JOIN t3 ON t0.a = t3.y
                    ORDER BY t3.y
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	__qdb_row_marker__0	__qdb_row_marker__1	__qdb_row_marker__2	n	y
                            1	1	1	1	2	1
                            null	null	null	null	null	3
                            """);
        });
    }

    @Test
    public void testLeftLateralSetOperationCountBranches() throws Exception {
        assertMemoryLeak(() -> {
            createCountSetOperationTables();
            final String equality = """
                    SELECT o.id, c FROM o LEFT JOIN LATERAL (
                        SELECT count() c FROM a WHERE a.x = o.k
                        %s
                        SELECT count() c FROM b WHERE b.y = o.id
                    ) l ORDER BY o.id, c
                    """;
            assertQuery(equality.formatted("UNION ALL"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            1\t2
                            2\t0
                            2\t1
                            3\t1
                            3\t2
                            4\t0
                            4\t1
                            5\t0
                            5\t0
                            """);
            assertQuery(equality.formatted("EXCEPT"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t1
                            3\t1
                            4\t0
                            5\tnull
                            """);
            assertQuery(equality.formatted("INTERSECT"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\t0
                            """);
            final String nonEquality = """
                    SELECT o.id, c FROM o LEFT JOIN LATERAL (
                        SELECT count() c FROM a WHERE a.x > o.k
                        %s
                        SELECT count() c FROM b WHERE b.y < o.id
                    ) l ORDER BY o.id, c
                    """;
            assertQuery(nonEquality.formatted("UNION"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            3\t0
                            3\t1
                            4\t0
                            4\t3
                            5\t0
                            5\t4
                            """);
            assertQuery(nonEquality.formatted("EXCEPT ALL"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\tnull
                            3\t0
                            4\t0
                            5\t0
                            """);
            assertQuery(nonEquality.formatted("INTERSECT ALL"))
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\tnull
                            2\t1
                            3\tnull
                            4\tnull
                            5\tnull
                            """);
            assertQuery("""
                    SELECT o.id, c FROM o LEFT JOIN LATERAL (
                        SELECT sum(v) c FROM a WHERE a.x = o.k
                        UNION ALL
                        SELECT sum(w) c FROM b WHERE b.y = o.id
                    ) l ORDER BY o.id, c
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            1\t7
                            2\tnull
                            2\t5
                            3\tnull
                            3\t17
                            4\tnull
                            4\t3
                            5\tnull
                            5\tnull
                            """);
        });
    }

    @Test
    public void testLeftLateralUnionCountBranchKeepsZeroCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.c
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS c FROM trades WHERE order_id = o.id
                        UNION ALL
                        SELECT 9 AS c FROM trades WHERE order_id = o.id AND 1 = 0
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testLateralCorrelatedUnionCountBranchKeepsZeroCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO o VALUES (1, 1), (4, 4)");
            execute("INSERT INTO t VALUES (1), (1)");
            final String[] joins = {"JOIN", "LEFT JOIN", "CROSS JOIN"};
            final boolean[] isSizeKnown = {true, false, true};
            for (int i = 0; i < joins.length; i++) {
                final String join = joins[i];
                assertQuery("SELECT o.id, l.c FROM o " + join + " LATERAL (" +
                        "SELECT count(*) c FROM t WHERE t.x = o.k UNION ALL SELECT 7L c FROM t WHERE t.x = o.k" +
                        ") l ORDER BY o.id, l.c")
                        .noLeakCheck()
                        .expectSize(isSizeKnown[i])
                        .returns("""
                                id\tc
                                1\t2
                                1\t7
                                1\t7
                                4\t0
                                """);
            }
        });
    }

    @Test
    public void testLateralOuterJoinOverCorrelatedScalarAggregateKeepsUnmatchedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("CREATE TABLE trades (id INT, x INT)");
            execute("CREATE TABLE refunds (id INT, k INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2)");
            execute("INSERT INTO trades VALUES (10, 1)");
            execute("INSERT INTO refunds VALUES (100, 1), (101, 2)");
            final String body = "SELECT t.c, r.id rid FROM (SELECT count(*)::int c FROM trades WHERE x = o.k) t %s refunds r ON t.c = r.k";
            assertQuery("SELECT o.id, l.c, l.rid FROM orders o JOIN LATERAL (" + body.formatted("RIGHT JOIN") + ") l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\trid
                            1\tnull\t101
                            1\t1\t100
                            2\tnull\t100
                            2\tnull\t101
                            """);
            assertQuery("SELECT o.id, l.c, l.rid FROM orders o JOIN LATERAL (" + body.formatted("FULL JOIN") + ") l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\trid
                            1\tnull\t101
                            1\t1\t100
                            2\tnull\t100
                            2\tnull\t101
                            2\t0\tnull
                            """);
            execute("INSERT INTO refunds VALUES (102, 0)");
            assertQuery("SELECT o.id, l.c, l.rid FROM orders o JOIN LATERAL (" + body.formatted("RIGHT JOIN") + ") l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t1\t100
                            2\tnull\t100
                            2\tnull\t101
                            2\t0\t102
                            """);
        });
    }

    @Test
    public void testLeftLateralWithoutOnKeepsOuterRowsOfEmptyUncorrelatedBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE t1 (k INT)");
            for (String on : new String[]{"", " ON true"}) {
                assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT a.k FROM t1 a) l" + on + " ORDER BY o.id")
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\tnull
                                2\tnull
                                """);
            }
            execute("INSERT INTO t1 VALUES (5)");
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT a.k FROM t1 a) l ORDER BY o.id")
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t5
                            2\t5
                            """);
        });
    }

    @Test
    public void testLeftLateralWindowFunctionBodyNotCompensated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.wcnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT wcnt FROM (
                            SELECT count(*) OVER () AS wcnt, cnt FROM (
                                SELECT count(*) AS cnt
                                FROM trades
                                WHERE order_id = o.id
                            )
                        )
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\twcnt
                            1\t1
                            2\t1
                            3\t1
                            """);

            assertQuery("""
                    SELECT o.id, sub.wv
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT wcnt + cnt AS wv FROM (
                            SELECT row_number() OVER () AS wcnt, cnt FROM (
                                SELECT count(*) AS cnt
                                FROM trades
                                WHERE order_id = o.id
                            )
                        )
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\twv
                            1\t3
                            2\t2
                            3\t1
                            """);
        });
    }

    @Test
    public void testLateralDomainKeepsFiltersPlacedOnItsSource() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (i INT)");
            execute("CREATE TABLE x (k INT, v INT)");
            execute("CREATE TABLE y (k INT, c INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("INSERT INTO x VALUES (1, 10), (2, 3), (3, 7)");
            execute("INSERT INTO y VALUES (1, 100), (2, 20), (3, 3), (4, 4)");
            // the WHERE conjunct reaches x only through filter placement, after decorrelation built the domain
            assertQuery("SELECT a.i, x.k, x.v, l.s FROM a CROSS JOIN x JOIN LATERAL (SELECT sum(c) s FROM y WHERE y.k > x.k) l ON true WHERE x.v > 5 ORDER BY a.i, x.k")
                    .withPlan("""
                            Encode sort
                              keys: [i, k]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: l.__qdb_outer_ref__0_k=x.k
                                        Cross Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Async JIT Filter workers: 1
                                              filter: 5<v
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: x
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_k]
                                                  values: [sum(c)]
                                                    Filter filter: __qdb_outer_ref__0.__qdb_outer_ref__0_k<k
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: y
                                                            Async JIT Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_k]
                                                              filter: 5<v
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: x
                            """)
                    .returns("""
                            i\tk\tv\ts
                            1\t1\t10\t27
                            1\t3\t7\t4
                            2\t1\t10\t27
                            2\t3\t7\t4
                            """);
            assertQuery("SELECT * FROM (SELECT x.k, x.v, l.s FROM x CROSS JOIN LATERAL (SELECT sum(c) s FROM y WHERE y.k > x.k) l) WHERE v > 5 ORDER BY k")
                    .withPlanContaining("""
                                                            Async JIT Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_k]
                                                              filter: 5<v
                            """)
                    .returns("""
                            k\tv\ts
                            1\t10\t27
                            3\t7\t4
                            """);
            // a conjunct of the LATERAL body that reads only the outer column joins the one placement moved
            assertQuery("SELECT a.i, x.k, x.v, l.s FROM a CROSS JOIN x JOIN LATERAL (SELECT sum(c) s FROM y WHERE y.k > x.k AND x.k > 1) l ON true WHERE x.v > 5 ORDER BY a.i, x.k")
                    .withPlanContaining("""
                                                            Async JIT Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_k]
                                                              filter: (5<v and 1<k)
                            """)
                    .returns("""
                            i\tk\tv\ts
                            1\t1\t10\tnull
                            1\t3\t7\t4
                            2\t1\t10\tnull
                            2\t3\t7\t4
                            """);
        });
    }

    @Test
    public void testChainedLateralJoinsReadEarlierStepsOnce() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE y (c INT)");
            execute("INSERT INTO x VALUES (1, 1, '2024-01-01'), (2, 3, '2024-01-02')");
            execute("INSERT INTO y VALUES (10), (20)");
            for (int n = 1; n <= 7; n++) {
                final StringBuilder sql = new StringBuilder("SELECT x.k, l").append(n - 1).append(".v FROM")
                        .append(" (SELECT k, a FROM x WHERE test_timestamp_counter(ts) IS NOT NULL) x")
                        .append(" CROSS JOIN LATERAL (SELECT c + x.a v FROM y ORDER BY c LIMIT 1) l0");
                for (int i = 1; i < n; i++) {
                    sql.append(" CROSS JOIN LATERAL (SELECT c + l").append(i - 1).append(".v v FROM y ORDER BY c LIMIT 1) l").append(i);
                }
                // each step adds the smallest c, 10, to the value of the step before it, starting from a
                assertQuery(sql + " ORDER BY 1").noLeakCheck().sizeMayVary()
                        .returns("k\tv\n1\t" + (1 + 10 * n) + "\n2\t" + (3 + 10 * n) + "\n");
                // the domain of each step reads every earlier step through a shared read of its rows, and a copy of x
                printSql("EXPLAIN " + sql);
                final String plan = sink.toString();
                Assert.assertEquals(plan, n * (n - 1) / 2, TestUtils.countOccurrences(plan, "(Shared)"));
                Assert.assertEquals(plan, n + 1, TestUtils.countOccurrences(plan, "Frame forward scan on: x"));
                try (RecordCursorFactory factory = select(sql)) {
                    TestTimestampCounterFactory.COUNTER.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            Assert.assertTrue(cursor.getRecord().getInt(0) > 0);
                        }
                    }
                    Assert.assertEquals(sql.toString(), 2 * (n + 1), TestTimestampCounterFactory.COUNTER.get());
                }
            }
        });
    }

    @Test
    public void testChainedLateralJoinsAfterAsofJoinCopyPrefixOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0 VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, '2024-01-03')");
            execute("INSERT INTO t1 VALUES (10, '2024-01-01'), (20, '2024-01-02T12:00:00.000000Z')");
            final int[] xs = {1, 2, 3};
            final int[] ys = {10, 10, 20};
            for (int n : new int[]{2, 4, 8}) {
                final StringBuilder sql = new StringBuilder("SELECT t0.x, t1.y, l").append(n).append(".c").append(n)
                        .append(" FROM t0 ASOF JOIN t1 CROSS JOIN LATERAL (SELECT count() c1 FROM t0 s WHERE s.x * 10 > t1.y) l1");
                for (int i = 2; i <= n; i++) {
                    sql.append(" CROSS JOIN LATERAL (SELECT count() c").append(i).append(" FROM t0 s WHERE s.x > l")
                            .append(i - 1).append(".c").append(i - 1).append(") l").append(i);
                }
                final StringBuilder expected = new StringBuilder("x\ty\tc").append(n).append('\n');
                for (int r = 0; r < xs.length; r++) {
                    long c = 0;
                    for (int x : xs) {
                        c += x * 10 > ys[r] ? 1 : 0;
                    }
                    for (int i = 2; i <= n; i++) {
                        long next = 0;
                        for (int x : xs) {
                            next += x > c ? 1 : 0;
                        }
                        c = next;
                    }
                    expected.append(xs[r]).append('\t').append(ys[r]).append('\t').append(c).append('\n');
                }
                assertQuery(sql + " ORDER BY 1").noLeakCheck().sizeMayVary().returns(expected);
                // the domain of each step copies t0 ASOF JOIN t1 once and reads each earlier step through a source
                // read; EXPLAIN prints the GROUP BY of the domain of each step but the last twice, once more under the
                // shared cursor the compensation of the step reads
                printSql("EXPLAIN " + sql);
                final String plan = sink.toString();
                Assert.assertEquals(plan, 2 * n, TestUtils.countOccurrences(plan, "Frame forward scan on: t1"));
                Assert.assertEquals(plan, 2 * n, TestUtils.countOccurrences(plan, "AsOf Join"));
                Assert.assertEquals(plan, (n - 1) * (n - 1), TestUtils.countOccurrences(plan, "source: l"));
            }
        });
    }

    @Test
    public void testNestedLateralJoinsExceedPlanCopyBudget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (x INT)");
            execute("INSERT INTO t0 VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, '2024-01-03')");
            execute("INSERT INTO t1 VALUES (0, '2024-01-01'), (1, '2024-01-02T12:00:00.000000Z')");
            execute("INSERT INTO u SELECT x::INT FROM long_sequence(10)");
            final int[] ys = {0, 0, 1};
            String m = "t0";
            String nested = null;
            for (int d = 1; d <= 11; d++) {
                m = "(SELECT l.c x, m.ts FROM " + m + " m ASOF JOIN t1 CROSS JOIN LATERAL (SELECT count() c FROM u WHERE u.x > m.x + t1.y) l)";
                if (d == 3) {
                    nested = "SELECT x FROM " + m + " q ORDER BY ts";
                }
            }
            // each level replaces x with the count of the ten values of u above x plus the y of t1 at or before ts
            final StringBuilder expected = new StringBuilder("x\n");
            for (int r = 0; r < 3; r++) {
                int x = r + 1;
                for (int d = 0; d < 3; d++) {
                    x = Math.max(0, Math.min(10, 10 - x - ys[r]));
                }
                expected.append(x).append('\n');
            }
            assertQuery(nested).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
            // a domain copies the plan of the first input of a prefix that an ASOF JOIN matches by timestamp, so the
            // copies double with each level; the ten inner levels fit the budget and the outermost LATERAL join
            // exceeds it
            final String tooDeep = "SELECT x FROM " + m + " q ORDER BY ts";
            assertException(tooDeep, tooDeep.lastIndexOf("CROSS JOIN LATERAL"), "statement is too complex to plan [copiedPlanNodes=20001, max=20000]");
            assertQuery(nested).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        });
    }

    @Test
    public void testLateralRandomValueEvaluatesOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k FROM long_sequence(50))");
            execute("CREATE TABLE u AS (SELECT (x % 3)::INT k FROM long_sequence(9))");
            execute("CREATE TABLE w AS (SELECT x::INT one FROM long_sequence(1))");
            sqlExecutionContext.setRandom(new Rnd());
            try {
                // u holds three rows of each k in 0, 1 and 2, and none of 3 and 4
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.r, lat.c FROM t LEFT JOIN LATERAL (SELECT count() + rnd_int(1, 100, 0) r, count() c FROM u WHERE u.k = t.k) lat ON lat.r > 50",
                        (id, k, r, c) -> {
                            Assert.assertEquals(r == Numbers.LONG_NULL, c == Numbers.LONG_NULL);
                            if (c != Numbers.LONG_NULL) {
                                Assert.assertTrue(r > 50);
                                Assert.assertEquals(k < 3 ? 3 : 0, c);
                                Assert.assertTrue(r - c >= 1 && r - c <= 100);
                            }
                            return c != Numbers.LONG_NULL;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.r, lat.r + 0 r2 FROM t CROSS JOIN LATERAL (SELECT count() + rnd_int(1, 100, 0) r FROM u WHERE u.k = t.k) lat",
                        (id, k, r, r2) -> {
                            Assert.assertEquals(r, r2);
                            Assert.assertTrue(r - (k < 3 ? 3 : 0) >= 1 && r - (k < 3 ? 3 : 0) <= 100);
                            return r - (k < 3 ? 3 : 0) > 50;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.c, lat.d FROM t LEFT JOIN LATERAL (SELECT count() c, max(u.k)::LONG d FROM u WHERE u.k = t.k) lat ON rnd_int(0, 1, 0) = 1",
                        (id, k, c, d) -> {
                            if (c == Numbers.LONG_NULL) {
                                Assert.assertEquals(Numbers.LONG_NULL, d);
                                return false;
                            }
                            Assert.assertEquals(k < 3 ? 3 : 0, c);
                            Assert.assertEquals(k < 3 ? k : Numbers.LONG_NULL, d);
                            return true;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.r, lat.r2 FROM t LEFT JOIN LATERAL (SELECT a.r, a.r + 0 r2 FROM w CROSS JOIN (SELECT count() + rnd_int(1, 100, 0) r FROM u WHERE u.k = t.k) a) lat ON true",
                        (id, k, r, r2) -> {
                            Assert.assertEquals(r, r2);
                            Assert.assertTrue(r - (k < 3 ? 3 : 0) >= 1 && r - (k < 3 ? 3 : 0) <= 100);
                            return r - (k < 3 ? 3 : 0) > 50;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.c, lat.c c2 FROM t LEFT JOIN LATERAL (SELECT count() c FROM u WHERE u.k = t.k LIMIT t.k * 0 + rnd_int(0, 1, 0)) lat ON true",
                        (id, k, c, c2) -> {
                            Assert.assertEquals(c, c2);
                            if (c != Numbers.LONG_NULL) {
                                Assert.assertEquals(k < 3 ? 3 : 0, c);
                            }
                            return c != Numbers.LONG_NULL;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.r, lat.c FROM t LEFT JOIN LATERAL (SELECT count() + rnd_int(1, 100, 0) r, count() c FROM u WHERE u.k = t.k LIMIT 1) lat ON lat.r > 50",
                        (id, k, r, c) -> {
                            Assert.assertEquals(r == Numbers.LONG_NULL, c == Numbers.LONG_NULL);
                            if (c != Numbers.LONG_NULL) {
                                Assert.assertTrue(r > 50);
                                Assert.assertEquals(k < 3 ? 3 : 0, c);
                                Assert.assertTrue(r - c >= 1 && r - c <= 100);
                            }
                            return c != Numbers.LONG_NULL;
                        }
                );
                assertRandomLateralRows(
                        "SELECT t.id, t.k, lat.c, lat.c c2 FROM t LEFT JOIN LATERAL (SELECT count() c FROM u WHERE u.k = t.k LIMIT 0, t.k * 0 + rnd_int(0, 1, 0)) lat ON true",
                        (id, k, c, c2) -> {
                            Assert.assertEquals(c, c2);
                            if (c != Numbers.LONG_NULL) {
                                Assert.assertEquals(k < 3 ? 3 : 0, c);
                            }
                            return c != Numbers.LONG_NULL;
                        }
                );
                final StringBuilder stable = new StringBuilder("id\tr\tr2\n");
                for (int id = 1; id <= 50; id++) {
                    final int count = id % 5 < 3 ? 3 : 0;
                    stable.append(id).append('\t').append(count).append('\t').append(count).append('\n');
                }
                assertQuery("SELECT t.id, lat.r, lat.r2 FROM t LEFT JOIN LATERAL (SELECT a.r, a.r + 0 r2 FROM w CROSS JOIN (SELECT count() r FROM u WHERE u.k = t.k) a) lat ON true ORDER BY 1")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns(stable);
                // the lifted value reads the outer id, so the ON condition and the projection would each compute it
                final String lifted = "SELECT t.id, t.k, lat.v, lat.w FROM t LEFT JOIN LATERAL (SELECT u.k + t.id + rnd_int(1, 100, 0) v, u.k::LONG w FROM u WHERE u.k = t.k) lat ON lat.v > 60";
                final int[] matches = new int[51];
                final int[] misses = new int[51];
                try (RecordCursorFactory factory = select(lifted); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final int id = record.getInt(0);
                        final int k = record.getInt(1);
                        final int v = record.getInt(2);
                        final long w = record.getLong(3);
                        Assert.assertEquals(v == Numbers.INT_NULL, w == Numbers.LONG_NULL);
                        if (v == Numbers.INT_NULL) {
                            misses[id]++;
                        } else {
                            Assert.assertTrue(v > 60);
                            Assert.assertEquals(k, w);
                            Assert.assertTrue(v - k - id >= 1 && v - k - id <= 100);
                            matches[id]++;
                        }
                    }
                }
                int matched = 0;
                for (int id = 1; id <= 50; id++) {
                    Assert.assertTrue(misses[id] == 1 && matches[id] == 0 || misses[id] == 0 && matches[id] > 0 && matches[id] <= (id % 5 < 3 ? 3 : 0));
                    matched += matches[id];
                }
                Assert.assertTrue(matched > 0);
                for (String sql : new String[]{
                        "SELECT t.id, t.k, lat.r, lat.c FROM t LEFT JOIN LATERAL (SELECT count() + rnd_int(1, 100, 0) r, count() c FROM u WHERE u.k = t.k) lat ON lat.r > 50",
                        "SELECT t.id, t.k, lat.r, lat.r + 0 r2 FROM t CROSS JOIN LATERAL (SELECT count() + rnd_int(1, 100, 0) r FROM u WHERE u.k = t.k) lat",
                        "SELECT t.id, t.k, lat.c, lat.d FROM t LEFT JOIN LATERAL (SELECT count() c, max(u.k)::LONG d FROM u WHERE u.k = t.k) lat ON rnd_int(0, 1, 0) = 1",
                        "SELECT t.id, t.k, lat.r, lat.r2 FROM t LEFT JOIN LATERAL (SELECT a.r, a.r + 0 r2 FROM w CROSS JOIN (SELECT count() + rnd_int(1, 100, 0) r FROM u WHERE u.k = t.k) a) lat ON true",
                        "SELECT t.id, t.k, lat.c, lat.c c2 FROM t LEFT JOIN LATERAL (SELECT count() c FROM u WHERE u.k = t.k LIMIT t.k * 0 + rnd_int(0, 1, 0)) lat ON true",
                        lifted
                }) {
                    printSql("EXPLAIN " + sql);
                    Assert.assertEquals(sink.toString(), 1, TestUtils.countOccurrences(sink.toString(), "rnd_int("));
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testLateralUnstableTermStaysBelowStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k FROM long_sequence(50))");
            execute("CREATE TABLE u AS (SELECT (x % 3)::INT k FROM long_sequence(9))");
            // each term reads the outer id, which no equality maps, so decorrelation would lift a stable one above the
            // step, where the ON condition and the projection over the join each compute it
            final String[][] cases = {
                    {"SELECT t.id, lat.v FROM t LEFT JOIN LATERAL (SELECT u.k w, u.k + t.id + rnd_int(1, 100, 0) v FROM u WHERE u.k = t.k) lat ON lat.v > 60", "rnd_int("},
                    {"SELECT t.id, lat.v FROM t LEFT JOIN LATERAL (SELECT u.k w, dateadd('s', t.id, systimestamp()) v FROM u WHERE u.k = t.k) lat ON lat.v IS NOT NULL", "systimestamp()"},
                    {"SELECT t.id, lat.w FROM t LEFT JOIN LATERAL (SELECT u.k w FROM u WHERE u.k = t.k AND rnd_int(0, 9, 0) < t.id) lat ON true", "rnd_int("},
                    {"SELECT t.id, lat.w FROM t LEFT JOIN LATERAL (SELECT u.k w FROM u WHERE u.k = t.k AND systimestamp() > dateadd('s', t.id, '2020-01-01')) lat ON true", "systimestamp()"},
            };
            for (String[] c : cases) {
                printSql("EXPLAIN " + c[0]);
                final String plan = sink.toString();
                Assert.assertEquals(plan, 1, TestUtils.countOccurrences(plan, c[1]));
                Assert.assertTrue(plan, plan.contains("keys: [id]"));
                Assert.assertFalse(plan, planLineOf(plan, c[1]).startsWith("filter:"));
            }
            // the stable counterpart of the first term moves above the step
            printSql("EXPLAIN SELECT t.id, lat.w FROM t LEFT JOIN LATERAL (SELECT u.k w FROM u WHERE u.k = t.k AND u.k + 3 < t.id) lat ON true");
            final String plan = sink.toString();
            Assert.assertEquals(plan, "filter: lat.w+3<t.id", planLineOf(plan, "+3<"));
            Assert.assertFalse(plan, plan.contains("keys: [id]"));
        });
    }

    @Test
    public void testLateralSetOperationKeepsSymbolOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s SYMBOL)");
            execute("CREATE TABLE u1 (a INT, s SYMBOL)");
            execute("CREATE TABLE u2 (a INT, s SYMBOL)");
            execute("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, NULL), (4, 'w')");
            execute("INSERT INTO u1 VALUES (10, 'x'), (11, 'y'), (12, NULL)");
            execute("INSERT INTO u2 VALUES (20, 'x'), (21, 'z')");
            final String[][] cases = {
                    {
                            "SELECT a x FROM u1 WHERE u1.s = t.s UNION ALL SELECT a x FROM u2 WHERE u2.s = t.s",
                            "id\tx\to\n1\t10\tx\n1\t20\tx\n2\t11\ty\n3\t12\t\n"
                    },
                    {
                            "SELECT a x FROM u1 WHERE u1.s = t.s UNION ALL SELECT a x FROM u2 WHERE u2.s = t.s UNION ALL SELECT a + 100 x FROM u1 WHERE u1.s = t.s",
                            "id\tx\to\n1\t10\tx\n1\t20\tx\n1\t110\tx\n2\t11\ty\n2\t111\ty\n3\t12\t\n3\t112\t\n"
                    },
                    {
                            "SELECT a x FROM u1 WHERE u1.s = t.s UNION SELECT a - 10 x FROM u2 WHERE u2.s = t.s",
                            "id\tx\to\n1\t10\tx\n2\t11\ty\n3\t12\t\n"
                    },
                    {
                            "SELECT a::LONG x FROM u1 WHERE u1.s = t.s EXCEPT SELECT a x FROM u2 WHERE u2.s = t.s",
                            "id\tx\to\n1\t10\tx\n2\t11\ty\n3\t12\t\n"
                    },
                    {
                            "SELECT a x FROM u1 WHERE u1.s = t.s INTERSECT SELECT a - 10 x FROM u2 WHERE u2.s = t.s",
                            "id\tx\to\n1\t10\tx\n"
                    },
                    {
                            "SELECT a x FROM u1 WHERE u1.s = t.s AND u1.a > t.id UNION ALL SELECT a x FROM u2 WHERE u2.s = t.s AND u2.a > t.id + 15",
                            "id\tx\to\n1\t10\tx\n1\t20\tx\n2\t11\ty\n3\t12\t\n"
                    },
            };
            // QuestDB compares a NULL symbol equal to a NULL symbol, so the row of t with a NULL s matches 12 of u1
            for (String[] c : cases) {
                final String sql = "SELECT t.id, lat.x, lat.o FROM t CROSS JOIN LATERAL (SELECT x, t.s o FROM (" + c[0] + ")) lat ORDER BY 1, 2";
                assertQuery(sql).noLeakCheck().sizeMayVary().returns(c[1]);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertEquals(sql, ColumnType.SYMBOL, factory.getMetadata().getColumnType(2));
                }
            }
            assertQuery("""
                    SELECT t.id, lat.x, lat.o FROM t LEFT JOIN LATERAL (
                        SELECT x, t.s o FROM (SELECT a x FROM u1 WHERE u1.s = t.s UNION ALL SELECT a x FROM u2 WHERE u2.s = t.s)
                    ) lat ON true ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tx\to
                            1\t10\tx
                            1\t20\tx
                            2\t11\ty
                            3\t12\t
                            4\tnull\t
                            """);
            assertQuery("""
                    SELECT t.id, lat.x FROM t CROSS JOIN LATERAL (
                        SELECT a x FROM u1 WHERE u1.s = t.s UNION ALL SELECT a x FROM u2 WHERE u2.s = t.s
                    ) lat WHERE t.s = 'x' ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tx
                            1\t10
                            1\t20
                            """);
        });
    }

    @Test
    public void testLateralSharedSourceCopyKeepsToJoinBudget() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 256L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 256L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(1_000))");
            execute("CREATE TABLE u AS (SELECT x FROM long_sequence(3))");
            // the domain of l and the join share one copy of the rows of o, whose x the random call keeps the domain
            // from computing again; a thousand rows exceed the join budget of one page of 256 bytes, and three fit
            final String lateral = " CROSS JOIN LATERAL (SELECT count() c FROM u WHERE u.x > o.x) l";
            assertQuery("SELECT o.x, l.c FROM (SELECT x + rnd_int(0, 1, 0) * 0 x FROM t) o" + lateral)
                    .failsWith("materialized rows exceed the memory limit [maxBytes=256] (raise cairo.sql.hash.join.value.max.pages)");
            assertQuery("SELECT o.x, l.c FROM (SELECT x + rnd_int(0, 1, 0) * 0 x FROM u) o" + lateral + " ORDER BY o.x")
                    .withPlanContaining("Materialize")
                    .returns("""
                            x\tc
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testLateralDomainReadKeepsHashJoinAggregation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (i INT, d DOUBLE)");
            execute("CREATE TABLE b (i INT, d DOUBLE)");
            execute("INSERT INTO a VALUES (1, 1.5), (2, 2.5)");
            execute("INSERT INTO b VALUES (1, 10.0), (2, 20.0), (3, 30.0)");
            // the second branch holds a LATERAL join, so the domain of l reads a copy of the rows of s, and the GROUP BY
            // at the head of s, which no read shares, still fuses into its hash join; the head returns the largest i of
            // a that b matches, 2, the second branch each i of a, and every d of b exceeds them all
            assertQuery("SELECT s.n, l.c FROM (SELECT max(a.i) n, 0.0 m FROM a JOIN b ON a.i = b.i"
                    + " UNION ALL SELECT a.i, l0.m FROM a CROSS JOIN LATERAL (SELECT max(b.d) m FROM b WHERE b.i = a.i) l0) s"
                    + " CROSS JOIN LATERAL (SELECT count() c FROM b WHERE b.d > s.n) l ORDER BY 1")
                    .withPlanContaining("Async Hash Join Group By")
                    .withPlanContaining("Materialize")
                    .returns("""
                            n\tc
                            1\t3
                            2\t3
                            2\t3
                            """);
            // a count of the joined rows serves no shared cursor, so no read counts it and it fuses into the hash
            // join; a count of a join of tables yields the same row on every evaluation, so the domain builds it
            // again instead of reading a copy; two rows of b match a, and two values of d exceed 10
            assertQuery("SELECT s.n, l.c FROM (SELECT count() n FROM a JOIN b ON a.i = b.i) s"
                    + " CROSS JOIN LATERAL (SELECT count() c FROM b WHERE b.d > s.n * 5) l")
                    .noRandomAccess()
                    .withPlanNotContaining("Materialize")
                    .withPlanContaining("Async Hash Join Group By")
                    .returns("""
                            n\tc
                            2\t2
                            """);
        });
    }

    @Test
    public void testLateralDomainCopiesInputOrderedAfterIt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, a INT)");
            execute("CREATE TABLE y (c INT)");
            execute("CREATE TABLE o (k INT)");
            execute("CREATE TABLE z (k INT)");
            execute("INSERT INTO x VALUES (1, 1), (2, 3)");
            execute("INSERT INTO y VALUES (10), (20)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("INSERT INTO z VALUES (1), (2), (3)");
            // m and zz hold a LATERAL join; the domain of l2 reads columns of m and o, so it reads the join of m, zz
            // and o, but the CROSS join of zz runs after l2, so the domain copies zz and reads m alone; v is the
            // smallest c, 10, plus a, and w adds the smallest c to v and the key of o
            final String m = "(SELECT x.k, l.v FROM x CROSS JOIN LATERAL (SELECT c + x.a v FROM y ORDER BY c LIMIT 1) l) m";
            final String zz = "(SELECT z.k, l.u FROM z CROSS JOIN LATERAL (SELECT c + z.k u FROM y ORDER BY c LIMIT 1) l) zz";
            assertQuery("SELECT m.k, zz.k zk, o.k ok, l2.w FROM " + m + " CROSS JOIN " + zz + " CROSS JOIN o"
                    + " CROSS JOIN LATERAL (SELECT c + m.v + o.k w FROM y ORDER BY c LIMIT 1) l2 ORDER BY 1, 2, 3")
                    .withPlanContaining("source: m")
                    .withPlanNotContaining("source: zz")
                    .returns("""
                            k\tzk\tok\tw
                            1\t1\t1\t22
                            1\t1\t2\t23
                            1\t2\t1\t22
                            1\t2\t2\t23
                            1\t3\t1\t22
                            1\t3\t2\t23
                            2\t1\t1\t24
                            2\t1\t2\t25
                            2\t2\t1\t24
                            2\t2\t2\t25
                            2\t3\t1\t24
                            2\t3\t2\t25
                            """);
        });
    }

    @Test
    public void testLateralDomainReadsEmptiedInputOfManyTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, a INT, s SYMBOL, vc VARCHAR, u UUID, ip IPv4)");
            execute("CREATE TABLE y (c INT)");
            execute("CREATE TABLE o (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("""
                    INSERT INTO x VALUES
                    (1, 1, 'p', 'ab', '11111111-1111-1111-1111-111111111111', '1.1.1.1'),
                    (2, 3, 'q', 'cd', '22222222-2222-2222-2222-222222222222', '2.2.2.2')
                    """);
            execute("INSERT INTO y VALUES (10), (20)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("INSERT INTO d VALUES (1), (5)");
            // the false ON empties t, so the domain reads none of its rows, whatever their types: every row of d meets
            // NULL in t and o, and both rows of y pass
            final String t = "(SELECT x.k, x.s, x.vc, x.u, x.ip, l.v FROM x CROSS JOIN LATERAL (SELECT c + x.a v FROM y ORDER BY c LIMIT 1) l) t";
            assertQuery("SELECT t.s, t.vc, t.u, t.ip, l2.w, d.k dk FROM " + t + " JOIN o ON t.k = o.k RIGHT JOIN d ON d.k = t.k AND 1 = 0"
                    + " CROSS JOIN LATERAL (SELECT count() w FROM y WHERE c > coalesce(t.v, 0)"
                    + " AND (t.s IS NULL OR t.s <> 'q') AND (t.vc IS NULL OR t.vc <> 'cd')"
                    + " AND (t.u IS NULL OR t.u <> '22222222-2222-2222-2222-222222222222') AND (t.ip IS NULL OR t.ip <> '2.2.2.2')) l2 ORDER BY dk")
                    .returns("""
                            s\tvc\tu\tip\tw\tdk
                            \t\t\t\t2\t1
                            \t\t\t\t2\t5
                            """);
        });
    }

    @Test
    public void testLateralDomainReadsInputEmptiedByFalseOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, a INT)");
            execute("CREATE TABLE y (c INT)");
            execute("CREATE TABLE o (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO x VALUES (1, 1), (2, 3)");
            execute("INSERT INTO y VALUES (10), (20)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("INSERT INTO d VALUES (1), (5)");
            // t holds a LATERAL join, so a domain that reads columns of t and of a later input reads t through a
            // shared read; v is the smallest c, 10, plus a
            final String t = "(SELECT x.k, l.v FROM x CROSS JOIN LATERAL (SELECT c + x.a v FROM y ORDER BY c LIMIT 1) l) t";
            // the false ON matches no row of t, so the RIGHT join returns each row of d with NULL in t and o, and l2
            // adds the smallest c to zero
            assertQuery("SELECT t.k, t.v, o.k ok, l2.w, d.k dk FROM " + t + " JOIN o ON t.k = o.k RIGHT JOIN d ON d.k = t.k AND 1 = 0"
                    + " CROSS JOIN LATERAL (SELECT c + coalesce(t.v, 0) w FROM y ORDER BY c LIMIT 1) l2 ORDER BY dk")
                    .returns("""
                            k\tv\tok\tw\tdk
                            null\tnull\tnull\t10\t1
                            null\tnull\tnull\t10\t5
                            """);
            assertQuery("SELECT t.k, t.v, o.k ok, l2.w, d.k dk FROM " + t + " JOIN o ON t.k = o.k RIGHT JOIN d ON d.k = t.k AND 1 = 0"
                    + " CROSS JOIN LATERAL (SELECT count() w FROM y WHERE c > coalesce(t.v, 0) + coalesce(o.k, 15)) l2 ORDER BY dk")
                    .returns("""
                            k\tv\tok\tw\tdk
                            null\tnull\tnull\t1\t1
                            null\tnull\tnull\t1\t5
                            """);
            // the LEFT step NULL-extends o in every row of t, and c > v holds for c = 20 alone
            assertQuery("SELECT t.k, t.v, o.k ok, l2.w FROM " + t + " LEFT JOIN o ON t.k = o.k AND 1 = 0"
                    + " CROSS JOIN LATERAL (SELECT count() w FROM y WHERE c > t.v + coalesce(o.k, 0)) l2 ORDER BY t.k")
                    .returns("""
                            k\tv\tok\tw
                            1\t11\tnull\t1
                            2\t13\tnull\t1
                            """);
        });
    }

    @Test
    public void testNestedLateralJoinsGrowLinearly() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE y (c INT)");
            execute("INSERT INTO x VALUES (1, 1, '2024-01-01'), (2, 3, '2024-01-02')");
            execute("INSERT INTO y VALUES (10), (20)");
            execute("CREATE TABLE z (k INT)");
            execute("INSERT INTO z VALUES (0)");
            // each LATERAL join keeps the rows of its left side, so every nesting level returns the rows of x, and
            // the sum over y of c + a is 30 + 2a; z holds one row, so crossing it keeps them too
            final String[][] shapes = {
                    {"SELECT t.k, t.a, count() n FROM (%s) t CROSS JOIN LATERAL (SELECT c + t.a v FROM y LIMIT 1) l", "k\ta\tn\n1\t1\t1\n2\t3\t1\n"},
                    {"SELECT t.k, t.a FROM (%s) t CROSS JOIN LATERAL (SELECT c + t.a v FROM y LIMIT 1) l", "k\ta\n1\t1\n2\t3\n"},
                    {"SELECT t.k, t.a FROM (%s) t LEFT JOIN LATERAL (SELECT c + t.a v FROM y LIMIT 1) l ON true", "k\ta\n1\t1\n2\t3\n"},
                    {"SELECT t.k, t.a, l.s FROM (%s) t CROSS JOIN LATERAL (SELECT sum(c + t.a) s FROM y) l", "k\ta\ts\n1\t1\t32\n2\t3\t36\n"},
                    // the domain reads columns of two inputs, so it reads the join of both
                    {"SELECT t.k, t.a FROM (%s) t CROSS JOIN z CROSS JOIN LATERAL (SELECT c + t.a + z.k v FROM y LIMIT 1) l", "k\ta\n1\t1\n2\t3\n"}
            };
            for (String[] shape : shapes) {
                String sql = "SELECT k, a FROM x WHERE test_timestamp_counter(ts) IS NOT NULL";
                int firstGrowth = -1;
                int lineCount = 0;
                for (int n = 1; n <= 8; n++) {
                    sql = String.format(shape[0], sql);
                    printSql("EXPLAIN " + sql);
                    final int nextLineCount = sink.toString().split("\n").length;
                    if (n == 2) {
                        firstGrowth = nextLineCount - lineCount;
                    } else if (n > 2) {
                        Assert.assertEquals(sql, firstGrowth, nextLineCount - lineCount);
                    }
                    lineCount = nextLineCount;
                    assertQuery(sql + " ORDER BY 1").noLeakCheck().sizeMayVary().returns(shape[1]);
                    // the innermost LATERAL join reads x again through a copy of its scan, and each join above it
                    // reads the rows of the join below it through a shared copy, so an execution scans the two rows
                    // of x twice at any depth
                    try (RecordCursorFactory factory = select(sql)) {
                        TestTimestampCounterFactory.COUNTER.set(0);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                Assert.assertTrue(cursor.getRecord().getInt(0) > 0);
                            }
                        }
                        Assert.assertEquals(sql, 4, TestTimestampCounterFactory.COUNTER.get());
                    }
                }
            }
        });
    }

    @Test
    public void testNestedLateralLeftCountAliasLessCollision() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (cnt INT)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountAliasLessSurfaces() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc2
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    // C1 companion - the count body as the SECOND join model already compensates
    // to 0. Pinned so the keeps-the-row fix cannot be taken by suppressing this
    // path instead, and so a plain revert of the wrapper handling is caught here.
    @Test
    public void testNestedLateralLeftCountAsSecondJoinModel() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT counted.cnt
                        FROM (SELECT 1 AS z) d
                        CROSS JOIN (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountAsSecondJoinModelOuterRefExpression() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (3)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT counted.val
                        FROM (SELECT 1 AS z) d
                        CROSS JOIN (
                            SELECT count(*) + t0.a AS val
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t2
                            3\t3
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) + 2 AS val
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t4
                            2\t2
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchDistinctProjection() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchMultipleSourceCounts() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10), (1, NULL)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT counted.other AS cnt_all, counted.*
                            FROM (
                                SELECT min(v) AS other, count(*) AS cnt_all, count(v) AS cnt_v
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt_all\tother\tcnt_all1\tcnt_v
                            1\t10\t10\t2\t1
                            2\tnull\tnull\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT counted.other AS cnt_all, counted.*
                            FROM (
                                SELECT min(v) AS other, count(*) AS cnt_all, count(v) AS cnt_v
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt_all\tother\tcnt_all1\tcnt_v
                            1\t10\t10\t2\t1
                            2\tnull\tnull\t0\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchProjectionWildcardAliasCollisions() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT counted.other AS cnt, counted.*
                            FROM (
                                SELECT min(v) AS other, count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tother\tcnt1
                            1\t10\t10\t1
                            2\tnull\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT *
                            FROM (
                                SELECT counted.other AS cnt, counted.*
                                FROM (
                                    SELECT min(v) AS other, count(*) AS cnt
                                    FROM t2
                                    WHERE t2.x = t0.a
                                ) counted
                            ) projected
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tother\tcnt1
                            1\t10\t10\t1
                            2\tnull\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT "count.ed".other AS "c.dot", "count.ed".*
                            FROM (
                                SELECT min(v) AS other, count(*) AS "c.dot"
                                FROM t2
                                WHERE t2.x = t0.a
                            ) "count.ed"
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc.dot\tother\tc.dot1
                            1\t10\t10\t1
                            2\tnull\tnull\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchProjectionWildcardAliasLessWrapper() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT *
                            FROM (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            )
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchProjectionWildcardDottedSourceIdentity() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT "l.2".*
                        FROM t1 l
                        CROSS JOIN LATERAL (
                            SELECT counted.other AS cnt, counted.*
                            FROM (
                                SELECT min(v) AS other, count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) "l.2"
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tother\tcnt1
                            1\t10\t10\t1
                            2\tnull\tnull\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchProjectionWildcardInputAliasBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT, cnt INT)");
            execute("INSERT INTO t2 VALUES (1, 10, 99)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT counted.other AS cnt, counted.*
                            FROM (
                                SELECT min(v) AS other, count(*) AS cnt
                                FROM t2 counted
                                WHERE counted.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tother\tcnt1
                            1\t10\t10\t1
                            2\tnull\tnull\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountBranchProjectionWrapper() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT cnt
                            FROM (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.c2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT cnt AS c2
                            FROM (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc2
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c3, l1.c4
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.c3, l2.c4
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT wrapped.c2 AS c3, wrapped.c2 AS c4
                            FROM (
                                SELECT cnt AS c2
                                FROM (
                                    SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                                ) counted
                            ) wrapped
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc3\tc4
                            1\t1\t1
                            2\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT *
                            FROM (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT counted.*
                            FROM (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountCorrelatedBranchesAligned() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(7)");
            createT2("(1)");
            execute("CREATE TABLE t3 (x INT, v INT)");
            execute("INSERT INTO t3 VALUES (1, 10), (2, 20)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l3.v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT v FROM t3 WHERE t3.x = t0.a
                        ) l3
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountCorrelatedBranchesAlignedVariants() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 11), (2, 22), (2, 22)");
            createT1("(7)");
            execute("CREATE TABLE t2 (x INT, y INT)");
            execute("INSERT INTO t2 VALUES (1, 11)");
            execute("CREATE TABLE t3 (x INT, y INT, v INT)");
            execute("INSERT INTO t3 VALUES (1, 11, 10), (2, 22, 20)");
            execute("CREATE TABLE t4 (x INT, y INT, w INT)");
            execute("INSERT INTO t4 VALUES (1, 11, 100), (2, 22, 200)");
            execute("CREATE TABLE t5 (x INT, y INT)");
            execute("INSERT INTO t5 VALUES (2, 22)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l3.v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT v FROM t3 WHERE t3.x = t0.a
                        ) l3
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t10\t1
                            2\t20\t0
                            2\t20\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l3.v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT v FROM t3 WHERE t3.x = t0.a AND v = 10
                        ) l3
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t10\t1
                            2\tnull\tnull
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l3.v, l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT v FROM t3 WHERE t3.x = t0.a AND v = 10
                        ) l3
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.v
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t10\t1
                            2\tnull\t0
                            2\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, t0.b, l1.v, l1.w, l1.cnt, l1.cnt2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l3.v, l4.w, l2.cnt, l5.cnt2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a AND t2.y = t0.b
                        ) l2
                        CROSS JOIN LATERAL (
                            SELECT v
                            FROM t3
                            WHERE t3.x = t0.a AND t3.y = t0.b
                        ) l3
                        CROSS JOIN LATERAL (
                            SELECT w
                            FROM t4
                            WHERE t4.x = t0.a AND t4.y = t0.b
                        ) l4
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt2
                            FROM t5
                            WHERE t5.x = t0.a AND t5.y = t0.b
                        ) l5
                    ) l1
                    ORDER BY t0.a, t0.b, l1.v, l1.w
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tv\tw\tcnt\tcnt2
                            1\t11\t10\t100\t1\t0
                            2\t22\t20\t200\t0\t1
                            2\t22\t20\t200\t0\t1
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDataSourceAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(7)");
            createT2("(1)");
            execute("CREATE TABLE t3 (v INT)");
            execute("INSERT INTO t3 VALUES (9)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT __qdb_count_driver__1.k AS k, l2.cnt
                        FROM t1 __qdb_count_driver__1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT
                            __qdb_count_driver__2.k AS k,
                            __qdb_count_driver__1.v AS v,
                            l2.cnt
                        FROM t1 __qdb_count_driver__2
                        CROSS JOIN t3 __qdb_count_driver__1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tv\tcnt
                            1\t7\t9\t1
                            2\t7\t9\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyAliasProjection() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 10)");

            assertQuery("""
                    SELECT t0.a, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c3, l1.c4
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT c2 AS c3, c2 AS c4
                        FROM (
                            SELECT cnt AS c2
                            FROM (
                                SELECT count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) renamed
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc3\tc4
                            1\t1\t1
                            2\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT counted.other AS cnt_all, counted.*
                        FROM (
                            SELECT min(v) AS other, count(*) AS cnt_all, count(v) AS cnt_v
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tcnt_all\tother\tcnt_all1\tcnt_v
                            1\t10\t10\t1\t1
                            2\tnull\tnull\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 0
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyCardinality() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, NULL)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM (
                            SELECT x FROM t2 WHERE t2.x = t0.a
                        ) s
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM (
                            SELECT x, count(*) AS inner_cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            GROUP BY x
                        ) s
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt, l1.cnt_v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, count(v) AS cnt_v
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tcnt_v
                            1\t1\t0
                            2\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                        LIMIT 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt > 1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                        GROUP BY x
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyExactSourceExpressions() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE u (cnt INT)");
            execute("INSERT INTO u VALUES (NULL)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, NULL)");
            createT1("(10)");
            execute("CREATE TABLE empty_t1 (k INT)");

            assertQuery("""
                    SELECT t0.a, l1.*, cnt + 1 AS unrelated_plus_one
                    FROM t0
                    CROSS JOIN u
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tunrelated_plus_one
                            1\t1\tnull
                            2\t0\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*,
                           l1.c2 + 1 AS arithmetic,
                           CASE WHEN l1.c2 = 0 THEN 'empty' ELSE 'matched' END AS count_case,
                           COALESCE(l1.c2, -1) AS count_coalesced,
                           l1.c2 + l1.c2 AS repeated
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic\tcount_case\tcount_coalesced\trepeated
                            1\t1\t2\tmatched\t1\t2
                            2\t0\t1\tempty\t0\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c3 + 1 AS arithmetic, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT c2 AS c3
                        FROM (
                            SELECT cnt AS c2
                            FROM (
                                SELECT count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) renamed
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tarithmetic\tc3
                            1\t2\t1
                            2\t1\t0
                            """);

            assertQuery("""
                    SELECT t0.a, u.cnt + 1 AS unrelated,
                           l1.cnt_all + 1 AS count_all_plus_one,
                           l1.cnt_v + 1 AS count_v_plus_one
                    FROM t0
                    CROSS JOIN u
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt_all, count(v) AS cnt_v
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tunrelated\tcount_all_plus_one\tcount_v_plus_one
                            1\tnull\t2\t1
                            2\tnull\t1\t1
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.c2 + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.c2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT cnt AS c2
                            FROM (
                                SELECT count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic
                            1\t1\t2
                            2\t0\t1
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.c2 + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.c2
                        FROM empty_t1
                        CROSS JOIN LATERAL (
                            SELECT cnt AS c2
                            FROM (
                                SELECT count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic
                            1\tnull\tnull
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT l1.coalesce
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS coalesce
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    """)
                    .noRandomAccess()
                    .returns("""
                            coalesce
                            1
                            0
                            """);

            assertQuery("""
                    SELECT l1.coalesce + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS coalesce
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    """)
                    .noRandomAccess()
                    .returns("""
                            arithmetic
                            2
                            1
                            """);

            assertQuery("""
                    SELECT t0.a, l1.coalesce, l1.coalesce + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS coalesce
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tcoalesce\tarithmetic
                            1\t1\t2
                            2\t0\t1
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.c2 + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 0
                        ) counted
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic
                            1\tnull\tnull
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.c2 + 1 AS arithmetic
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt > 1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic
                            1\tnull\tnull
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT q.a, q.c2, q.c2 + 1 AS arithmetic
                    FROM (
                        SELECT t0.a, l1.c2
                        FROM t0
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS c2
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l1
                    ) q
                    ORDER BY q.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic
                            1\t1\t2
                            2\t0\t1
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyMixedWildcardExpressions() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.*, l1.cnt + 1 AS cnt_plus_one
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tcnt\tcnt_plus_one
                            1\t1\t2
                            2\t0\t1
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*,
                           CASE WHEN l1.cnt = 0 THEN 'empty' ELSE 'matched' END AS cnt_case,
                           COALESCE(l1.cnt, -1) AS cnt_coalesced
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tcnt\tcnt_case\tcnt_coalesced
                            1\t1\tmatched\t1
                            2\t0\tempty\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*, l1.cnt + 1 AS cnt_plus_one
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                        LIMIT 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tcnt\tcnt_plus_one
                            1\tnull\tnull
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyWindowJoinArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:01:00.000000Z')
                    """);
            createT2("(1)");
            execute("CREATE TABLE q (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO q VALUES
                    (10, '2024-01-01T00:00:00.000000Z'),
                    (20, '2024-01-01T00:01:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t0.a, l1.arithmetic, sum(q.v) AS window_sum
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) + 2 AS arithmetic
                        FROM t2
                        WHERE t2.x = t0.a
                    ) l1
                    WINDOW JOIN q
                        RANGE BETWEEN 0 SECONDS PRECEDING AND CURRENT ROW
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tarithmetic\twindow_sum
                            1\t3\t10
                            2\t2\t20
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDirectBodyWindowJoinExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:01:00.000000Z')
                    """);
            createT2("(1)");
            execute("CREATE TABLE q (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO q VALUES
                    (10, '2024-01-01T00:00:00.000000Z'),
                    (20, '2024-01-01T00:01:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.c2 + 1 AS arithmetic, sum(q.v) AS window_sum
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt AS c2
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                    ) l1
                    WINDOW JOIN q
                        RANGE BETWEEN 0 SECONDS PRECEDING AND CURRENT ROW
                    ORDER BY t0.a
                    """)
                    .returns("""
                            a\tc2\tarithmetic\twindow_sum
                            1\t1\t2\t10
                            2\t0\t1\t20
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyCombinedAliasAndColumnCollision() throws Exception {
        // T5: user table alias occupies __qdb_count_driver__1, so the driver
        // allocator skips to __qdb_count_driver__2, whose derived key collides
        // with a physical sibling column __qdb_count_driver__2_a
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (k INT, __qdb_count_driver__2_a INT)");
            execute("INSERT INTO t1 VALUES (7, 70)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.w, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT
                            __qdb_count_driver__1.k AS k,
                            __qdb_count_driver__1.__qdb_count_driver__2_a AS w,
                            l2.cnt
                        FROM t1 __qdb_count_driver__1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tw\tcnt
                            1\t7\t70\t1
                            2\t7\t70\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyMultiBranchCollision() throws Exception {
        // T7: two correlated scalar-count branches share one driver whose key
        // name collides with a physical sibling column
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (__qdb_count_driver__1_a INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");
            execute("CREATE TABLE t3 (y INT)");
            execute("INSERT INTO t3 VALUES (2)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt, l1.cnt2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.__qdb_count_driver__1_a AS v, l2.cnt, l3.cnt2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt2 FROM t3 WHERE t3.y = t0.a
                        ) l3
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt\tcnt2
                            1\t7\t1\t0
                            2\t7\t0\t1
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyMultiKeyCollision() throws Exception {
        // T6: two correlation keys; the physical sibling column collides with
        // one of the two derived driver key names
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t1 (__qdb_count_driver__1_b INT)");
            execute("INSERT INTO t1 VALUES (7)");
            execute("CREATE TABLE t2 (x INT, y INT)");
            execute("INSERT INTO t2 VALUES (1, 10)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.__qdb_count_driver__1_b AS v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a AND t2.y = t0.b
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tv\tcnt
                            1\t10\t7\t1
                            2\t20\t7\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyPhysicalColumnSibling() throws Exception {
        // T1: a physical sibling column named exactly like the generated
        // driver key must not make the rewritten join criteria ambiguous;
        // the column is not projected inside the lateral body
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (__qdb_count_driver__1_a INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            // alias-less lateral branch: the branch operand of the alignment
            // criteria stays bare, but its clone-prefixed name cannot collide
            // with the driver key namespace
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyProjectedAsUserAlias() throws Exception {
        // T2: the v8 review repro; the physical column named like the driver
        // key is projected under a user alias, so basename matching would
        // silently redirect the join key to the user column
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (__qdb_count_driver__1_a INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.__qdb_count_driver__1_a AS v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyQuotedColumnCollision() throws Exception {
        // T10: quoted creation and quoted references of the colliding column
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (\"__qdb_count_driver__1_a\" INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1."__qdb_count_driver__1_a" AS v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyUpperCaseCollision() throws Exception {
        // T9: upper-case physical column; case-insensitive basename matching
        // would capture it even though the spelling differs in case
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (\"__QDB_COUNT_DRIVER__1_A\" INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1."__QDB_COUNT_DRIVER__1_A" AS v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountDriverKeyWrapperLayerCollision() throws Exception {
        // T8: an intermediate projection layer between the lateral top and the
        // join level aliases a user column exactly like the driver key, so the
        // inserted generated key must dedupe and the deduped alias must chain
        // upward into the final alignment criteria
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT __qdb_count_driver__1_a AS v, cnt
                        FROM (
                            SELECT t1.k AS __qdb_count_driver__1_a, l2.cnt
                            FROM t1
                            CROSS JOIN LATERAL (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) l2
                        ) inner1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);

            // bare-wildcard top over the same colliding wrapper layer: the
            // early-out path must pass the deduped key through the wildcard
            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT t1.k AS __qdb_count_driver__1_a, l2.cnt
                            FROM t1
                            CROSS JOIN LATERAL (
                                SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                            ) l2
                        ) inner1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\t__qdb_count_driver__1_a\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountEmptyDrivingRelation() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (k INT)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountInternalAliasWildcardVisibility() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT
                            t1.k AS __qdb_count_driver__,
                            t1.k AS __qdb_count_driver__user,
                            t1.k AS __qdb_count_driver__1_a,
                            t1.k AS __qdb_outer_ref__,
                            t1.k AS __qdb_outer_ref__user,
                            t1.k AS __qdb_outer_ref__0_a,
                            l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\t__qdb_count_driver__\t__qdb_count_driver__user\t__qdb_count_driver__1_a\t__qdb_outer_ref__\t__qdb_outer_ref__user\t__qdb_outer_ref__0_a\tcnt
                            1\t7\t7\t7\t7\t7\t7\t1
                            2\t7\t7\t7\t7\t7\t7\t0
                            """);

            assertQuery("""
                    SELECT *
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT
                            t1.k AS __qdb_count_driver__,
                            t1.k AS __qdb_count_driver__user,
                            t1.k AS __qdb_count_driver__1_a,
                            t1.k AS __qdb_outer_ref__,
                            t1.k AS __qdb_outer_ref__user,
                            t1.k AS __qdb_outer_ref__0_a,
                            l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\t__qdb_count_driver__\t__qdb_count_driver__user\t__qdb_count_driver__1_a\t__qdb_outer_ref__\t__qdb_outer_ref__user\t__qdb_outer_ref__0_a\tcnt
                            1\t7\t7\t7\t7\t7\t7\t1
                            2\t7\t7\t7\t7\t7\t7\t0
                            """);
        });
    }

    // The intermediate body carries templates transferred by the inner lateral's
    // decorrelation; the LIMIT rewrite must keep them on the wrapped model, where
    // the l2 join alias is still visible.
    @Test
    public void testNestedLateralLeftCountLimitBody() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2), (3)");
            execute("CREATE TABLE t1 (k INT, cnt INT)");
            execute("INSERT INTO t1 VALUES (1, null), (2, 7)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.cnt AS cnt, l2.cnt AS c2
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t1.k
                        ) l2
                        WHERE t1.k = t0.a
                        LIMIT 5
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tc2
                            1\tnull\t2
                            2\t7\t0
                            3\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.v
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.v
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) + 2 AS v FROM t2 WHERE t2.x = t1.k
                        ) l2
                        WHERE t1.k = t0.a
                        LIMIT 5
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv
                            1\t4
                            2\t2
                            3\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountLimitCardinality() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t2
                        WHERE t2.x = t0.a
                        LIMIT 1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 0
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\tnull\tnull
                            2\tnull\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 0
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t7\tnull
                            2\t7\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 1
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 1, 2
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\tnull\tnull
                            2\tnull\tnull
                            """);

            // A LIMIT reading an outer column (t0.a) keeps the count's row only where it
            // keeps rank 1: never for LIMIT a, a + 1 with a > 0, and for LIMIT 2 - a, 3 - a
            // only at a = 2, where nothing matches and the count reads 0.
            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT t0.a, t0.a + 1
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\tnull\tnull
                            2\tnull\tnull
                            """);
            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                            LIMIT 2 - t0.a, 3 - t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\tnull\tnull
                            2\t7\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT cnt
                            FROM (
                                SELECT count(*) AS cnt
                                FROM t2
                                WHERE t2.x = t0.a
                            ) counted
                            WHERE cnt > 1
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t7\tnull
                            2\t7\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountMultipleDrivingRows() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(10), (20)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t10\t1
                            1\t20\t1
                            2\t10\t0
                            2\t20\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.k, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k, l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a, l1.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt
                            1\t10\t1
                            1\t20\t1
                            2\t10\t0
                            2\t20\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountOuterRefKeyPhysicalColumnCharacterization() throws Exception {
        // T11 (characterization, pre-existing boundary): a physical column
        // named like an ordinary __qdb_outer_ref__ clone key travels the same
        // wrapper path as the driver key; the identity-tracked propagation
        // hardens the wrapper insertion, while in-branch bare outer-ref
        // references remain HEAD-pre-existing behavior (S1/C1 scope ruling)
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (__qdb_outer_ref__0_a INT)");
            execute("INSERT INTO t1 VALUES (7)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.v, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.__qdb_outer_ref__0_a AS v, l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tv\tcnt
                            1\t7\t1
                            2\t7\t0
                            """);
        });
    }

    // Three lateral levels: each enclosing round rewrites the template leaf it
    // owns, so the count body's t0 reference resolves through two clone hops.
    @Test
    public void testNestedLateralLeftCountOuterRefThreeLevels() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            execute("CREATE TABLE t1b (m INT)");
            execute("INSERT INTO t1b VALUES (1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.val
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT l3.val
                            FROM t1b
                            LEFT JOIN LATERAL (
                                SELECT count(*) + t0.a AS val
                                FROM t2
                                WHERE t2.x = t0.a
                            ) l3
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t3
                            2\t2
                            """);
        });
    }

    // The compensation template captures t0.a two lateral levels up; the enclosing
    // lateral's push-down rewrites the template leaf to its outer-ref clone column,
    // so the compensation resolves inside the receiving body.
    @Test
    public void testNestedLateralLeftCountOuterRefTwoLevels() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.val
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) + t0.a AS val
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t3
                            2\t2
                            """);
        });
    }

    // An empty middle body yields no rows at all: the compensation inside it has
    // nothing to apply to and the outer row keeps its LEFT JOIN NULL.
    @Test
    public void testNestedLateralLeftCountOuterRefTwoLevelsEmptyMiddle() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            execute("CREATE TABLE t1 (k INT)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.val
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) + t0.a AS val
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountOuterRefTwoLevelsNull() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(NULL)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.val
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) + t0.a AS val
                            FROM t2
                            WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a\tval
                            null\tnull
                            """);
        });
    }

    // The same two-level capture through the wildcard/marker path: the rewritten
    // template leaf resolves via marker provenance in the receiving body scope.
    @Test
    public void testNestedLateralLeftCountOuterRefTwoLevelsWildcard() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT c.* FROM (
                                SELECT count(*) + t0.a AS val
                                FROM t2
                                WHERE t2.x = t0.a
                            ) c
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t3
                            2\t2
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountQualifiedWildcardAliasCollisions() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(NULL)");
            createT2("(1)");
            execute("CREATE TABLE t3 (k INT, cnt INT)");
            execute("INSERT INTO t3 VALUES (NULL, NULL)");

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k AS cnt, l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tcnt1
                            1\tnull\t1
                            2\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t3.*, l2.*
                        FROM t3
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tcnt\tcnt1
                            1\tnull\tnull\t1
                            2\tnull\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k AS cnt, t1.k AS cnt1, l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tcnt1\tcnt2
                            1\tnull\tnull\t1
                            2\tnull\tnull\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*, t1.k AS cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tcnt1
                            1\t1\tnull
                            2\t0\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.*
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.k AS cnt, l2.*
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\tcnt1
                            1\tnull\t1
                            2\tnull\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountQualifiedWildcardExcludes() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(NULL)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.*, t1.k AS cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.*, t1.k AS cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        )
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT t0.a, l1.c2, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT t1.*, l2.cnt AS c2, t1.k AS cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc2\tcnt
                            1\t1\tnull
                            2\t0\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountQualifiedWildcardRepeatedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt AS c1, l1.cnt AS c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc1\tc2
                            1\t1\t1
                            2\t0\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountQualifiedWildcardSurfaces() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT "Count.Source".*
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) "Count.Source"
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t1
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountQuotedDottedAlias() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, l1."c.dot"
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2."c.dot"
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS "c.dot" FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tc.dot
                            1\t1
                            2\t0
                            """);
        });
    }

    // Nested LEFT lateral over an intermediate CROSS lateral count: the inner
    // count subquery always yields exactly one row, so l1 yields one row per
    // outer row and the LEFT join must produce cnt=0, not NULL, for outer rows
    // without a match. The count column surfaces through the intermediate
    // lateral projection, so the coalesce compensation must trace it through
    // the l2 branch.
    @Test
    public void testNestedLateralLeftCountSkipLevelQualified() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    // The intermediate lateral projection renames the count column
    // (l2.cnt AS c2); the coalesce compensation must follow the rename when
    // wrapping the outer reference l1.c2.
    @Test
    public void testNestedLateralLeftCountSkipLevelRenamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.c2
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt AS c2
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tc2
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    // Same shape as testNestedLateralLeftCountSkipLevelQualified, but the
    // innermost correlated reference to t0.a is unqualified, so LateralBinder
    // must resolve it to the right outer scope.
    @Test
    public void testNestedLateralLeftCountSkipLevelUnqualified() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    // C1 guards, the other direction. The compensation must stay suppressed
    // wherever the wrapper provably rejects the zero row, so these pin NULL as
    // the right answer and fail if the classifier ever turns permissive.
    @Test
    public void testNestedLateralLeftCountWrapperFilterConjunctionDropsZeroRow() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // cnt >= 0 holds at 0 but cnt > 1 does not, and FALSE AND TRUE is FALSE
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt >= 0 AND cnt > 1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\tnull
                            """);
        });
    }

    // C1 - a lateral count() body under a wrapper layer that provably KEEPS the
    // aggregate row. count() with no GROUP BY over an empty input is one implicit
    // group, so the body emits one row holding 0 even for an unmatched outer row.
    // Every predicate/layer below is satisfied by that zero row, so the body is
    // non-empty and LEFT JOIN must not NULL-fill: SQL requires 0, not NULL.
    //
    // The existing wrapper-predicate coverage in this file is WHERE cnt > 1 at
    // three sites, the one predicate that is FALSE at 0 - i.e. the only shape
    // where NULL is right. These assert the complementary, keeps-the-row half.
    @Test
    public void testNestedLateralLeftCountWrapperFilterDisjunctionCoversZero() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt = 0 OR cnt > 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperFilterInequalityDropsZeroRow() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt <> 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\tnull
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperFilterKeepsZeroRow() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt >= 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperFilterLowerBoundAcceptsWholeDomain() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // count() is non-negative, so cnt > -1 cannot reject anything
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt > -1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperFilterTautology() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE 1 = 1
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperGroupByCountOutput() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // GROUP BY above the aggregate groups the single zero row by its own
            // value: one group in, one group out. The row survives.
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        GROUP BY cnt
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperJoinKeepsZeroRow() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // count body as the FIRST join model. The companion shape with the
            // operands swapped is asserted by
            // testNestedLateralLeftCountAsSecondJoinModel and already returns 0:
            // the two must agree, a CROSS JOIN d and d CROSS JOIN a are the same
            // relation.
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT counted.cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        CROSS JOIN (SELECT 1 AS z) d
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    // A filter that rejects part of the count domain cannot stay inside the body:
    // once it removes a group, that group is indistinguishable at the outer
    // projection from one that never existed. Such a filter is lifted into the
    // guard, where it judges the compensated value instead, and both cells come
    // out right - the matched row the filter rejects becomes NULL, the unmatched
    // row the filter accepts becomes 0. Fails if the lift regresses to either
    // half: suppressing gives NULL for the unmatched row, compensating without
    // the lift gives a fabricated 0 for the rejected one.
    @Test
    public void testNestedLateralLeftCountWrapperNegatedFilterLifted() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE NOT (cnt > 1)
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperNonTotalFilterLifted() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // cnt < 2 accepts the zero row but rejects a count of 2
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt < 2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\tnull
                            2\t0
                            """);
        });
    }

    // A lifted wrapper filter and a bind-variable LIMIT compose into one guard:
    // the compensated value must pass the filter AND the limit must keep row 1.
    @Test
    public void testNestedLateralLeftCountWrapperNonTotalFilterLiftedBindVarLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            String sql = """
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt < 1
                        LIMIT :lim
                    ) l1
                    ORDER BY t0.a
                    """;

            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    a\tcnt
                    1\tnull
                    2\t0
                    """);

            bindVariableService.setLong("lim", 0);
            assertQuery(sql).noLeakCheck().returns("""
                    a\tcnt
                    1\tnull
                    2\tnull
                    """);

            bindVariableService.setLong("lim", 1);
            assertQuery(sql).noLeakCheck().returns("""
                    a\tcnt
                    1\tnull
                    2\t0
                    """);
        });
    }

    // Lifting a filter is only safe while the body projects nothing but the
    // count: every other column would then be exposed to rows the filter removed,
    // and only the count is compensated. With a second column present the filter
    // must stay inside the body, so the row it rejects stays gone in full.
    @Test
    public void testNestedLateralLeftCountWrapperNonTotalFilterNotLiftedWhenBodyHasOtherColumns() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt, l1.tag
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt, tag
                        FROM (
                            SELECT count(*) AS cnt, 'T' AS tag
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt < 2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt\ttag
                            1\tnull\t
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperUnionAllEmptyBranch() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            // the second branch is provably empty for every outer row, so the union
            // contributes exactly the first branch: one row per outer row.
            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        UNION ALL
                        SELECT cnt
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted2
                        WHERE cnt > 1000
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftCountWrapperWildcardFilter() throws Exception {
        assertMemoryLeak(() -> {
            createT0("(1), (2)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT count(*) AS cnt
                            FROM t2
                            WHERE t2.x = t0.a
                        ) counted
                        WHERE cnt >= 0
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tcnt
                            1\t2
                            2\t0
                            """);
        });
    }

    // LEFT lateral over an intermediate LEFT lateral count: the LEFT inner
    // branch takes the join-branch push-down path instead of the per-side
    // push, and must produce the same cnt=0 compensation.
    @Test
    public void testNestedLateralLeftOverLeftCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftOverLeftCountArithmetic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.val
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.val
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count(*) + 2 AS val FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tval
                            1\t10\t3
                            2\t20\t2
                            """);
        });
    }

    @Test
    public void testNestedLateralLeftOverLeftCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            createT2("(1), (1)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.cnt
                    FROM t0
                    LEFT JOIN LATERAL (
                        SELECT l2.cnt
                        FROM t1
                        LEFT JOIN LATERAL (
                            SELECT count_distinct(x) AS cnt FROM t2 WHERE t2.x = t0.a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tb\tcnt
                            1\t10\t1
                            2\t20\t0
                            """);
        });
    }

    // Adjacent pin: nested CROSS lateral sum with a skip-level unqualified
    // correlated ref. Every outer row matches, so no compensation fires; the
    // decorrelated aggregate must still evaluate per outer row.
    // The innermost body's LIMIT reads g.m, an outer column two levels up; the rows match the same query with
    // g.m substituted as a literal per row of g.
    @Test
    public void testNestedLateralLimitReadsOuterColumnTwoLevelsUp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g (id INT, m INT)");
            execute("INSERT INTO g VALUES (1, 1), (2, 2), (3, 0)");
            execute("CREATE TABLE p (ok INT)");
            execute("INSERT INTO p VALUES (1), (1), (2), (3), (NULL), (4)");
            execute("CREATE TABLE t (k INT, v LONG)");
            execute("INSERT INTO t VALUES (1, 10), (1, 11), (2, 20), (2, 21), (NULL, 7), (0, 1)");

            final String innerRows = """
                    id\tok\tv
                    1\tnull\t7
                    1\t1\t10
                    1\t1\t10
                    1\t2\t20
                    2\tnull\t7
                    2\t1\t10
                    2\t1\t10
                    2\t1\t11
                    2\t1\t11
                    2\t2\t20
                    2\t2\t21
                    """;
            final String cross = """
                    SELECT g.id, x.ok, x.v FROM g CROSS JOIN LATERAL (
                        SELECT p.ok, s.v FROM p CROSS JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT g.m) s
                    ) x ORDER BY 1, 2, 3
                    """;
            assertQuery(cross).noLeakCheck().expectSize().returns(innerRows);
            assertQuery("""
                    SELECT * FROM (
                        SELECT 1 id, p.ok, s.v FROM p CROSS JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 1) s
                        UNION ALL
                        SELECT 2 id, p.ok, s.v FROM p CROSS JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 2) s
                        UNION ALL
                        SELECT 3 id, p.ok, s.v FROM p CROSS JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 0) s
                    ) ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns(innerRows);

            final String leftRows = """
                    id\tok\tv
                    1\tnull\t7
                    1\t1\t10
                    1\t1\t10
                    1\t2\t20
                    1\t3\tnull
                    1\t4\tnull
                    2\tnull\t7
                    2\t1\t10
                    2\t1\t10
                    2\t1\t11
                    2\t1\t11
                    2\t2\t20
                    2\t2\t21
                    2\t3\tnull
                    2\t4\tnull
                    3\tnull\tnull
                    3\t1\tnull
                    3\t1\tnull
                    3\t2\tnull
                    3\t3\tnull
                    3\t4\tnull
                    """;
            final String left = """
                    SELECT g.id, x.ok, x.v FROM g LEFT JOIN LATERAL (
                        SELECT p.ok, s.v FROM p LEFT JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT g.m) s ON true
                    ) x ON true ORDER BY 1, 2, 3
                    """;
            assertQuery(left).noLeakCheck().returns(leftRows);
            assertQuery("""
                    SELECT * FROM (
                        SELECT 1 id, p.ok, s.v FROM p LEFT JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 1) s ON true
                        UNION ALL
                        SELECT 2 id, p.ok, s.v FROM p LEFT JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 2) s ON true
                        UNION ALL
                        SELECT 3 id, p.ok, s.v FROM p LEFT JOIN LATERAL (SELECT v FROM t WHERE t.k = p.ok ORDER BY v LIMIT 0) s ON true
                    ) ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns(leftRows);

            assertQuery("""
                    SELECT g.id, x.ok, x.c FROM g CROSS JOIN LATERAL (
                        SELECT p.ok, s.c FROM p CROSS JOIN LATERAL (SELECT count() c FROM t WHERE t.k = p.ok LIMIT g.m) s
                    ) x ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tok\tc
                            1\tnull\t1
                            1\t1\t2
                            1\t1\t2
                            1\t2\t2
                            1\t3\t0
                            1\t4\t0
                            2\tnull\t1
                            2\t1\t2
                            2\t1\t2
                            2\t2\t2
                            2\t3\t0
                            2\t4\t0
                            """);

            execute("INSERT INTO g VALUES (4, -1)");
            assertQuery(cross).noLeakCheck().failsWith("negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
            assertQuery(left).noLeakCheck().failsWith("negative LIMIT is not supported in a correlated lateral sub-query [limit=-1]");
        });
    }

    @Test
    public void testNestedLateralSkipLevelAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (1, 200), (2, 300)");

            assertQuery("""
                    SELECT t0.a, t0.b, l1.s
                    FROM t0
                    CROSS JOIN LATERAL (
                        SELECT l2.s
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT sum(v) AS s FROM t2 WHERE t2.x = a
                        ) l2
                    ) l1
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\ts
                            1\t10\t300
                            2\t20\t300
                            """);
        });
    }

    // Adjacent pin: outer WHERE on the outer table must not disturb the
    // skip-level correlated pushdown into the nested lateral branch.
    @Test
    public void testNestedLateralSkipLevelWherePushdown() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20), (3, 30)");
            createT1("(1)");
            execute("CREATE TABLE t2 (x INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (2, 200), (3, 300)");

            assertQuery("""
                    SELECT t0.a, l1.v
                    FROM t0
                    CROSS JOIN LATERAL (
                        SELECT l2.v
                        FROM t1
                        CROSS JOIN LATERAL (
                            SELECT v FROM t2 WHERE t2.x = a
                        ) l2
                    ) l1
                    WHERE t0.b < 30
                    ORDER BY t0.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tv
                            1\t100
                            2\t200
                            """);
        });
    }

    @Test
    public void testPerSidePushInnerBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_data (order_id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO base_data VALUES
                    (1, 'A', '2024-01-01T00:05:00.000000Z'),
                    (2, 'B', '2024-01-01T01:05:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.category, sub.trade_total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT b.category, t.trade_total
                        FROM base_data b
                        INNER JOIN (
                            SELECT sum(qty) AS trade_total, order_id
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY order_id
                        ) t ON b.order_id = t.order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcategory\ttrade_total
                            1\tA\t30.0
                            2\tB\t30.0
                            """);
        });
    }

    @Test
    public void testPerSidePushIntermediateLayerProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_data (order_id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO base_data VALUES
                    (1, 'A', '2024-01-01T00:05:00.000000Z'),
                    (2, 'B', '2024-01-01T01:05:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.trade_total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT s2.trade_total
                        FROM (
                            SELECT s1.trade_total
                            FROM (
                                SELECT t.trade_total
                                FROM base_data b
                                INNER JOIN (
                                    SELECT sum(qty) AS trade_total, order_id
                                    FROM trades
                                    WHERE order_id = o.id
                                    GROUP BY order_id
                                ) t ON b.order_id = t.order_id
                            ) s1
                        ) s2
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttrade_total
                            1\t30.0
                            2\t30.0
                            """);
        });
    }

    @Test
    public void testPerSidePushLeftBranchFallback() throws Exception {
        // LEFT branch inside the lateral subquery should NOT use per-side push
        // because LEFT preserves unmatched rows. This test verifies the normal
        // decorrelation still works for LEFT JOIN LATERAL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.id, coalesce(sub.total, 0) AS total
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT sum(val) AS total
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t30
                            2\t0
                            3\t0
                            """);
        });
    }

    @Test
    public void testPerSidePushMultipleBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_data (order_id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE returns (order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO base_data VALUES
                    (1, 'A', '2024-01-01T00:05:00.000000Z'),
                    (2, 'B', '2024-01-01T01:05:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO returns VALUES
                    (1, 5.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 15.0, '2024-01-01T01:30:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.category, sub.trade_total, sub.return_total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT b.category, t.trade_total, r.return_total
                        FROM base_data b
                        INNER JOIN (
                            SELECT sum(qty) AS trade_total, order_id
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY order_id
                        ) t ON b.order_id = t.order_id
                        INNER JOIN (
                            SELECT sum(qty) AS return_total, order_id
                            FROM returns
                            WHERE order_id = o.id
                            GROUP BY order_id
                        ) r ON b.order_id = r.order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcategory\ttrade_total\treturn_total
                            1\tA\t30.0\t5.0
                            2\tB\t30.0\t15.0
                            """);
        });
    }

    @Test
    public void testPerSidePushSimpleLateral() throws Exception {
        // Simple lateral join (no multi-table join inside the lateral subquery).
        // Per-side push is NOT applicable here since the main chain has correlation.
        // This test ensures normal decorrelation still works correctly.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.id, sub.total
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT sum(val) AS total
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t30
                            2\t30
                            """);
        });
    }

    @Test
    public void testRepeatedLiteralProjectionSourceLookup() throws Exception {
        assertQuery("""
                SELECT
                    x AS c01, x AS c02, x AS c03, x AS c04,
                    x AS c05, x AS c06, x AS c07, x AS c08,
                    x AS c09, x AS c10, x AS c11, x AS c12,
                    x AS c13, x AS c14, x AS c15, x AS c16
                FROM (SELECT 0 AS k0) s0
                CROSS JOIN (SELECT 1 AS k1) s1
                CROSS JOIN (SELECT 2 AS k2) s2
                CROSS JOIN (SELECT 3 AS k3) s3
                CROSS JOIN (SELECT 4 AS k4) s4
                CROSS JOIN (SELECT 5 AS k5) s5
                CROSS JOIN (SELECT 6 AS k6) s6
                CROSS JOIN (SELECT 42 AS x) s7
                """)
                .expectSize()
                .noRandomAccess()
                .returns("""
                        c01\tc02\tc03\tc04\tc05\tc06\tc07\tc08\tc09\tc10\tc11\tc12\tc13\tc14\tc15\tc16
                        42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42\t42
                        """);
    }

    @Test
    public void testScalarAggregateBodyExcludesWindowJoinBody() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (instrument_id INT, price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, 'A', '2024-01-01T00:01:00.000000Z'),
                    (1, 11.0, 'A', '2024-01-01T00:02:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    (9.5, 'A', '2024-01-01T00:00:30.000000Z')
                    """);

            // the WINDOW JOIN aggregates per driving row, so instrument 2 keeps no row at all
            assertQuery("""
                    SELECT i.id, sub.c
                    FROM instruments i
                    JOIN LATERAL (
                        SELECT count(*) AS c
                        FROM trades t
                        WINDOW JOIN quotes q ON tag
                            RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                        WHERE t.instrument_id = i.id
                    ) sub
                    ORDER BY i.id, sub.c
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t1
                            """);
        });
    }

    @Test
    public void testScalarCountBodyPreservesCrossLateralRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, venue SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'LSE', '2024-01-01T00:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    CROSS JOIN LATERAL (
                        SELECT count(*) AS cnt FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t1
                            2\t0
                            """);

            assertQuery("""
                    SELECT o.id, sub.m
                    FROM orders o
                    CROSS JOIN LATERAL (
                        SELECT max(ts) AS m FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tm
                            1\t2024-01-01T00:10:00.000000Z
                            2\t
                            """);

            assertQuery("""
                    SELECT o.id, sub.m
                    FROM orders o
                    JOIN LATERAL (
                        SELECT max(ts) AS m FROM trades WHERE order_id = o.id
                    ) sub ON true
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tm
                            1\t2024-01-01T00:10:00.000000Z
                            2\t
                            """);
        });
    }

    @Test
    public void testScalarAggregateWrappersPreserveCarriers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (1), (2), (3)");
            execute("CREATE TABLE i (k INT, v INT)");

            for (boolean hasRows : new boolean[]{false, true}) {
                if (hasRows) {
                    execute("INSERT INTO i VALUES (1, 10), (1, null), (3, null)");
                }
                for (boolean isLeft : new boolean[]{false, true}) {
                    assertQuery("SELECT o.k, l.c, l.s FROM o " + (isLeft ? "LEFT" : "CROSS") + " JOIN LATERAL ("
                            + "SELECT DISTINCT count(*) + count(v) + coalesce(sum(v), 0) c, sum(v) s "
                            + "FROM i WHERE i.k = o.k ORDER BY c DESC) l" + (isLeft ? " ON true" : "") + " ORDER BY o.k")
                            .noLeakCheck()
                            .returns(hasRows ? """
                                    k\tc\ts
                                    1\t13\t10
                                    1\t13\t10
                                    2\t0\tnull
                                    3\t1\tnull
                                    """ : """
                                    k\tc\ts
                                    1\t0\tnull
                                    1\t0\tnull
                                    2\t0\tnull
                                    3\t0\tnull
                                    """);
                    assertQuery("SELECT o.k, l.s FROM o " + (isLeft ? "LEFT" : "CROSS") + " JOIN LATERAL ("
                            + "SELECT DISTINCT sum(v) s FROM i WHERE i.k = o.k ORDER BY s) l"
                            + (isLeft ? " ON true" : "") + " ORDER BY o.k")
                            .noLeakCheck()
                            .returns(hasRows ? """
                                    k\ts
                                    1\t10
                                    1\t10
                                    2\tnull
                                    3\tnull
                                    """ : """
                                    k\ts
                                    1\tnull
                                    1\tnull
                                    2\tnull
                                    3\tnull
                                    """);
                }
            }
        });
    }

    @Test
    public void testScalarCountWrappersKeepFiltersAndLimits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1)");

            for (boolean isLeft : new boolean[]{false, true}) {
                final String join = "SELECT o.k, l.c FROM o " + (isLeft ? "LEFT" : "CROSS") + " JOIN LATERAL (";
                final String tail = ") l" + (isLeft ? " ON true" : "") + " ORDER BY o.k";
                final String scalar = "SELECT DISTINCT count(*) c FROM i WHERE i.k = o.k ORDER BY c";
                for (int lo = 0; lo < 2; lo++) {
                    for (int hi = 0; hi < 3; hi++) {
                        assertQuery(join + scalar + " LIMIT " + lo + "," + hi + tail)
                                .noLeakCheck()
                                .returns(Math.min(lo, hi) == 0 && Math.max(lo, hi) > 0 ? """
                                        k\tc
                                        1\t1
                                        2\t0
                                        """ : isLeft ? """
                                        k\tc
                                        1\tnull
                                        2\tnull
                                        """ : "k\tc\n");
                    }
                }
                assertQuery(join + "SELECT c FROM (" + scalar + ") WHERE c > 0" + tail)
                        .noLeakCheck()
                        .returns(isLeft ? """
                                k\tc
                                1\t1
                                2\tnull
                                """ : """
                                k\tc
                                1\t1
                                """);
            }
            assertQuery("""
                    SELECT o.k, l.c FROM o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT count(*) c FROM i WHERE i.k = o.k ORDER BY c
                    ) l ON o.k = 1
                    ORDER BY o.k
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            1\t1
                            2\tnull
                            """);
        });
    }

    @Test
    public void testScalarComputedOuterCrossJoinPreservesEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT)");
            execute("INSERT INTO outer_t VALUES (1), (2)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.k, s.z, s.n FROM outer_t o
                        CROSS JOIN LATERAL (SELECT o.k + 1 z, count() n FROM inner_t i WHERE i.k = o.k) s
                        ORDER BY o.k
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                k\tz\tn
                                1\t2\t1
                                2\t3\t0
                                """);
            }
        });
    }

    @Test
    public void testScalarComputedOuterDecimalOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT, d DECIMAL(18, 2))");
            execute("INSERT INTO outer_t VALUES (1, 1.25m), (2, null), (3, 2.50m)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1)");

            final ObjList<String> projections = new ObjList<>();
            projections.add("count() n");
            projections.add("o.k + 1 z, count() n");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (int j = 0; j < projections.size(); j++) {
                    assertQuery("SELECT o.k, s.n FROM outer_t o CROSS JOIN LATERAL (SELECT "
                            + projections.getQuick(j) + " FROM inner_t i WHERE i.k = o.k ORDER BY o.d + 1m) s ORDER BY o.k")
                            .noLeakCheck()
                            .expectSize(isFullFat)
                            .fullFatJoins(isFullFat)
                            .returns("""
                                    k\tn
                                    1\t1
                                    2\t0
                                    3\t0
                                    """);
                }
            }
        });
    }

    @Test
    public void testScalarComputedOuterExplicitGroupAndDistinctStayEmpty() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT)");
            execute("INSERT INTO outer_t VALUES (1), (2)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1)");

            final ObjList<String> bodies = new ObjList<>();
            bodies.add("SELECT o.k + 1 z, count() n FROM inner_t i WHERE i.k = o.k GROUP BY o.k + 1");
            bodies.add("SELECT o.k + 1 z, count() n FROM inner_t i WHERE i.k = o.k GROUP BY z");
            bodies.add("SELECT o.k + 1 z, count() n FROM inner_t i WHERE i.k = o.k GROUP BY 1");
            bodies.add("SELECT DISTINCT o.k + 1 z FROM inner_t i WHERE i.k = o.k");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (boolean isLeft : new boolean[]{false, true}) {
                    for (int j = 0; j < bodies.size(); j++) {
                        assertQuery("SELECT o.k, s.z FROM outer_t o " + (isLeft ? "LEFT" : "CROSS")
                                + " JOIN LATERAL (" + bodies.getQuick(j) + ") s"
                                + (isLeft ? " ON true" : "") + " ORDER BY o.k")
                                .noLeakCheck()
                                .expectSize(isFullFat && !isLeft)
                                .fullFatJoins(isFullFat)
                                .returns("k\tz\n1\t2\n" + (isLeft ? "2\tnull\n" : ""));
                    }
                }
            }
        });
    }

    @Test
    public void testScalarComputedOuterLeftJoinPreservesEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT)");
            execute("INSERT INTO outer_t VALUES (1), (2)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.k, s.z, s.n FROM outer_t o
                        LEFT JOIN LATERAL (SELECT o.k + 1 z, count() n FROM inner_t i WHERE i.k = o.k) s ON true
                        ORDER BY o.k
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                k\tz\tn
                                1\t2\t1
                                2\t3\t0
                                """);
            }
        });
    }

    @Test
    public void testScalarComputedOuterNullableAndFoldedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (id INT, k INT, txt STRING)");
            execute("INSERT INTO outer_t VALUES (1, 1, 'a'), (2, 2, null), (3, null, 'c')");
            execute("CREATE TABLE inner_t (k INT)");

            final ObjList<String> orders = new ObjList<>();
            orders.add("typeof(i.k) || o.txt || 'x'");
            orders.add("count() + coalesce(sum(i.k), 0) + coalesce(o.k, 10)");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (boolean isLeft : new boolean[]{false, true}) {
                    for (int j = 0; j < orders.size(); j++) {
                        assertQuery("SELECT o.id, s.z, s.fallback, s.folded, s.n, s.total FROM outer_t o "
                                + (isLeft ? "LEFT" : "CROSS") + " JOIN LATERAL ("
                                + "SELECT o.k + 1 z, (coalesce(o.k, 10) + 1)::LONG fallback, "
                                + "typeof(i.k) || o.txt folded, count() n, sum(i.k) total "
                                + "FROM inner_t i WHERE i.k = o.k ORDER BY " + orders.getQuick(j) + ") s"
                                + (isLeft ? " ON true" : "") + " ORDER BY o.id")
                                .noLeakCheck()
                                .expectSize(isFullFat && !isLeft)
                                .fullFatJoins(isFullFat)
                                .returns("""
                                        id\tz\tfallback\tfolded\tn\ttotal
                                        1\t2\t2\tINTa\t0\tnull
                                        2\t3\t3\tINT\t0\tnull
                                        3\tnull\t11\tINTc\t0\tnull
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testScalarComputedOuterOnRejectsRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT)");
            execute("INSERT INTO outer_t VALUES (1), (2), (3)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1), (2), (2)");

            final ObjList<String> projections = new ObjList<>();
            projections.add("o.k + 1 z, count() n");
            projections.add("count() n, o.k + 1 z");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (int j = 0; j < projections.size(); j++) {
                    assertQuery("SELECT o.k, s.z + s.z doubled, coalesce(s.z, -1) fallback, s.z again, s.n "
                            + "FROM outer_t o LEFT JOIN LATERAL (SELECT " + projections.getQuick(j)
                            + " FROM inner_t i WHERE i.k = o.k) s ON s.n = 0 ORDER BY o.k")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .returns("""
                                    k\tdoubled\tfallback\tagain\tn
                                    1\tnull\t-1\tnull\tnull
                                    2\tnull\t-1\tnull\tnull
                                    3\t8\t4\t4\t0
                                    """);
                }
            }
        });
    }

    @Test
    public void testScalarComputedOuterTwoDependencies() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE outer_t (k INT, j INT)");
            execute("INSERT INTO outer_t VALUES (1, 10), (1, 20), (2, null)");
            execute("CREATE TABLE inner_t (k INT)");
            execute("INSERT INTO inner_t VALUES (1)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                for (boolean isEmpty : new boolean[]{false, true}) {
                    assertQuery("SELECT o.k, o.j, s.z, s.n FROM outer_t o CROSS JOIN LATERAL ("
                            + "SELECT o.k + coalesce(o.j, 30) z, count() n FROM inner_t i WHERE "
                            + (isEmpty ? "i.k < 0" : "i.k = o.k") + ") s ORDER BY o.k, o.j")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .returns("k\tj\tz\tn\n1\t10\t11\t" + (isEmpty ? 0 : 1)
                                    + "\n1\t20\t21\t" + (isEmpty ? 0 : 1) + "\n2\tnull\t32\t0\n");
                }
            }
        });
    }

    @Test
    public void testScalarCountOnDoesNotRewriteInsertedGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1), (2)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.k, s.z FROM o
                        LEFT JOIN LATERAL (SELECT o.k z, count() n FROM i WHERE i.k = o.k) s
                        ON s.n = 0 ORDER BY o.k
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                k\tz
                                1\tnull
                                2\tnull
                                """);
            }
        });
    }

    @Test
    public void testScalarCountOnGuardedExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1), (2)");

            final ObjList<String> projections = new ObjList<>();
            projections.add("o.k z, count() n");
            projections.add("count() n, o.k z");
            projections.add("99 z, count() n");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (int j = 0; j < projections.size(); j++) {
                    assertQuery("SELECT o.k, s.z + s.z doubled, coalesce(s.z, -1) fallback, s.z again, s.n "
                            + "FROM o LEFT JOIN LATERAL (SELECT " + projections.getQuick(j)
                            + " FROM i WHERE i.k = o.k) s ON s.n = 0 ORDER BY o.k")
                            .noLeakCheck()
                            .fullFatJoins(isFullFat)
                            .returns("""
                                    k\tdoubled\tfallback\tagain\tn
                                    1\tnull\t-1\tnull\tnull
                                    2\tnull\t-1\tnull\tnull
                                    """);
                }
            }
        });
    }

    @Test
    public void testScalarCountOnGuardedMixedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1), (2), (2)");

            for (boolean isFullFat : new boolean[]{false, true}) {
                assertQuery("""
                        SELECT o.k, s.z, s.n FROM o
                        LEFT JOIN LATERAL (SELECT o.k z, count() n FROM i WHERE i.k = o.k) s
                        ON s.n <> 1 ORDER BY o.k
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                k\tz\tn
                                1\tnull\tnull
                                2\t2\t2
                                3\t3\t0
                                """);
                assertQuery("""
                        SELECT o.k, s.z, s.n FROM o
                        LEFT JOIN LATERAL (SELECT o.k z, count() n FROM i WHERE i.k = o.k GROUP BY o.k) s
                        ON s.n <> 1 ORDER BY o.k
                        """)
                        .noLeakCheck()
                        .fullFatJoins(isFullFat)
                        .returns("""
                                k\tz\tn
                                1\tnull\tnull
                                2\t2\t2
                                3\tnull\tnull
                                """);
            }
        });
    }

    @Test
    public void testScalarCountWrappersPreserveEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2)");
            execute("CREATE TABLE i (k INT)");
            execute("INSERT INTO i VALUES (1)");

            final ObjList<String> bodies = new ObjList<>();
            bodies.add("SELECT count(*) c FROM i WHERE i.k = o.k");
            bodies.add("SELECT count(*) c FROM i WHERE i.k = o.k LIMIT 1");
            bodies.add("SELECT DISTINCT count(*) c FROM i WHERE i.k = o.k");
            bodies.add("SELECT count(*) c FROM i WHERE i.k = o.k ORDER BY c");
            bodies.add("SELECT DISTINCT count(*) c FROM i WHERE i.k = o.k ORDER BY c");
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (boolean isLeft : new boolean[]{false, true}) {
                    for (int j = 0; j < bodies.size(); j++) {
                        assertQuery("SELECT o.k, l.c FROM o " + (isLeft ? "LEFT" : "CROSS")
                                + " JOIN LATERAL (" + bodies.getQuick(j) + ") l"
                                + (isLeft ? " ON true" : "") + " ORDER BY o.k")
                                .noLeakCheck()
                                .fullFatJoins(isFullFat)
                                .returns("""
                                        k\tc
                                        1\t1
                                        2\t0
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testT01ScanInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, o.customer, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcustomer\tqty
                            1\tAlice\t10.0
                            1\tAlice\t20.0
                            2\tBob\t30.0
                            3\tCharlie\t40.0
                            3\tCharlie\t50.0
                            """);
        });
    }

    // T02: Scan + WHERE, LEFT, equality correlation — NULL fill for unmatched rows
    @Test
    public void testT02ScanLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, customer STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'Alice', '2024-01-01T00:00:00.000000Z'),
                    (2, 'Bob', '2024-01-01T01:00:00.000000Z'),
                    (3, 'Charlie', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:45:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, o.customer, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcustomer\tqty
                            1\tAlice\t10.0
                            1\tAlice\t20.0
                            2\tBob\tnull
                            3\tCharlie\tnull
                            """);
        });
    }

    // T03: GROUP BY + SUM, INNER, equality correlation — GROUP BY expansion
    @Test
    public void testT03GroupByInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, o.customer, t.total_qty
                    FROM orders o
                    JOIN LATERAL (SELECT sum(qty) AS total_qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcustomer\ttotal_qty
                            1\tAlice\t30.0
                            2\tBob\t30.0
                            3\tCharlie\t90.0
                            """);
        });
    }

    @Test
    public void testT04GroupByCountLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT count(*) AS cnt FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    // T05: Window(sum OVER), INNER, equality correlation — PARTITION BY expansion
    @Test
    public void testT05WindowInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, t.qty, t.running_total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, sum(qty) OVER (ORDER BY ts) AS running_total
                        FROM trades
                        WHERE order_id = o.id
                    ) t
                    WHERE o.id IN (1, 3)
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\trunning_total
                            1\t10.0\t10.0
                            1\t20.0\t30.0
                            3\t40.0\t40.0
                            3\t50.0\t90.0
                            """);
        });
    }

    @Test
    public void testT06WindowWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mm (mm_id INT, symbol STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE fills (id INT, mm_id INT, symbol STRING, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO mm VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 1, 'AAPL', 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'AAPL', 200.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'AAPL', 150.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 'GOOG', 300.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 'GOOG', 400.0, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT m.mm_id, m.symbol, f.qty, f.running_sum
                    FROM mm m
                    JOIN LATERAL (
                        SELECT qty, sum(qty) OVER (ORDER BY ts) AS running_sum
                        FROM fills
                        WHERE mm_id = m.mm_id AND symbol = m.symbol AND qty >= 150.0
                    ) f
                    ORDER BY m.mm_id, f.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            mm_id\tsymbol\tqty\trunning_sum
                            1\tAAPL\t150.0\t350.0
                            1\tAAPL\t200.0\t200.0
                            2\tGOOG\t300.0\t300.0
                            2\tGOOG\t400.0\t700.0
                            """);
        });
    }

    // T07: ORDER BY + LIMIT, INNER, equality correlation — row_number rewrite
    @Test
    public void testT07LimitInner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, customer STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'Alice', '2024-01-01T00:00:00.000000Z'),
                    (2, 'Bob', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z'),
                    (6, 2, 60.0, '2024-01-01T01:30:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, o.customer, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id ORDER BY qty DESC LIMIT 2) t
                    ORDER BY o.id, t.qty DESC
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcustomer\tqty
                            1\tAlice\t30.0
                            1\tAlice\t20.0
                            2\tBob\t60.0
                            2\tBob\t50.0
                            """);
        });
    }

    // T08: DISTINCT, INNER, equality correlation
    @Test
    public void testT08DistinctInner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'A', '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'A', '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'B', '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 'C', '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 'C', '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.category
                    FROM orders o
                    JOIN LATERAL (SELECT DISTINCT category FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory
                            1\tA
                            1\tB
                            2\tC
                            """);
        });
    }

    // T09: UNION ALL, INNER, equality correlation
    @Test
    public void testT09UnionAll() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades_a VALUES (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'), (2, 2, 20.0, '2024-01-01T01:10:00.000000Z')");
            execute("INSERT INTO trades_b VALUES (1, 1, 30.0, '2024-01-01T00:20:00.000000Z'), (2, 2, 40.0, '2024-01-01T01:20:00.000000Z')");

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        UNION ALL
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t30.0
                            2\t20.0
                            2\t40.0
                            """);
        });
    }

    // T100: LEFT LATERAL count referenced in expressions — coalesce must wrap nested refs too
    @Test
    public void testT100LeftCountInExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (1, '2024-01-01T00:20:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            // order 3 has no trades: cnt should be 0, cnt + 1 should be 1 (not NULL)
            assertQuery("""
                    SELECT o.id, sub.cnt, sub.cnt + 1 AS cnt_plus_one
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\tcnt_plus_one
                            1\t2\t3
                            2\t1\t2
                            3\t0\t1
                            """);
        });
    }

    // T100: RIGHT JOIN branch inside lateral subquery with correlated ON
    @Test
    public void testT100RightJoinBranchInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z')
                    """);
            // Adjustments exist for both orders, but trades only for order 1
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // RIGHT JOIN: adjustments is the preserved side
            // For order 1: adj(1,1.5) matches trades(1,10),(1,20) → (10,1.5),(20,1.5)
            // For order 2: adj(2,2.0) has no matching trades → (null,2.0)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        RIGHT JOIN adjustments a ON a.order_id = t.order_id
                        WHERE a.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            1\t20.0\t1.5
                            2\tnull\t2.0
                            """);
        });
    }

    // T100b: FULL OUTER JOIN branch inside lateral subquery
    @Test
    public void testT100bFullOuterJoinBranchInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE refunds (order_id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z')
                    """);
            // Refund only for order 2
            execute("""
                    INSERT INTO refunds VALUES
                    (2, 5.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // FULL OUTER JOIN: both sides preserved
            // For order 1: trades match, no refunds → (10, null), (20, null)
            // For order 2: no trades, refund matches → (null, 5.0)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.amount
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, r.amount
                        FROM trades t
                        FULL OUTER JOIN refunds r ON r.order_id = t.order_id
                        WHERE t.order_id = o.id OR r.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tamount
                            1\t10.0\tnull
                            1\t20.0\tnull
                            2\tnull\t5.0
                            """);
        });
    }

    // T100c: mixed LEFT + RIGHT join branches inside lateral subquery
    @Test
    public void testT100cMixedLeftRightJoinBranchesInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE discounts (order_id INT, disc DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            // Adjustments only for order 1
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z')
                    """);
            // Discounts only for order 2
            execute("""
                    INSERT INTO discounts VALUES
                    (2, 0.8, '2024-01-01T01:00:00.000000Z')
                    """);

            // LEFT JOIN adjustments: order 2 has no adj → null
            // RIGHT JOIN discounts: order 1 has no disc → trade(1,10) is dropped
            //   by RIGHT JOIN (only right side is preserved)
            // For order 1: no matching discount → RIGHT JOIN drops all rows → empty
            // For order 2: trade(30) matches disc(0.8), no adj → (30, null, 0.8)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj, sub.disc
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj, d.disc
                        FROM trades t
                        LEFT JOIN adjustments a ON a.order_id = t.order_id
                        RIGHT JOIN discounts d ON d.order_id = t.order_id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj\tdisc
                            2\t30.0\tnull\t0.8
                            """);
        });
    }

    // T102: WINDOW JOIN inside lateral subquery
    @Test
    public void testT102WindowJoinInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (instrument_id INT, price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (price DOUBLE, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, 'A', '2024-01-01T00:01:00.000000Z'),
                    (1, 11.0, 'A', '2024-01-01T00:02:00.000000Z'),
                    (2, 20.0, 'B', '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    (9.5, 'A', '2024-01-01T00:00:30.000000Z'),
                    (10.5, 'A', '2024-01-01T00:01:30.000000Z'),
                    (19.0, 'B', '2024-01-01T00:00:30.000000Z')
                    """);

            // WINDOW JOIN inside lateral: for each instrument, compute
            // sum of (trade_price + quote_price) over a time window
            assertQuery("""
                    SELECT i.id, sub.sum
                    FROM instruments i
                    JOIN LATERAL (
                        SELECT sum(t.price + q.price) AS sum
                        FROM trades t
                        WINDOW JOIN quotes q ON tag
                            RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW
                        WHERE t.instrument_id = i.id
                    ) sub
                    ORDER BY i.id, sub.sum
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	sum
                            1	19.5
                            1	42.0
                            2	39.0
                            """);
        });
    }

    @Test
    public void testT102aHorizonJoinInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, symbol SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (symbol SYMBOL, bid DOUBLE, ask DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('AAPL', 100.0, '2024-01-01T00:01:00.000000Z'),
                    ('GOOG', 200.0, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    ('AAPL', 99.0, 101.0, '2024-01-01T00:00:30.000000Z'),
                    ('AAPL', 100.0, 102.0, '2024-01-01T00:01:30.000000Z'),
                    ('GOOG', 198.0, 202.0, '2024-01-01T00:00:30.000000Z'),
                    ('GOOG', 199.0, 201.0, '2024-01-01T00:02:00.000000Z')
                    """);

            assertQuery("""
                    SELECT i.id, sub.horizon_sec, sub.avg_mid
                    FROM instruments i
                    JOIN LATERAL (
                        SELECT h.offset / 1_000_000 AS horizon_sec,
                               avg((q.bid + q.ask) / 2) AS avg_mid
                        FROM trades t
                        HORIZON JOIN quotes q ON (symbol)
                            LIST (0, 1s) AS h
                        WHERE t.symbol = i.symbol
                        GROUP BY horizon_sec
                    ) sub
                    ORDER BY i.id, sub.horizon_sec
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\thorizon_sec\tavg_mid
                            1\t0\t100.0
                            1\t1\t100.0
                            2\t0\t200.0
                            2\t1\t200.0
                            """);
        });
    }

    @Test
    public void testT102bHorizonJoinRangeInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, symbol SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (symbol SYMBOL, bid DOUBLE, ask DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('AAPL', 100.0, 10.0, '2024-01-01T00:01:00.000000Z'),
                    ('AAPL', 101.0, 20.0, '2024-01-01T00:02:00.000000Z'),
                    ('GOOG', 200.0, 30.0, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    ('AAPL', 99.0, 101.0, '2024-01-01T00:00:30.000000Z'),
                    ('AAPL', 100.0, 102.0, '2024-01-01T00:01:30.000000Z'),
                    ('GOOG', 198.0, 202.0, '2024-01-01T00:00:30.000000Z')
                    """);

            // RANGE FROM 0s TO 0s STEP 1s = single offset at 0 (ASOF match)
            // For instrument 1: 2 trades → avg(mid) at horizon 0
            // For instrument 2: 1 trade → avg(mid) at horizon 0
            assertQuery("""
                    SELECT i.id, sub.n AS count, sub.avg_mid
                    FROM instruments i
                    JOIN LATERAL (
                        SELECT count() AS n, avg((q.bid + q.ask) / 2) AS avg_mid
                        FROM trades t
                        HORIZON JOIN quotes q ON (symbol)
                            RANGE FROM 0s TO 0s STEP 1s AS h
                        WHERE t.symbol = i.symbol
                    ) sub
                    ORDER BY i.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcount\tavg_mid
                            1\t2\t100.5
                            2\t1\t200.0
                            """);
        });
    }

    @Test
    public void testT102cLeftLateralHorizonJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, symbol SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (symbol SYMBOL, bid DOUBLE, ask DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T00:00:00.000000Z'),
                    (3, 'MSFT', '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('AAPL', 100.0, '2024-01-01T00:01:00.000000Z'),
                    ('GOOG', 200.0, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    ('AAPL', 99.0, 101.0, '2024-01-01T00:00:30.000000Z'),
                    ('GOOG', 198.0, 202.0, '2024-01-01T00:00:30.000000Z')
                    """);

            // MSFT has no trades, so scalar count returns 0 while avg remains NULL
            assertQuery("""
                    SELECT i.id, sub.n, sub.avg_mid
                    FROM instruments i
                    LEFT JOIN LATERAL (
                        SELECT count() AS n, avg((q.bid + q.ask) / 2) AS avg_mid
                        FROM trades t
                        HORIZON JOIN quotes q ON (symbol)
                            RANGE FROM 0s TO 0s STEP 1s AS h
                        WHERE t.symbol = i.symbol
                    ) sub ON true
                    ORDER BY i.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	n	avg_mid
                            1	1	100.0
                            2	1	200.0
                            3	0	null
                            """);
        });
    }

    @Test
    public void testT102dLeftLateralHorizonJoinImplicitKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE instruments (id INT, symbol SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE trades (symbol SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE quotes (symbol SYMBOL, bid DOUBLE, ask DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO instruments VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'MSFT', '2024-01-01T00:00:00.000000Z')
                    """);
            execute("INSERT INTO trades VALUES ('AAPL', 100.0, '2024-01-01T00:01:00.000000Z')");
            execute("""
                    INSERT INTO quotes VALUES
                    ('AAPL', 99.0, 101.0, '2024-01-01T00:00:30.000000Z'),
                    ('AAPL', 100.0, 102.0, '2024-01-01T00:01:30.000000Z')
                    """);

            assertQuery("""
                    SELECT i.id, sub.horizon_sec, sub.n
                    FROM instruments i
                    LEFT JOIN LATERAL (
                        SELECT h.offset / 1_000_000 AS horizon_sec, count() AS n
                        FROM trades t
                        HORIZON JOIN quotes q ON (symbol)
                            LIST (0, 1s) AS h
                        WHERE t.symbol = i.symbol
                    ) sub ON true
                    ORDER BY i.id, sub.horizon_sec
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\thorizon_sec\tn
                            1\t0\t1
                            1\t1\t1
                            2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testT103ReplaceColumnRefBinaryExpr() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.order_id + 1 AS next_id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT order_id, qty FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tnext_id\tqty
                            1\t2\t10.0
                            2\t3\t30.0
                            """);
        });
    }

    @Test
    public void testT103bReplaceColumnRefMultiArgFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, qty DOUBLE, qty2 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, null, '2024-01-01T00:10:00.000000Z'),
                    (2, null, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, coalesce(sub.qty, sub.qty2, 0) AS result
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, qty2 FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tresult
                            1\t10.0
                            2\t30.0
                            """);
        });
    }

    // T103c: nested expressions in outer SELECT — (sub.qty * 2) + (sub.qty - 1).
    @Test
    public void testT103cReplaceColumnRefNestedExpr() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // (10*2)+(10-1)=29, (30*2)+(30-1)=89
            assertQuery("""
                    SELECT o.id, (sub.qty * 2) + (sub.qty - 1) AS result
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tresult
                            1\t29.0
                            2\t89.0
                            """);
        });
    }

    // T104: self-join lateral — lateral subquery queries the same table as outer
    @Test
    public void testT104SelfJoinLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, parent_id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 0, 100.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, 50.0, '2024-01-01T01:00:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T02:00:00.000000Z'),
                    (4, 2, 20.0, '2024-01-01T03:00:00.000000Z')
                    """);

            // Self-join: for each order, find child orders (where parent_id = o.id)
            assertQuery("""
                    SELECT o.id, sub.child_id, sub.child_amount
                    FROM orders o
                    JOIN LATERAL (
                        SELECT id AS child_id, amount AS child_amount
                        FROM orders
                        WHERE parent_id = o.id
                    ) sub
                    ORDER BY o.id, sub.child_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tchild_id\tchild_amount
                            1\t2\t50.0
                            1\t3\t30.0
                            2\t4\t20.0
                            """);
        });
    }

    @Test
    public void testT105UnsupportedJoinLateralError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            assertQuery("SELECT * FROM t1 ASOF JOIN LATERAL (SELECT * FROM t2 WHERE x = t1.x) t")
                    .fails(27, "LATERAL is only supported with INNER, LEFT, or CROSS joins");

            assertQuery("SELECT * FROM t1 SPLICE JOIN LATERAL (SELECT * FROM t2 WHERE x = t1.x) t")
                    .fails(29, "LATERAL is only supported with INNER, LEFT, or CROSS joins");

            assertQuery("SELECT * FROM t1 FULL OUTER JOIN LATERAL (SELECT * FROM t2 WHERE x = t1.x) t ON true")
                    .fails(33, "LATERAL is only supported with INNER, LEFT, or CROSS joins");
        });
    }

    // T106: LEFT JOIN with correlated ON inside lateral
    @Test
    public void testT106LeftJoinCorrelatedOnSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            // Adjustment only for order 1
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z')
                    """);

            // LEFT JOIN ON a.order_id = o.id: correlated ON
            // Order 2's trade has no matching adjustment → adj = NULL
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        LEFT JOIN adjustments a ON a.order_id = o.id AND a.order_id = t.order_id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            2\t30.0\tnull
                            """);
        });
    }

    // T106b: RIGHT JOIN with correlated ON inside lateral.
    @Test
    public void testT106bRightJoinCorrelatedOnSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z')
                    """);
            // Adjustments for both orders
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // RIGHT JOIN ON a.order_id = o.id: preserves all adjustments,
            // but WHERE a.order_id = o.id filters after join.
            // o.id=1: trade(10)+adj(1.5) match; adj(2.0) preserved by RIGHT
            //   but WHERE filters it (2≠1) → only (10, 1.5)
            // o.id=2: no trades; adj(2.0) preserved, WHERE passes (2=2) → (null, 2.0)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        RIGHT JOIN adjustments a ON a.order_id = o.id AND a.order_id = t.order_id
                        WHERE a.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.adj
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            2\tnull\t2.0
                            """);
        });
    }

    // T106c: FULL OUTER JOIN with correlated ON inside lateral
    @Test
    public void testT106cFullOuterJoinCorrelatedOnSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE refunds (order_id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z')
                    """);
            execute("""
                    INSERT INTO refunds VALUES
                    (2, 5.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // FULL OUTER: both sides preserved
            // o.id=1: trades match, no refunds with order_id=1 → (10, null), (20, null)
            // o.id=2: no trades with order_id=2, refund(5.0) with order_id=2 → (null, 5.0)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.amount
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, r.amount
                        FROM trades t
                        FULL OUTER JOIN refunds r ON r.order_id = t.order_id
                        WHERE t.order_id = o.id OR r.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tamount
                            1\t10.0\tnull
                            1\t20.0\tnull
                            2\tnull\t5.0
                            """);
        });
    }

    // T106d: RIGHT JOIN with correlated ON — subquery branch (not table model)
    @Test
    public void testT106dRightJoinSubqueryBranchCorrelatedOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, active INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, 1, '2024-01-01T01:00:00.000000Z')
                    """);

            // RIGHT JOIN with subquery branch + correlated ON.
            // Correlated ON rewritten in place, not moved to WHERE
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        RIGHT JOIN (SELECT order_id, adj FROM adjustments WHERE active = 1) a
                            ON a.order_id = o.id AND a.order_id = t.order_id
                        WHERE a.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            2\tnull\t2.0
                            """);
        });
    }

    // T106e: LEFT JOIN with non-equality correlated ON inside lateral
    @Test
    public void testT106eLeftJoinNonEqCorrelatedOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE bonuses (trade_order_id INT, bonus DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 5.0, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO bonuses VALUES
                    (1, 100.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 200.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // LEFT JOIN ON with non-eq correlated predicate: b.bonus > o.min_qty
            // o.id=1 (min_qty=15): trades(10,20), bonus(100>15)→match → (10,100),(20,100)
            // o.id=2 (min_qty=5): trades(30), bonus(200>5)→match → (30,200)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.bonus
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, b.bonus
                        FROM trades t
                        LEFT JOIN bonuses b ON b.trade_order_id = t.order_id AND b.bonus > o.min_qty
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tbonus
                            1\t10.0\t100.0
                            1\t20.0\t100.0
                            2\t30.0\t200.0
                            """);
        });
    }

    // T106f: the sub-query branch of an outer join reads the outer column, and the WHERE equality of the
    // body equates it to another column of the branch. Per outer row, a b row stays when both its x and its
    // k equal the outer column, NULL equal to NULL: b row 21 for o.x = 1 and b row 24 for the NULL o.x.
    // Row 23 has the x of the NULL o.x and the k of o.x = 1, so neither outer row keeps it. Through c, the
    // WHERE equality names a column of another input, which keys the branch.
    @Test
    public void testT106fOuterJoinSubqueryBranchCorrelatedTwice() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, k INT, x INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, NULL), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1)");
            execute("INSERT INTO b VALUES (20, 5, 1), (21, 1, 1), (22, 7, NULL), (23, 1, NULL), (24, NULL, NULL)");
            execute("CREATE TABLE c (id INT, k INT)");
            execute("INSERT INTO c VALUES (30, 1), (31, 5)");
            final String[][] cases = {
                    {"RIGHT", "id, k, x", "s.k = o.x", "1\t10\t21\n2\tnull\t24\n"},
                    {"RIGHT", "id, k", "s.k = o.x", "1\t10\t21\n2\tnull\t24\n"},
                    {"RIGHT", "id, k, x", "s.k = o.x AND s.id > 21", "2\tnull\t24\n"},
                    {"RIGHT", "id, k, x", "s.x = o.x", "1\tnull\t20\n1\t10\t21\n2\tnull\t22\n2\tnull\t24\n2\t10\t23\n"},
                    {"FULL", "id, k, x", "s.k = o.x", "1\t10\t21\n2\tnull\t24\n"},
                    {"LEFT", "id, k, x", "s.k = o.x", "1\t10\t21\n"},
            };
            for (String[] c : cases) {
                assertQuery("SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (SELECT a.id aid, s.id sid FROM a " + c[0]
                        + " JOIN (SELECT " + c[1] + " FROM b WHERE x = o.x) s ON a.x = s.k WHERE " + c[2] + ") l ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .expectSize()
                        .returns("id\taid\tsid\n" + c[3]);
            }
            assertQuery("SELECT o.id, l.aid, l.sid FROM o LEFT JOIN LATERAL (SELECT a.id aid, s.id sid FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s"
                    + " ON a.x = s.k WHERE s.k = o.x) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .returns("""
                            id\taid\tsid
                            1\t10\t21
                            2\tnull\t24
                            3\tnull\tnull
                            """);
            assertQuery("SELECT o.id, l.aid, l.sid FROM o JOIN LATERAL (SELECT a.id aid, s.id sid FROM a RIGHT JOIN c ON a.x = c.k"
                    + " JOIN (SELECT id, k, x FROM b WHERE x = o.x) s ON s.k = c.k WHERE c.k = o.x) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tsid
                            1\t10\t21
                            """);
            assertQuery("SELECT o.id, l.n FROM o JOIN LATERAL (SELECT count(*) n FROM a RIGHT JOIN (SELECT id, k, x FROM b WHERE x = o.x) s"
                    + " ON a.x = s.k WHERE s.k = o.x) l ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns("""
                            id\tn
                            1\t1
                            2\t1
                            3\t0
                            """);
        });
    }

    @Test
    public void testT107CorrelatedJoinAboveDataSourceLevel() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // The join with adjustments is at the SELECT level (above trades),
            // not at the data source level.
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM (SELECT order_id, qty FROM trades WHERE order_id = o.id) t
                        JOIN adjustments a ON a.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            1\t20.0\t1.5
                            2\t30.0\t2.0
                            """);
        });
    }

    // UNION branch where only one branch is correlated, other is not.
    @Test
    public void testT108aTerminateNonCorrelatedUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE returns (order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO returns VALUES
                    (1, 5.0, '2024-01-01T00:30:00.000000Z')
                    """);

            // Both UNION branches correlated
            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades WHERE order_id = o.id
                        UNION ALL
                        SELECT qty FROM returns WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t5.0
                            1\t10.0
                            2\t30.0
                            """);
        });
    }

    // T108b: terminate=3 — deeply correlated, nested subquery itself has correlation.
    @Test
    public void testT108bTerminateDeepCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 5.0, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // WHERE has two correlations: order_id = o.id AND qty > o.min_qty
            // Both are at the table level → terminate=3 not needed, but tests
            // that non-eq correlation doesn't prevent correct results
            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id AND qty > o.min_qty
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            2\t30.0
                            """);
        });
    }

    @Test
    public void testT108cWhereCorrelatedOverNonCorrelatedSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'B', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 'A', 30.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'A', 40.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Inner FROM is a non-correlated subquery with GROUP BY.
            // Outer SELECT WHERE filters by o.id on the subquery result.
            // The GROUP BY runs once (un-multiplied); CROSS JOIN happens above it.
            assertQuery("""
                    SELECT o.id, sub.category, sub.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, total
                        FROM (SELECT order_id, category, sum(qty) AS total
                              FROM trades GROUP BY order_id, category)
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            1\tA\t10.0
                            1\tB\t20.0
                            2\tA\t70.0
                            """);
        });
    }

    // T109: correlated LIMIT with GROUP BY — each outer row limits its own group count
    @Test
    public void testT109CorrelatedLimitWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, max_categories INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, 2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'B', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'C', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'X', 40.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'Y', 50.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 'Z', 60.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // order 1: max_categories=1 → top 1 category by total
            // order 2: max_categories=2 → top 2 categories by total
            assertQuery("""
                    SELECT o.id, sub.category, sub.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        GROUP BY category
                        ORDER BY total DESC
                        LIMIT o.max_categories
                    ) sub
                    ORDER BY o.id, sub.total
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            1\tC\t30.0
                            2\tY\t50.0
                            2\tZ\t60.0
                            """);
        });
    }

    // T10: INTERSECT, INNER, equality correlation — per-group intersection
    @Test
    public void testT10Intersect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:11:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 1, 30.0, '2024-01-01T00:21:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // order 1: trades_a {10,20} ∩ trades_b {10,30} = {10}
            // order 2: trades_a {30} ∩ trades_b {30} = {30}
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        INTERSECT
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            2\t30.0
                            """);
        });
    }

    @Test
    public void testT110LargeDatasetLimitPerGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE large_orders AS (
                        SELECT x::INT AS id,
                               ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 3_600_000_000L) AS ts
                        FROM long_sequence(1000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE large_trades AS (
                        SELECT x::INT AS id,
                               ((x - 1) % 1000 + 1)::INT AS order_id,
                               x * 1.5 AS qty,
                               ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 60_000_000L) AS ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            assertQuery("""
                    SELECT count(*) AS count
                    FROM large_orders o
                    JOIN LATERAL (
                        SELECT qty FROM large_trades WHERE order_id = o.id ORDER BY qty LIMIT 3
                    ) t
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            3000
                            """);

            // LEFT JOIN with GROUP BY: every order gets a sum
            assertQuery("""
                    SELECT count(*) AS count
                    FROM large_orders o
                    LEFT JOIN LATERAL (
                        SELECT sum(qty) AS total FROM large_trades WHERE order_id = o.id
                    ) t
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
    public void testT110OuterAliasSaveStackTwoBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fees (order_id INT, fee DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fees VALUES
                    (1, 0.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 1.0, '2024-01-01T01:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.qty, sub.fee
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, f.fee
                        FROM (SELECT qty, order_id FROM trades WHERE order_id = o.id) t
                        JOIN (SELECT fee, order_id FROM fees WHERE order_id = o.id) f
                            ON f.order_id = t.order_id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tfee
                            1\t10.0\t0.5
                            1\t20.0\t0.5
                            2\t30.0\t1.0
                            """);
        });
    }

    @Test
    public void testT110bOuterAliasSaveStackThreeBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fees (order_id INT, fee DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE discounts (order_id INT, disc DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fees VALUES
                    (1, 0.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 1.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO discounts VALUES
                    (1, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (2, 0.2, '2024-01-01T01:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.qty, sub.fee, sub.disc
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, f.fee, d.disc
                        FROM (SELECT qty, order_id FROM trades WHERE order_id = o.id) t
                        JOIN (SELECT fee, order_id FROM fees WHERE order_id = o.id) f
                            ON f.order_id = t.order_id
                        JOIN (SELECT disc, order_id FROM discounts WHERE order_id = o.id) d
                            ON d.order_id = t.order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tfee\tdisc
                            1\t10.0\t0.5\t0.1
                            2\t30.0\t1.0\t0.2
                            """);
        });
    }

    @Test
    public void testT110cOuterAliasSaveStackMultipleOuterCols() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, category SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (order_id INT, cat SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE limits (order_id INT, cat SYMBOL, max_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 'B', 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO limits VALUES
                    (1, 'A', 100.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', 200.0, '2024-01-01T01:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.qty, sub.max_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, l.max_qty
                        FROM (SELECT qty, order_id FROM trades
                              WHERE order_id = o.id) t
                        JOIN (SELECT max_qty, order_id FROM limits
                              WHERE order_id = o.id AND cat = o.category) l
                            ON l.order_id = t.order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tmax_qty
                            1\t10.0\t100.0
                            2\t30.0\t200.0
                            """);
        });
    }

    @Test
    public void testT111LatestByPartitionByCorrelationColumn() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 40.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // PARTITION BY order_id is the same as the correlation column
            // LateralBinder should detect it's already present and skip adding
            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty
                        FROM trades
                        WHERE order_id = o.id
                        LATEST ON ts PARTITION BY order_id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            2\t40.0
                            """);
        });
    }

    // T112: Correlated subquery as join branch — triggers decorrelateJoinModelSubqueries
    @Test
    public void testT112CorrelatedSubqueryJoinBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, tag_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tags (id INT, order_id INT, label STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO tags VALUES
                    (1, 1, 'urgent', '2024-01-01T00:05:00.000000Z'),
                    (2, 2, 'normal', '2024-01-01T01:05:00.000000Z')
                    """);

            // JOIN with a correlated subquery: (SELECT ... WHERE order_id = o.id) is a
            // correlated nested model, triggering decorrelateJoinModelSubqueries to
            // clone the __qdb_outer_ref__ into the subquery
            assertQuery("""
                    SELECT o.id, sub.qty, sub.label
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, g.label
                        FROM trades t
                        JOIN (SELECT id, label FROM tags WHERE order_id = o.id) g ON g.id = t.tag_id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tlabel
                            1\t10.0\turgent
                            2\t30.0\tnormal
                            """);
        });
    }

    // T113: LATERAL JOIN without explicit alias — triggers lateralAlias==null path
    @Test
    public void testT113LateralJoinNoAlias() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id)
                    ORDER BY o.id, qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t20.0
                            2\t30.0
                            3\t40.0
                            3\t50.0
                            """);
        });
    }

    // T114: 3-branch CASE expression with outer refs — triggers args path
    // (paramCount >= 3 stores children in ExpressionNode.args, not lhs/rhs)
    @Test
    public void testT114CaseExprWithOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, lo DOUBLE, hi DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 10.0, 20.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 25.0, 35.0, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 5.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 15.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 25.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 40.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // 3-branch CASE (paramCount >= 3 → uses args list)
            // order 1 (lo=10,hi=20): 5→low, 15→mid, 25→high
            // order 2 (lo=25,hi=35): 20→low, 30→mid, 40→high
            assertQuery("""
                    SELECT o.id, sub.qty, sub.level
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty,
                               CASE WHEN qty < o.lo THEN 'low'
                                    WHEN qty < o.hi THEN 'mid'
                                    ELSE 'high' END AS level
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\tlevel
                            1\t5.0\tlow
                            1\t15.0\tmid
                            1\t25.0\thigh
                            2\t20.0\tlow
                            2\t30.0\tmid
                            2\t40.0\thigh
                            """);
        });
    }

    // T115: LEFT LATERAL with count in COALESCE — triggers wrapCountRefsWithCoalesce args path
    @Test
    public void testT115LeftLateralCountInCoalesce() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // LEFT lateral + count(*): order 3 has no trades → count should be 0
            // CASE wrapping count(*) tests the args path in wrapCountRefsWithCoalesce
            assertQuery("""
                    SELECT o.id, sub.cnt,
                           CASE
                               WHEN sub.cnt > 1 THEN 'multi'
                               WHEN sub.cnt = 1 THEN 'single'
                               ELSE 'none'
                           END AS label
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\tlabel
                            1\t2\tmulti
                            2\t1\tsingle
                            3\t0\tnone
                            """);
        });
    }

    // T116: Window function with correlated PARTITION BY inside lateral
    // Triggers LateralBinder.hasCorrelatedColumns window expression args path
    @Test
    public void testT116WindowFunctionCorrelatedPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, category SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // row_number() OVER (PARTITION BY o.category) — correlated PARTITION BY
            assertQuery("""
                    SELECT o.id, sub.qty, sub.rn
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty,
                               row_number() OVER (PARTITION BY o.category ORDER BY ts) AS rn
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\trn
                            1\t10.0\t1
                            1\t20.0\t2
                            2\t30.0\t1
                            """);
        });
    }

    // T11: Inner JOIN inside LATERAL, INNER, equality correlation — inner JOIN ON rewrite
    @Test
    public void testT11InnerJoinInLateral() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE products (id INT, order_id INT, name STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (id INT, product_id INT, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO products VALUES
                    (1, 1, 'Widget', '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 'Gadget', '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                    (1, 1, 9.99, '2024-01-01T00:20:00.000000Z'),
                    (2, 2, 19.99, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.name, t.price
                    FROM orders o
                    JOIN LATERAL (
                        SELECT p.name, pr.price
                        FROM products p
                        JOIN prices pr ON pr.product_id = p.id
                        WHERE p.order_id = o.id
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tprice
                            1\tWidget\t9.99
                            2\tGadget\t19.99
                            """);
        });
    }

    // T12: LATEST BY, INNER, equality correlation — PARTITION BY expansion
    @Test
    public void testT12LatestByInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'B', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 'A', 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 'B', 50.0, '2024-01-01T01:20:00.000000Z'),
                    (6, 2, 'B', 60.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // LATEST BY category per order — latest trade in each category per order
            assertQuery("""
                    SELECT o.id, t.category, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, qty FROM trades
                        WHERE order_id = o.id
                        LATEST ON ts PARTITION BY category
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\tqty
                            1\tA\t20.0
                            1\tB\t30.0
                            2\tA\t40.0
                            2\tB\t60.0
                            """);
        });
    }

    @Test
    public void testT13ScanRewritableNonEq() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 25.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 20.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 30.0, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id AND qty > o.min_qty
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            1\t30.0
                            2\t30.0
                            """);
        });
    }

    // T14: Multiple correlation columns, LEFT
    @Test
    public void testT14MultipleCorrelationCols() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (mm_id INT, symbol STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE detail (id INT, mm_id INT, symbol STRING, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T01:00:00.000000Z'),
                    (3, 'MSFT', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO detail VALUES
                    (1, 1, 'AAPL', 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'AAPL', 200.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 'GOOG', 300.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT m.mm_id, m.symbol, t.total
                    FROM master m
                    LEFT JOIN LATERAL (
                        SELECT sum(qty) AS total FROM detail
                        WHERE mm_id = m.mm_id AND symbol = m.symbol
                    ) t
                    ORDER BY m.mm_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            mm_id\tsymbol\ttotal
                            1\tAAPL\t300.0
                            2\tGOOG\t300.0
                            3\tMSFT\tnull
                            """);
        });
    }

    // T15: Empty result set, LEFT — outer rows preserved with NULLs
    @Test
    public void testT15EmptyResultLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            // no trades at all

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\tnull
                            2\tnull
                            """);
        });
    }

    @Test
    public void testT17LimitAndWindowLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Window function + LIMIT — LEFT JOIN so order 3 gets NULLs
            assertQuery("""
                    SELECT o.id, t.qty, t.running_sum
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT qty, sum(qty) OVER (ORDER BY qty DESC) AS running_sum
                        FROM trades
                        WHERE order_id = o.id
                        ORDER BY qty DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.qty DESC
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\trunning_sum
                            1\t30.0\t30.0
                            1\t20.0\t50.0
                            2\t50.0\t50.0
                            2\t40.0\t90.0
                            3\tnull\tnull
                            """);
        });
    }

    // T18: NULL join key, INNER — NULL-safe join semantics
    @Test
    public void testT18NullJoinKeyInner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (null, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, null, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // QuestDB Hash Join is NULL-safe: NULL = NULL matches
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            null\t20.0
                            1\t10.0
                            """);
        });
    }

    // T19: NULL join key, LEFT — LEFT JOIN + NULL key
    @Test
    public void testT19NullJoinKeyLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (null, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, null, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // LEFT JOIN: order 2 has no trades → NULL fill
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            null\t20.0
                            1\t10.0
                            2\tnull
                            """);
        });
    }

    // T20: No correlation — degrades to CROSS JOIN
    @Test
    public void testT20UncorrelatedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 10.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:30:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    LATERAL (SELECT qty FROM trades) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t20.0
                            2\t10.0
                            2\t20.0
                            """);
        });
    }

    // T21: Non-constant LIMIT
    @Test
    public void testT21CorrelatedLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Correlated LIMIT: order 1 gets 2 rows, order 2 gets 1 row
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id ORDER BY qty LIMIT o.n) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t20.0
                            2\t40.0
                            """);
        });
    }

    @Test
    public void testT21bCorrelatedOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, 0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Correlated offset: order 1 skips 1 row (gets rows 2-3), order 2 skips 0 (gets rows 1-3)
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id ORDER BY qty LIMIT o.n, 5) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            1\t30.0
                            2\t40.0
                            2\t50.0
                            """);
        });
    }

    @Test
    public void testT22NestedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (id INT, t1_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (id INT, t2_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES (1, 1, '2024-01-01T00:30:00.000000Z')");
            execute("INSERT INTO t3 VALUES (1, 1, '2024-01-01T01:00:00.000000Z')");

            assertQuery("""
                    SELECT t1.id, sub1.*
                    FROM t1
                    JOIN LATERAL (
                        SELECT t2.id AS id1, t2.t1_id, t2.ts AS ts1,
                               sub2.id AS id2, sub2.t2_id, sub2.ts AS ts2
                        FROM t2
                        JOIN LATERAL (SELECT * FROM t3 WHERE t3.t2_id = t2.id) sub2 ON 1 = 1
                        WHERE t2.t1_id = t1.id
                    ) sub1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tid1\tt1_id\tts1\tid2\tt2_id\tts2
                            1\t1\t1\t2024-01-01T00:30:00.000000Z\t1\t1\t2024-01-01T01:00:00.000000Z
                            """);
        });
    }

    // T23: SAMPLE BY (rewritten to GROUP BY), INNER — decorrelation after SampleByBinder.bindSampleBy
    @Test
    public void testT23SampleByInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:40:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:40:00.000000Z')
                    """);

            // SAMPLE BY is rewritten to GROUP BY before LATERAL decorrelation
            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t20.0
                            1\t2024-01-01T01:00:00.000000Z\t30.0
                            2\t2024-01-01T01:00:00.000000Z\t40.0
                            2\t2024-01-01T01:30:00.000000Z\t50.0
                            """);
        });
    }

    @Test
    public void testT23bKeyedSampleByInner() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'B', 20.0, '2024-01-01T00:10:00.000000Z'),
                    (3, 1, 'A', 30.0, '2024-01-01T00:40:00.000000Z'),
                    (4, 2, 'A', 40.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.category, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(PREV)
                    ) t
                    ORDER BY o.id, t.category, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	category	ts	total
                            1	A	2024-01-01T00:00:00.000000Z	10.0
                            1	A	2024-01-01T00:30:00.000000Z	30.0
                            1	A	2024-01-01T01:00:00.000000Z	30.0
                            1	B	2024-01-01T00:00:00.000000Z	20.0
                            1	B	2024-01-01T00:30:00.000000Z	20.0
                            1	B	2024-01-01T01:00:00.000000Z	20.0
                            2	A	2024-01-01T00:00:00.000000Z	null
                            2	A	2024-01-01T00:30:00.000000Z	null
                            2	A	2024-01-01T01:00:00.000000Z	40.0
                            """);
        });
    }

    // T23c: UNION (distinct), INNER, equality correlation — per-group dedup
    @Test
    public void testT23cUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 1, 30.0, '2024-01-01T00:21:00.000000Z'),
                    (3, 2, 20.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // order 1: trades_a {10} ∪ trades_b {10,30} = {10,30} (10 deduped)
            // order 2: trades_a {20} ∪ trades_b {20} = {20} (20 deduped)
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        UNION
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t30.0
                            2\t20.0
                            """);
        });
    }

    // T25: Multi-level nested subquery (non-nested correlation)
    @Test
    public void testT25MultiLevelSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // Inner subquery wraps the correlated query in another layer — only outer correlation, no nesting
            assertQuery("""
                    SELECT o.id, t.max_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT max(qty) AS max_qty
                        FROM trades
                        WHERE order_id = o.id
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tmax_qty
                            1\t20.0
                            2\t30.0
                            """);
        });
    }

    // T26: ORDER BY outer ref (no LIMIT) — ORDER BY expression rewrite
    @Test
    public void testT26OrderByOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, priority INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades WHERE order_id = o.id
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t10.0
                            2\t20.0
                            """);
        });
    }

    @Test
    public void testT27GroupByOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'X', '2024-01-01T00:00:00.000000Z'),
                    (2, 'Y', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // GROUP BY includes outer ref o.category — rewriteGroupByExpressions rewrites it
            assertQuery("""
                    SELECT o.id, t.cat, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT o.category AS cat, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        GROUP BY o.category
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	cat	total
                            1	X	30.0
                            2	Y	30.0
                            """);
        });
    }

    // T28: PIVOT inside LATERAL — bindPivot already converted to GROUP BY
    @Test
    public void testT28PivotInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'buy', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'sell', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'buy', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 'sell', 40.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // PIVOT is rewritten before LATERAL decorrelation
            assertQuery("""
                    SELECT o.id, t.buy, t.sell
                    FROM orders o
                    JOIN LATERAL (
                        SELECT * FROM (
                            SELECT side, sum(qty) AS total
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY side
                        ) PIVOT (sum(total) FOR side IN ('buy', 'sell'))
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbuy\tsell
                            1\t40.0\t20.0
                            2\tnull\t40.0
                            """);
        });
    }

    // T28b: PIVOT inside LATERAL, LEFT — NULL fill for unmatched outer rows
    @Test
    public void testT28bPivotInsideLateralLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'buy', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'sell', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 'buy', 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // order 3 has no trades → LEFT fills NULLs
            assertQuery("""
                    SELECT o.id, t.buy, t.sell
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT * FROM (
                            SELECT side, sum(qty) AS total
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY side
                        ) PIVOT (sum(total) FOR side IN ('buy', 'sell'))
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbuy\tsell
                            1\t10.0\t20.0
                            2\t30.0\tnull
                            3\tnull\tnull
                            """);
        });
    }

    @Test
    public void testT28c2SampleByCountLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:40:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // a SAMPLE BY body is keyed, so order 3 produces no row at all and the
            // LEFT JOIN null-extends every column rather than compensating cnt to 0
            assertQuery("""
                    SELECT o.id, t.ts, t.cnt, t.total
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT ts, count(*) AS cnt, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tcnt\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t1\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t1\t20.0
                            2\t2024-01-01T01:00:00.000000Z\t1\t30.0
                            3\t\tnull\tnull
                            """);
        });
    }

    // T28c: SAMPLE BY + LEFT JOIN — NULL fill for unmatched outer rows
    @Test
    public void testT28cSampleByLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:40:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // SAMPLE BY rewritten to GROUP BY; order 3 has no trades → LEFT fills NULLs
            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	ts	total
                            1	2024-01-01T00:00:00.000000Z	10.0
                            1	2024-01-01T00:30:00.000000Z	20.0
                            2	2024-01-01T01:00:00.000000Z	30.0
                            3		null
                            """);
        });
    }

    @Test
    public void testT28dSampleByAlignToFirstObservation() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:05:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:35:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:12:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:42:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m ALIGN TO FIRST OBSERVATION
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	ts	total
                            1	2024-01-01T00:05:00.000000Z	10.0
                            1	2024-01-01T00:35:00.000000Z	20.0
                            2	2024-01-01T01:05:00.000000Z	30.0
                            2	2024-01-01T01:35:00.000000Z	40.0
                            """);
        });
    }

    @Test
    public void testT28eSampleByFillLinear() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, 30.0, '2024-01-01T01:00:00.000000Z'),
                    (3, 2, 100.0, '2024-01-01T01:00:00.000000Z'),
                    (4, 2, 200.0, '2024-01-01T02:00:00.000000Z')
                    """);

            // FILL(LINEAR): fills missing buckets with linear interpolation
            // order 1: [00:00]=10, [00:30]=20(filled), [01:00]=30
            // order 2: [01:00]=100, [01:30]=150(filled), [02:00]=200
            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(LINEAR)
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	ts	total
                            1	2024-01-01T00:00:00.000000Z	10.0
                            1	2024-01-01T00:30:00.000000Z	20.0
                            1	2024-01-01T01:00:00.000000Z	30.0
                            1	2024-01-01T01:30:00.000000Z	40.0
                            1	2024-01-01T02:00:00.000000Z	50.0
                            2	2024-01-01T00:00:00.000000Z	0.0
                            2	2024-01-01T00:30:00.000000Z	50.0
                            2	2024-01-01T01:00:00.000000Z	100.0
                            2	2024-01-01T01:30:00.000000Z	150.0
                            2	2024-01-01T02:00:00.000000Z	200.0
                            """);
        });
    }

    // T28f: ORDER BY + LIMIT over a body that selects one column twice; the correlated LIMIT ranks the rows of that
    // projection by the duplicated column.
    @Test
    public void testT28fLimitWithDuplicatedColumn() throws Exception {
        assertMemoryLeak(() -> {
            createT28fBucketTables();

            assertQuery("""
                    SELECT o.id, t.id, t.id2, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT id, id AS id2, qty
                        FROM trades
                        WHERE order_id = o.id
                        ORDER BY id
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tid1\tid2\tqty
                            1\t1\t1\t10.0
                            1\t2\t2\t20.0
                            2\t7\t7\t100.0
                            2\t8\t8\t200.0
                            """);
            assertQuery("""
                    SELECT o.id, t.qty, t.q2
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, qty AS q2
                        FROM trades
                        WHERE order_id = o.id
                        ORDER BY qty DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\tq2
                            1\t40.0\t40.0
                            1\t50.0\t50.0
                            2\t300.0\t300.0
                            2\t400.0\t400.0
                            """);
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, qty
                        FROM trades
                        WHERE order_id = o.id
                        ORDER BY ts DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\tqty
                            1\t2024-01-01T01:50:00.000000Z\t2024-01-01T01:50:00.000000Z\t40.0
                            1\t2024-01-01T02:20:00.000000Z\t2024-01-01T02:20:00.000000Z\t50.0
                            2\t2024-01-01T02:05:00.000000Z\t2024-01-01T02:05:00.000000Z\t300.0
                            2\t2024-01-01T02:35:00.000000Z\t2024-01-01T02:35:00.000000Z\t400.0
                            """);
        });
    }

    @Test
    public void testT28fSampleByFillWithLimitStreamsWindow() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z'), (3, '2024-01-01T02:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'buy', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'sell', 20.0, '2024-01-01T00:40:00.000000Z'),
                    (3, 1, 'buy', 30.0, '2024-01-01T01:10:00.000000Z'),
                    (4, 2, 'buy', 100.0, '2024-01-01T01:05:00.000000Z'),
                    (5, 2, 'sell', 200.0, '2024-01-01T01:35:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(NULL)
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [id, ts]
                                SelectedRecord
                                    Hash Join
                                      condition: t.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: orders
                                        Hash
                                            Filter filter: 2L>=__lateral_rn
                                                Window
                                                  functions: [row_number() over (partition by [__qdb_outer_ref__0_id])]
                                                    SelectedRecord
                                                        Sample By Fill
                                                          stride: '30m'
                                                          fill: null
                                                          cached: true
                                                            Async Stream Group By workers: 1
                                                              segmentKey: timestamp_floor_utc('30m',ts)
                                                              keys: [ts,__qdb_outer_ref__0_id]
                                                              keyFunctions: [timestamp_floor_utc('30m',ts)]
                                                              values: [sum(qty)]
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: trades
                            """)
                    .returns("""
                            id\tts\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t20.0
                            2\t2024-01-01T00:00:00.000000Z\tnull
                            2\t2024-01-01T00:30:00.000000Z\tnull
                            """);

            final String copyPlan = """
                    Encode sort
                      keys: [id, ts]
                        SelectedRecord
                            Hash Join
                              condition: t.__qdb_outer_ref__0_id=o.id
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: orders
                                Hash
                                    Filter filter: 2L>=__lateral_rn
                                        Window
                                          functions: [row_number() over (partition by [__qdb_outer_ref__0_id])]
                                            SelectedRecord
                                                Sample By Fill
                                                  stride: '30m'
                                                  fill: null
                                                  cached: true
                                                    Async Stream Group By workers: 1
                                                      segmentKey: timestamp_floor_utc('30m',ts)
                                                      keys: [ts2,__qdb_outer_ref__0_id]
                                                      keyFunctions: [timestamp_floor_utc('30m',ts)]
                                                      values: [sum(qty)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: trades
                    """;
            final String copyResult = """
                    id\tts\tts2\ttotal
                    1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t10.0
                    1\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\t20.0
                    2\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\tnull
                    2\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\tnull
                    """;
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(NULL)
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan(copyPlan)
                    .returns(copyResult);
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(NULL)
                        ORDER BY ts
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan(copyPlan)
                    .returns(copyResult);
            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT dateadd('m', 1, ts) AS ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(NULL)
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort
                              keys: [id, ts]
                                SelectedRecord
                                    Hash Join
                                      condition: t.__qdb_outer_ref__0_id=o.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: orders
                                        Hash
                                            Filter filter: 2L>=__lateral_rn
                                                Window
                                                  functions: [row_number() over (partition by [__qdb_outer_ref__0_id])]
                                                    VirtualRecord
                                                      functions: [dateadd('m',1,ts1),total,__qdb_outer_ref__0_id]
                                                        Sample By Fill
                                                          stride: '30m'
                                                          fill: null
                                                          cached: true
                                                            Async Stream Group By workers: 1
                                                              segmentKey: timestamp_floor_utc('30m',ts)
                                                              keys: [ts1,__qdb_outer_ref__0_id]
                                                              keyFunctions: [timestamp_floor_utc('30m',ts)]
                                                              values: [sum(qty)]
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: trades
                            """)
                    .returns("""
                            id\tts\ttotal
                            1\t2024-01-01T00:01:00.000000Z\t10.0
                            1\t2024-01-01T00:31:00.000000Z\t20.0
                            2\t2024-01-01T00:01:00.000000Z\tnull
                            2\t2024-01-01T00:31:00.000000Z\tnull
                            """);
        });
    }

    // T28f: SAMPLE BY + LIMIT — combined wrappers: SampleByBinder.bindSampleBy then LateralBinder.bindCorrelatedLimit
    @Test
    public void testT28fSampleByWithLimit() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:40:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:40:00.000000Z'),
                    (6, 2, 60.0, '2024-01-01T02:10:00.000000Z')
                    """);

            // SAMPLE BY + LIMIT 2: take the first 2 time buckets per order
            assertQuery("""
                    SELECT o.id, t.ts, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t20.0
                            2\t2024-01-01T01:00:00.000000Z\t40.0
                            2\t2024-01-01T01:30:00.000000Z\t50.0
                            """);
        });
    }

    // T28f: SAMPLE BY + a copy of the timestamp + LIMIT; the correlated LIMIT ranks the rows of a projection that
    // selects the bucket column twice.
    @Test
    public void testT28fSampleByWithTimestampCopyAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            createT28fBucketTables();

            final String expected = """
                    id\tts\tts2\ttotal
                    1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t10.0
                    1\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\t20.0
                    2\t2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t100.0
                    2\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:30:00.000000Z\t200.0
                    """;
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, t.*
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts AS ts2, ts, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        ORDER BY ts
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns(expected);
            // the bucket column is selected only under the two copy names
            assertQuery("""
                    SELECT o.id, t.a ts, t.b ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts AS a, ts AS b, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.a
                    """)
                    .noLeakCheck()
                    .returns(expected);
            // two-sided LIMIT skips the first bucket of each order
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 1, 3
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\t20.0
                            1\t2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t35.0
                            2\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:30:00.000000Z\t200.0
                            2\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z\t300.0
                            """);
            // FILL runs over the bucket grid that all orders share, as in testT23bKeyedSampleByInner,
            // so order 2 starts with the two empty buckets before its first trade
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m FILL(NULL)
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\t20.0
                            2\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\tnull
                            2\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\tnull
                            """);
        });
    }

    // T28f: SAMPLE BY + copy of the timestamp + ORDER BY + LIMIT. The bodies ordered by ts DESC or ts2 DESC
    // take the last buckets of each order, with a plain copy and with a dateadd() copy of the timestamp. The
    // keyed body orders by ts, side ascending and takes the first (bucket, side) groups of each order.
    @Test
    public void testT28fSampleByWithTimestampCopyAndLimitDesc() throws Exception {
        assertMemoryLeak(() -> {
            createT28fBucketTables();

            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        ORDER BY ts DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:30:00.000000Z\t40.0
                            1\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z\t50.0
                            2\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z\t300.0
                            2\t2024-01-01T02:30:00.000000Z\t2024-01-01T02:30:00.000000Z\t400.0
                            """);
            // the body sorts by the copy name
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        ORDER BY ts2 DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:30:00.000000Z\t40.0
                            1\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z\t50.0
                            2\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z\t300.0
                            2\t2024-01-01T02:30:00.000000Z\t2024-01-01T02:30:00.000000Z\t400.0
                            """);
            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, dateadd('m', 1, ts) AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        ORDER BY ts DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:31:00.000000Z\t40.0
                            1\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:01:00.000000Z\t50.0
                            2\t2024-01-01T02:00:00.000000Z\t2024-01-01T02:01:00.000000Z\t300.0
                            2\t2024-01-01T02:30:00.000000Z\t2024-01-01T02:31:00.000000Z\t400.0
                            """);
            // keyed: the first three (bucket, side) groups of each order
            assertQuery("""
                    SELECT o.id, t.ts, t.side, t.ts2, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ts, side, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        ORDER BY ts, side
                        LIMIT 3
                    ) t
                    ORDER BY o.id, t.ts, t.side
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tside\tts2\ttotal
                            1\t2024-01-01T00:00:00.000000Z\tbuy\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\tsell\t2024-01-01T00:30:00.000000Z\t20.0
                            1\t2024-01-01T01:00:00.000000Z\tbuy\t2024-01-01T01:00:00.000000Z\t30.0
                            2\t2024-01-01T01:00:00.000000Z\tbuy\t2024-01-01T01:00:00.000000Z\t100.0
                            2\t2024-01-01T01:30:00.000000Z\tsell\t2024-01-01T01:30:00.000000Z\t200.0
                            2\t2024-01-01T02:00:00.000000Z\tbuy\t2024-01-01T02:00:00.000000Z\t300.0
                            """);
        });
    }

    // T28f: LEFT JOIN LATERAL + SAMPLE BY + copy of the timestamp + LIMIT keeps the order without trades
    @Test
    public void testT28fSampleByWithTimestampCopyAndLimitLeft() throws Exception {
        assertMemoryLeak(() -> {
            createT28fBucketTables();

            assertQuery("""
                    SELECT o.id, t.ts, t.ts2, t.total
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT ts, ts AS ts2, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        SAMPLE BY 30m
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tts2\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t10.0
                            1\t2024-01-01T00:30:00.000000Z\t2024-01-01T00:30:00.000000Z\t20.0
                            2\t2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t100.0
                            2\t2024-01-01T01:30:00.000000Z\t2024-01-01T01:30:00.000000Z\t200.0
                            3\t\t\tnull
                            """);
        });
    }

    // T28g: ORDER BY with function expression — OrderBinder wrapper
    @Test
    public void testT28gOrderByFunctionWrapper() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 30.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 20.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 50.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 40.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // ORDER BY abs(qty - 25) triggers OrderBinder
            // which wraps the inner model with a SELECT * wrapper
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id
                        ORDER BY abs(qty - 25) DESC
                    ) t
                    ORDER BY o.id, t.qty DESC
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t30.0
                            1\t20.0
                            1\t10.0
                            2\t50.0
                            2\t40.0
                            """);
        });
    }

    @Test
    public void testT28hPivotMultiCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (mm_id INT, symbol STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE fills (id INT, mm_id INT, symbol STRING, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                    (1, 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    (2, 'GOOG', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 1, 'AAPL', 'buy', 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'AAPL', 'sell', 50.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 'GOOG', 'buy', 200.0, '2024-01-01T01:10:00.000000Z'),
                    (4, 2, 'GOOG', 'sell', 300.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Two equality correlation columns: mm_id AND symbol
            assertQuery("""
                    SELECT m.mm_id, m.symbol, t.buy, t.sell
                    FROM master m
                    JOIN LATERAL (
                        SELECT * FROM (
                            SELECT side, sum(qty) AS total
                            FROM fills
                            WHERE mm_id = m.mm_id AND symbol = m.symbol
                            GROUP BY side
                        ) PIVOT (sum(total) FOR side IN ('buy', 'sell'))
                    ) t
                    ORDER BY m.mm_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            mm_id\tsymbol\tbuy\tsell
                            1\tAAPL\t100.0\t50.0
                            2\tGOOG\t200.0\t300.0
                            """);
        });
    }

    @Test
    public void testT28iGroupByWithLimit() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, category STRING, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'B', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 1, 'C', 5.0, '2024-01-01T00:40:00.000000Z'),
                    (5, 2, 'X', 50.0, '2024-01-01T01:10:00.000000Z'),
                    (6, 2, 'Y', 60.0, '2024-01-01T01:20:00.000000Z'),
                    (7, 2, 'Z', 70.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // GROUP BY category + LIMIT 2: top 2 categories by total per order
            assertQuery("""
                    SELECT o.id, t.category, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        GROUP BY category
                        ORDER BY total DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.total DESC, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            1\tA\t30.0
                            1\tB\t30.0
                            2\tZ\t70.0
                            2\tY\t60.0
                            """);

            // implicit aggregation
            assertQuery("""
                    SELECT o.id, t.category, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        ORDER BY total DESC
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.total DESC, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            1\tA\t30.0
                            1\tB\t30.0
                            2\tZ\t70.0
                            2\tY\t60.0
                            """);
        });
    }

    @Test
    public void testT28jDistinctWithLimit() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, category STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 'A', '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 'A', '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 'B', '2024-01-01T00:30:00.000000Z'),
                    (4, 1, 'C', '2024-01-01T00:40:00.000000Z'),
                    (5, 2, 'X', '2024-01-01T01:10:00.000000Z'),
                    (6, 2, 'X', '2024-01-01T01:20:00.000000Z'),
                    (7, 2, 'Y', '2024-01-01T01:30:00.000000Z')
                    """);

            // DISTINCT + LIMIT 2: first 2 distinct categories per order
            assertQuery("""
                    SELECT o.id, t.category
                    FROM orders o
                    JOIN LATERAL (
                        SELECT DISTINCT category FROM trades
                        WHERE order_id = o.id
                        ORDER BY category
                        LIMIT 2
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory
                            1\tA
                            1\tB
                            2\tX
                            2\tY
                            """);
        });
    }

    @Test
    public void testT29CteInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.total
                    FROM orders o
                    JOIN LATERAL (
                        WITH matched AS (
                            SELECT qty FROM trades WHERE order_id = o.id
                        )
                        SELECT sum(qty) AS total FROM matched
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t30.0
                            2\t30.0
                            """);
        });
    }

    // T30: ungrouped count(*), INNER — decorrelation adds GROUP BY, unmatched rows dropped
    @Test
    public void testT30UngroupedCountInner() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, '2024-01-01T01:10:00.000000Z')
                    """);

            // the body is a scalar aggregate, so it yields one row per outer row
            assertQuery("""
                    SELECT o.id, t.cnt
                    FROM orders o
                    JOIN LATERAL (SELECT count(*) AS cnt FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t1
                            3\t0
                            """);
        });
    }

    // T31: ungrouped count(*), LEFT — no match returns 0 (not NULL)
    @Test
    public void testT31UngroupedCountLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, '2024-01-01T00:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT count(*) AS cnt FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t2
                            2\t0
                            3\t0
                            """);
        });
    }

    // T32: ungrouped sum(), LEFT — no match returns NULL (sum's correct semantics)
    @Test
    public void testT32UngroupedSumLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.total
                    FROM orders o
                    LEFT JOIN LATERAL (SELECT sum(qty) AS total FROM trades WHERE order_id = o.id) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t30.0
                            2\tnull
                            3\tnull
                            """);
        });
    }

    // T34: Scan + non-rewritable non-eq (no aggregate) → postJoinWhereClause
    @Test
    public void testT34ScanNonRewritableNonEqSimple() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:15:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:15:00.000000Z', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // o.start_ts is not in eq map (only o.id is)
            // No aggregate → simple scan path → postJoinWhereClause
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, ts AS trade_ts FROM trades
                        WHERE order_id = o.id AND ts > o.start_ts
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            1\t30.0
                            2\t50.0
                            """);
        });
    }

    // T35: Complex equality — outer side is expression (inner.col = f(outer.col))
    @Test
    public void testT35ComplexEquality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, group_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (10, '2024-01-01T00:00:00.000000Z'),
                    (20, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 200.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 1, 300.0, '2024-01-01T00:20:00.000000Z')
                    """);

            // group_id = o.id / 10 → outer side is expression
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades WHERE group_id = o.id / 10
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            10\t100.0
                            10\t300.0
                            20\t200.0
                            """);
        });
    }

    // T36: Inner JOIN ON correlation — LateralBinder
    @Test
    public void testT36InnerJoinOnCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("(1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("CREATE TABLE t1 (id INT, val STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (id INT, order_id INT, t1_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, 'X', '2024-01-01T00:10:00.000000Z'), (2, 'Y', '2024-01-01T01:10:00.000000Z')");
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 1, 1, '2024-01-01T00:20:00.000000Z'),
                    (2, 2, 2, '2024-01-01T01:20:00.000000Z')
                    """);

            // Correlation is only in the inner JOIN ON clause: t2.order_id = o.id
            assertQuery("""
                    SELECT o.id, sub.val
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t1.val
                        FROM t1
                        JOIN t2 ON t2.t1_id = t1.id AND t2.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\tX
                            2\tY
                            """);
        });
    }

    // T37: GROUP BY + mixed eq + rewritable non-eq
    @Test
    public void testT37GroupByRewritableNonEq() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 25.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 20.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 30.0, '2024-01-01T01:20:00.000000Z'),
                    (6, 2, 40.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // eq: order_id = o.id; non-eq: qty > o.min_qty (rewritable since o.id maps min_qty too)
            // Well actually o.min_qty is NOT in the alias map, but it's a simple scan + aggregate scenario
            // with non-rewritable non-eq → Delim Scan path
            assertQuery("""
                    SELECT o.id, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT sum(qty) AS total FROM trades
                        WHERE order_id = o.id AND qty > o.min_qty
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t50.0
                            2\t70.0
                            """);
        });
    }

    // T38: OR predicate with correlated ref — no equality predicates, simple scan
    @Test
    public void testT38OrCorrelatedPredicate() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, o.customer, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id OR (qty > 100.0 AND order_id = o.id)
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcustomer\tqty
                            1\tAlice\t10.0
                            1\tAlice\t20.0
                            2\tBob\t30.0
                            3\tCharlie\t40.0
                            3\tCharlie\t50.0
                            """);
        });
    }

    // T39: Correlated ref only in SELECT expression — Delim needed
    @Test
    public void testT39CorrelatedRefInSelect() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, t.qty_plus_id
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty + o.id AS qty_plus_id FROM trades
                        WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty_plus_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty_plus_id
                            1\t11.0
                            1\t21.0
                            2\t32.0
                            3\t43.0
                            3\t53.0
                            """);
        });
    }

    // T40: Correlated ref in SELECT with aggregate — Delim needed
    @Test
    public void testT40CorrelatedRefInSelectWithAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndTrades();

            assertQuery("""
                    SELECT o.id, t.total_plus_id
                    FROM orders o
                    JOIN LATERAL (
                        SELECT sum(qty) + o.id AS total_plus_id FROM trades
                        WHERE order_id = o.id
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal_plus_id
                            1\t31.0
                            2\t32.0
                            3\t93.0
                            """);
        });
    }

    // T41: No equality predicates at all, only non-eq correlated WHERE
    @Test
    public void testT41OnlyNonEqCorrelatedPredicate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sensors (id INT, threshold DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE readings (sensor_id INT, value DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sensors VALUES
                    (1, 50.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO readings VALUES
                    (1, 60.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 40.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 35.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 25.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Only non-eq correlated pred: value > s.threshold AND sensor_id = s.id
            // sensor_id = s.id is eq, value > s.threshold is non-eq
            assertQuery("""
                    SELECT s.id, r.value
                    FROM sensors s
                    JOIN LATERAL (
                        SELECT value FROM readings
                        WHERE sensor_id = s.id AND value > s.threshold
                    ) r
                    ORDER BY s.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tvalue
                            1\t60.0
                            2\t35.0
                            """);
        });
    }

    // T42: Nested LATERAL - inner LATERAL references both outer-outer and direct outer columns
    @Test
    public void testT42NestedLateralBasic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (10, '2024-01-01T00:10:00.000000Z'),
                    (20, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (100, '2024-01-01T00:20:00.000000Z'),
                    (200, '2024-01-01T01:20:00.000000Z')
                    """);

            // inner LATERAL SELECT references t1.a (outer-outer) and t2.b (direct outer)
            assertQuery("""
                    SELECT t1.a, x.b, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT t2.b, y.result
                        FROM t2
                        CROSS JOIN LATERAL (
                            SELECT t1.a + t2.b + t3.c AS result FROM t3
                            LIMIT 1
                        ) y
                    ) x
                    ORDER BY t1.a, x.b
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tresult
                            1\t10\t111
                            1\t20\t121
                            2\t10\t112
                            2\t20\t122
                            """);
        });
    }

    @Test
    public void testT43NestedLateralWithCorrelatedWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE departments (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE employees (dept_id INT, name STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tasks (emp_name STRING, dept_id INT, priority INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO departments VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO employees VALUES
                    (1, 'Alice', '2024-01-01T00:10:00.000000Z'),
                    (1, 'Bob', '2024-01-01T00:20:00.000000Z'),
                    (2, 'Charlie', '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO tasks VALUES
                    ('Alice', 1, 5, '2024-01-01T00:30:00.000000Z'),
                    ('Bob', 1, 3, '2024-01-01T00:40:00.000000Z'),
                    ('Charlie', 2, 7, '2024-01-01T01:30:00.000000Z')
                    """);

            // Inner LATERAL WHERE uses dept_id = d.id (outer-outer ref)
            assertQuery("""
                    SELECT d.id, x.name, x.priority
                    FROM departments d
                    JOIN LATERAL (
                        SELECT e.name, t.priority
                        FROM employees e
                        JOIN LATERAL (
                            SELECT priority FROM tasks
                            WHERE emp_name = e.name AND dept_id = d.id
                        ) t ON 1 = 1
                        WHERE e.dept_id = d.id
                    ) x
                    ORDER BY d.id, x.name
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tpriority
                            1\tAlice\t5
                            1\tBob\t3
                            2\tCharlie\t7
                            """);
        });
    }

    // T44: Nested LATERAL with aggregate in inner
    @Test
    public void testT44NestedLateralWithAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE categories (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE products (cat_id INT, name STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sales (product_name STRING, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO categories VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO products VALUES
                    (1, 'Widget', '2024-01-01T00:10:00.000000Z'),
                    (1, 'Gadget', '2024-01-01T00:20:00.000000Z'),
                    (2, 'Doohickey', '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO sales VALUES
                    ('Widget', 100.0, '2024-01-01T00:30:00.000000Z'),
                    ('Widget', 150.0, '2024-01-01T00:40:00.000000Z'),
                    ('Gadget', 200.0, '2024-01-01T00:50:00.000000Z'),
                    ('Doohickey', 300.0, '2024-01-01T01:30:00.000000Z')
                    """);

            assertQuery("""
                    SELECT c.id, x.name, x.total
                    FROM categories c
                    JOIN LATERAL (
                        SELECT p.name, s.total
                        FROM products p
                        JOIN LATERAL (
                            SELECT sum(amount) AS total FROM sales
                            WHERE product_name = p.name
                        ) s ON 1 = 1
                        WHERE p.cat_id = c.id
                    ) x
                    ORDER BY c.id, x.name
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\ttotal
                            1\tGadget\t200.0
                            1\tWidget\t250.0
                            2\tDoohickey\t300.0
                            """);
        });
    }

    // T45: Nested LATERAL - outer-outer ref only in SELECT expression of innermost subquery
    @Test
    public void testT45NestedLateralOuterRefOnlyInSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (10, '2024-01-01T00:00:00.000000Z'),
                    (20, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, '2024-01-01T00:10:00.000000Z'),
                    (2, '2024-01-01T01:10:00.000000Z')
                    """);

            // Inner LATERAL's SELECT references t1.a (outer-outer) without any WHERE correlation
            assertQuery("""
                    SELECT t1.a, x.b, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT t2.b, y.result
                        FROM t2
                        CROSS JOIN LATERAL (
                            SELECT t1.a + t2.b AS result
                        ) y
                    ) x
                    ORDER BY t1.a, x.b
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tresult
                            10\t1\t11
                            10\t2\t12
                            20\t1\t21
                            20\t2\t22
                            """);
        });
    }

    // T46: EXCEPT, INNER, equality correlation — per-group set difference
    @Test
    public void testT46Except() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:11:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:11:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 2, 30.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // order 1: trades_a {10,20} \ trades_b {10} = {20}
            // order 2: trades_a {30,40} \ trades_b {30} = {40}
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        EXCEPT
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t20.0
                            2\t40.0
                            """);
        });
    }

    // T47: INTERSECT ALL, INNER, equality correlation — preserves duplicates
    @Test
    public void testT47IntersectAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 10.0, '2024-01-01T00:11:00.000000Z'),
                    (3, 1, 20.0, '2024-01-01T00:12:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 1, 10.0, '2024-01-01T00:21:00.000000Z'),
                    (3, 1, 10.0, '2024-01-01T00:22:00.000000Z')
                    """);

            // order 1: trades_a {10,10,20} INTERSECT ALL trades_b {10,10,10} = {10,10}
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        INTERSECT ALL
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            1\t10.0
                            """);
        });
    }

    @Test
    public void testT48ExceptAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 10.0, '2024-01-01T00:11:00.000000Z'),
                    (3, 1, 10.0, '2024-01-01T00:12:00.000000Z'),
                    (4, 1, 20.0, '2024-01-01T00:13:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        EXCEPT ALL
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t20.0
                            """);
        });
    }

    // T49: EXCEPT with LEFT LATERAL — unmatched outer rows preserved
    @Test
    public void testT49ExceptLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:11:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 2, 30.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // order 1: trades_a {10,20} \ trades_b {10} = {20}
            // order 2: trades_a {30} \ trades_b {30} = {} → LEFT fills NaN
            // order 3: no trades → LEFT fills NaN
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        EXCEPT
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            2\tnull
                            3\tnull
                            """);
        });
    }

    // T50: UNION with multi-group cross-group correctness — verifies no cross-group interference
    @Test
    public void testT50UnionMultiGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            // Same qty=10 appears in both branches for different orders
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 10.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (1, 1, 10.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 3, 10.0, '2024-01-01T02:20:00.000000Z')
                    """);

            // UNION dedup must be per-group, not global:
            // order 1: {10} ∪ {10} = {10} (deduped within group)
            // order 2: {10} ∪ {} = {10}
            // order 3: {} ∪ {10} = {10}
            // All three orders produce qty=10, but they must NOT be deduped across groups
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        UNION
                        SELECT qty FROM trades_b WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10.0
                            2\t10.0
                            3\t10.0
                            """);
        });
    }

    // T51: Wrapper-layer correlation — outer ref only in wrapper SELECT, content has equality correlation
    @Test
    public void testT51WrapperSelectCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (id INT, t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (10, 100, '2024-01-01T00:00:00.000000Z'),
                    (20, 200, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, 1, '2024-01-01T00:10:00.000000Z'),
                    (2, 10, 2, '2024-01-01T00:20:00.000000Z'),
                    (3, 20, 3, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                    ) x
                    ORDER BY t1.a, x.result
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            10\t101
                            10\t102
                            20\t203
                            """);
        });
    }

    // T52: Wrapper-layer correlation — outer ref in wrapper WHERE, content has equality correlation
    @Test
    public void testT52WrapperWhereCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            // Wrapper WHERE references t1.threshold (outer), content WHERE has equality t2.t1_id = t1.a
            assertQuery("""
                    SELECT t1.a, x.val
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t10
                            2\t30
                            """);
        });
    }

    @Test
    public void testT53WrapperSelectAndWhereCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, b INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 10, '2024-01-01T00:20:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z'),
                    (2, 30, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            1\t110
                            2\t230
                            """);

            assertQuery("""
                    SELECT t1.a, x.result1, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result, val + t1.b + 1 AS result1
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	result1	result
                            1	111	110
                            2	231	230
                            """);

            assertQuery("""
                    SELECT t1.a, x.result1 - x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result, val + t1.b + 1 AS result1
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	column
                            1	1
                            2	1
                            """);

            assertQuery("""
                    SELECT t1.a, x.result + 1
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT val + t1.b AS result, val + t1.b + 1 AS result1
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold and val > 10
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	column
                            2	231
                            """);

            assertQuery("""
                    SELECT t1.a, x.b
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT t1.b as b
                        FROM (
                            SELECT val FROM t2 WHERE t2.t1_id = t1.a
                        )
                        WHERE val > t1.threshold or val < 10
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	b
                            1	100
                            1	100
                            2	200
                            """);
        });
    }

    // T54: Wrapper-layer correlation with aggregate in content
    @Test
    public void testT54WrapperCorrelationWithAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, multiplier INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 7, '2024-01-01T00:20:00.000000Z'),
                    (2, 5, '2024-01-01T01:10:00.000000Z'),
                    (2, 15, '2024-01-01T01:20:00.000000Z')
                    """);

            // Wrapper SELECT references t1.multiplier, content has aggregate SUM + equality
            assertQuery("""
                    SELECT t1.a, x.result
                    FROM t1
                    CROSS JOIN LATERAL (
                        SELECT total * t1.multiplier AS result
                        FROM (
                            SELECT SUM(val) AS total FROM t2 WHERE t2.t1_id = t1.a
                        )
                    ) x
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tresult
                            1\t100
                            2\t400
                            """);
        });
    }

    // T55: Subquery outer with non-equality correlation — __outer_ref must preserve outer WHERE
    @Test
    public void testT55SubqueryOuterNonEqCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, status STRING, total DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE items (order_id INT, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'active', 50.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 'closed', 100.0, '2024-01-01T01:00:00.000000Z'),
                    (3, 'active', 200.0, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO items VALUES
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 60.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 110.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 50.0, '2024-01-01T02:10:00.000000Z'),
                    (3, 250.0, '2024-01-01T02:20:00.000000Z')
                    """);

            // Outer is a subquery with WHERE status = 'active' (filters out order 2).
            // Non-equality correlation: items.price > o.total.
            // __outer_ref must preserve the WHERE — without it, order 2's total=100
            // would leak into __outer_ref and produce wrong results.
            assertQuery("""
                    SELECT o.id, t.price
                    FROM (SELECT * FROM orders WHERE status = 'active') o
                    CROSS JOIN LATERAL (
                        SELECT price FROM items
                        WHERE order_id = o.id AND price > o.total
                    ) t
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tprice
                            1\t60.0
                            3\t250.0
                            """);
        });
    }

    @Test
    public void testT56LeftLateralCountWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT *
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt FROM t2 WHERE t2.t1_id = t1.a
                    ) t ON true
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a	ts	cnt
                            1	2024-01-01T00:00:00.000000Z	2
                            2	2024-01-01T01:00:00.000000Z	1
                            3	2024-01-01T02:00:00.000000Z	0
                            """);
        });
    }

    // T56b: SELECT * + LEFT LATERAL + SAMPLE BY + count(*) — count must be 0, no __qdb_outer_ref__ columns
    @Test
    public void testT56bLeftLateralSampleByCountWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:40:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT *
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT ts, count(*) AS cnt, sum(val) AS total
                        FROM t2
                        WHERE t2.t1_id = t1.a
                        SAMPLE BY 30m
                    ) t ON true
                    ORDER BY t1.a, t.ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tts\tts1\tcnt\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1\t10
                            1\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:30:00.000000Z\t1\t20
                            2\t2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z\t1\t30
                            3\t2024-01-01T02:00:00.000000Z\t\tnull\tnull
                            """);
        });
    }

    @Test
    public void testT57LeftJoinInLateralPreservesNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (id INT, order_id INT, name STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tags (item_id INT, order_id INT, tag STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO items VALUES
                    (10, 1, 'Widget', '2024-01-01T00:10:00.000000Z'),
                    (20, 2, 'Gadget', '2024-01-01T01:10:00.000000Z')
                    """);
            // Only order 1's item has a tag — order 2's item should get NULL fill
            execute("""
                    INSERT INTO tags VALUES
                    (10, 1, 'premium', '2024-01-01T00:20:00.000000Z')
                    """);

            // LEFT JOIN inside LATERAL: tags.order_id = o.id is correlated and in ON clause.
            // It must stay there so that items without matching tags get NULL fill.
            assertQuery("""
                    SELECT o.id, sub.name, sub.tag
                    FROM orders o
                    JOIN LATERAL (
                        SELECT i.name, t.tag
                        FROM items i
                        LEFT JOIN tags t ON t.item_id = i.id AND t.order_id = o.id
                        WHERE i.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\ttag
                            1\tWidget\tpremium
                            2\tGadget\t
                            """);
        });
    }

    // T58: LIMIT with function ORDER BY — LateralBinder.bindCorrelatedLimit must find LIMIT and ORDER BY
    // on different wrapper layers and resolve ORDER BY aliases through intermediate SELECTs
    @Test
    public void testT58LimitWithFunctionOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 3, '2024-01-01T00:10:00.000000Z'),
                    (1, 7, '2024-01-01T00:20:00.000000Z'),
                    (1, 1, '2024-01-01T00:30:00.000000Z'),
                    (2, 10, '2024-01-01T01:10:00.000000Z'),
                    (2, 4, '2024-01-01T01:20:00.000000Z'),
                    (2, 8, '2024-01-01T01:30:00.000000Z')
                    """);

            // ORDER BY abs(val - 5) triggers OrderBinder.
            // Per-group LIMIT 2: for each t1 row, take 2 vals closest to 5.
            assertQuery("""
                    SELECT t1.a, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2
                        WHERE t2.t1_id = t1.a
                        ORDER BY abs(val - 5)
                        LIMIT 2
                    ) sub
                    ORDER BY t1.a, sub.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t3
                            1\t7
                            2\t4
                            2\t8
                            """);
        });
    }

    // T59: LEFT LATERAL + LIMIT — per-group LIMIT with NULL fill for no-match groups
    @Test
    public void testT59LeftLateralLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 30, '2024-01-01T00:30:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z')
                    """);

            // t1.a=3 has no matching t2 rows → NULL fill from LEFT JOIN
            assertQuery("""
                    SELECT t1.a, sub.val
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT val FROM t2
                        WHERE t2.t1_id = t1.a
                        ORDER BY val DESC
                        LIMIT 2
                    ) sub
                    ORDER BY t1.a, sub.val DESC
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t30
                            1\t20
                            2\t40
                            3\tnull
                            """);
        });
    }

    // T60: LIMIT with OFFSET — per-group LIMIT offset,count
    @Test
    public void testT60LimitWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 30, '2024-01-01T00:30:00.000000Z'),
                    (1, 40, '2024-01-01T00:40:00.000000Z'),
                    (2, 50, '2024-01-01T01:10:00.000000Z'),
                    (2, 60, '2024-01-01T01:20:00.000000Z'),
                    (2, 70, '2024-01-01T01:30:00.000000Z'),
                    (2, 80, '2024-01-01T01:40:00.000000Z')
                    """);

            // LIMIT 1, 2: rows in [1, 2) — skip 1 row, take 1 row per group (ORDER BY val DESC)
            assertQuery("""
                    SELECT t1.a, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2
                        WHERE t2.t1_id = t1.a
                        ORDER BY val DESC
                        LIMIT 1, 2
                    ) sub
                    ORDER BY t1.a, sub.val DESC
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t30
                            2\t70
                            """);
        });
    }

    // T61: Multiple lateral joins on the same outer table — verifies outerRefId uniqueness
    @Test
    public void testT61MultipleLateralJoinsOnSameOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE fills (id INT, order_id INT, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fills VALUES
                    (1, 1, 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 2, 200.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 2, 300.0, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, t.trade_cnt, f.fill_cnt
                    FROM orders o
                    JOIN LATERAL (
                        SELECT count(*) AS trade_cnt FROM trades WHERE order_id = o.id
                    ) t
                    JOIN LATERAL (
                        SELECT count(*) AS fill_cnt FROM fills WHERE order_id = o.id
                    ) f
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttrade_cnt\tfill_cnt
                            1\t2\t1
                            2\t1\t2
                            """);
        });
    }

    @Test
    public void testT62CorrelationFromTwoOuterTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE customers (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE products (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sales (customer_id INT, product_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO customers VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO products VALUES
                    (10, '2024-01-01T00:00:00.000000Z'),
                    (20, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO sales VALUES
                    (1, 10, 5, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, 3, '2024-01-01T00:20:00.000000Z'),
                    (2, 10, 7, '2024-01-01T01:10:00.000000Z')
                    """);

            assertQuery("""
                    SELECT c.id, p.id, s.total_qty
                    FROM customers c
                    CROSS JOIN products p
                    LEFT JOIN LATERAL (
                        SELECT sum(qty)::INT AS total_qty
                        FROM sales
                        WHERE customer_id = c.id AND product_id = p.id
                    ) s
                    ORDER BY c.id, p.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tid1\ttotal_qty
                            1\t10\t5
                            1\t20\t3
                            2\t10\t7
                            2\t20\tnull
                            """);
        });
    }

    @Test
    public void testT62bLateralOnNonEqualityFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 3, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 30, '2024-01-01T00:30:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z'),
                    (2, 50, '2024-01-01T01:20:00.000000Z'),
                    (2, 60, '2024-01-01T01:30:00.000000Z'),
                    (2, 70, '2024-01-01T01:40:00.000000Z')
                    """);

            // t1.n controls how many rows from t2 to keep via ON rn <= t1.n
            // id=1, n=2 → keep rows with rn<=2 → val 10, 20
            // id=2, n=3 → keep rows with rn<=3 → val 40, 50, 60
            assertQuery("""
                    SELECT t1.id, sub.val, sub.rn
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, row_number() OVER (ORDER BY ts) AS rn
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON sub.rn <= t1.n
                    ORDER BY t1.id, sub.rn
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval\trn
                            1\t10\t1
                            1\t20\t2
                            2\t40\t1
                            2\t50\t2
                            2\t60\t3
                            """);
        });
    }

    // T62c2: LEFT LATERAL with ON non-equality condition — NULL fill for unmatched + ON filter
    @Test
    public void testT62c2LeftLateralOnFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, '2024-01-01T01:00:00.000000Z'),
                    (3, 5, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 30, '2024-01-01T00:30:00.000000Z'),
                    (2, 40, '2024-01-01T01:10:00.000000Z'),
                    (2, 50, '2024-01-01T01:20:00.000000Z')
                    """);

            // LEFT + ON rn <= t1.n: unmatched rows get NULL
            // id=1, n=2: rows with rn<=2 → val 10,20
            // id=2, n=1: rows with rn<=1 → val 40
            // id=3, n=5: no trades for t1_id=3 → NULL
            assertQuery("""
                    SELECT t1.id, sub.val, sub.rn
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT val, row_number() OVER (ORDER BY ts) AS rn
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON sub.rn <= t1.n
                    ORDER BY t1.id, sub.rn
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval\trn
                            1\t10\t1
                            1\t20\t2
                            2\t40\t1
                            3\tnull\tnull
                            """);
        });
    }

    // T62c: LATERAL ON with equality + non-equality conditions mixed
    @Test
    public void testT62cLateralOnMixedConditions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, cat SYMBOL, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, cat SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 'A', 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', 3, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 'A', 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 'A', 30, '2024-01-01T00:30:00.000000Z'),
                    (1, 'X', 99, '2024-01-01T00:40:00.000000Z'),
                    (2, 'B', 40, '2024-01-01T01:10:00.000000Z'),
                    (2, 'B', 50, '2024-01-01T01:20:00.000000Z'),
                    (2, 'B', 60, '2024-01-01T01:30:00.000000Z'),
                    (2, 'B', 70, '2024-01-01T01:40:00.000000Z')
                    """);

            // ON has equality (sub.cat = t1.cat) + non-equality (sub.rn <= t1.n)
            // id=1, cat=A, n=2: cat filter excludes val=99(cat=X), rn filter keeps val 10,20
            // id=2, cat=B, n=3: rn filter keeps val 40,50,60
            assertQuery("""
                    SELECT t1.id, sub.val, sub.rn
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, cat, row_number() OVER (ORDER BY ts) AS rn
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON sub.cat = t1.cat AND sub.rn <= t1.n
                    ORDER BY t1.id, sub.rn
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval\trn
                            1\t10\t1
                            1\t20\t2
                            2\t40\t1
                            2\t50\t2
                            2\t60\t3
                            """);
        });
    }

    // T62d: LATERAL ON with pure equality condition (separate from WHERE correlation)
    @Test
    public void testT62dLateralOnEqualityFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, cat SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, cat SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 'A', 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 'X', 99, '2024-01-01T00:20:00.000000Z'),
                    (1, 'A', 20, '2024-01-01T00:30:00.000000Z'),
                    (2, 'B', 30, '2024-01-01T01:10:00.000000Z'),
                    (2, 'Z', 88, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, cat
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON sub.cat = t1.cat
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t20
                            2\t30
                            """);
        });
    }

    @Test
    public void testT63MmComplianceCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mm_book (
                        mm_id SYMBOL, symbol SYMBOL, side SYMBOL,
                        price DOUBLE, qty DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE mm_obligations (
                        mm_id SYMBOL, symbol SYMBOL, obligation_id INT,
                        min_qty DOUBLE, max_spread DOUBLE, spread_type SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            execute("""
                    INSERT INTO mm_book VALUES
                    ('mm1', 'AAPL', 'BID', 100.0, 100.0, '2024-01-01T00:00:00.000000Z'),
                    ('mm1', 'AAPL', 'BID',  99.0, 100.0, '2024-01-01T00:00:01.000000Z'),
                    ('mm1', 'AAPL', 'BID',  98.0, 100.0, '2024-01-01T00:00:02.000000Z'),
                    ('mm1', 'AAPL', 'ASK', 102.0, 100.0, '2024-01-01T00:00:03.000000Z'),
                    ('mm1', 'AAPL', 'ASK', 103.0, 100.0, '2024-01-01T00:00:04.000000Z'),
                    ('mm1', 'AAPL', 'ASK', 104.0, 100.0, '2024-01-01T00:00:05.000000Z'),
                    ('mm2', 'AAPL', 'BID',  50.0, 100.0, '2024-01-01T00:00:06.000000Z'),
                    ('mm3', 'MSFT', 'BID', 100.0, 200.0, '2024-01-01T00:00:07.000000Z'),
                    ('mm3', 'MSFT', 'ASK', 125.0, 200.0, '2024-01-01T00:00:08.000000Z'),
                    ('mm4', 'MSFT', 'BID',  50.0, 200.0, '2024-01-01T00:00:09.000000Z'),
                    ('mm4', 'MSFT', 'ASK',  51.0, 200.0, '2024-01-01T00:00:10.000000Z'),
                    ('mm5', 'GOOG', 'BID', 100.0,  30.0, '2024-01-01T00:00:11.000000Z'),
                    ('mm5', 'GOOG', 'ASK', 101.0,  30.0, '2024-01-01T00:00:12.000000Z'),
                    ('mm6', 'GOOG', 'ASK', 100.0, 200.0, '2024-01-01T00:00:13.000000Z')
                    """);
            execute("""
                    INSERT INTO mm_obligations VALUES
                    ('mm1', 'AAPL', 1, 100.0, 0.05,  'Pct', '2024-01-01T00:00:00.000000Z'),
                    ('mm2', 'AAPL', 2, 100.0, 0.05,  'Pct', '2024-01-01T00:00:01.000000Z'),
                    ('mm3', 'MSFT', 3, 100.0, 0.05,  'Pct', '2024-01-01T00:00:02.000000Z'),
                    ('mm4', 'MSFT', 4, 100.0, 2.0,   'Abs', '2024-01-01T00:00:03.000000Z'),
                    ('mm5', 'GOOG', 5,  50.0, 0.05,  'Pct', '2024-01-01T00:00:04.000000Z'),
                    ('mm6', 'GOOG', 6, 100.0, 0.05,  'Pct', '2024-01-01T00:00:05.000000Z')
                    """);

            assertQuery("""
                     WITH
                      side_totals AS (
                        SELECT mm_id, symbol, side, sum(qty) AS total_qty
                        FROM mm_book
                        WHERE qty > 0
                        GROUP BY mm_id, symbol, side
                      ),
                      both_sides AS (
                        SELECT mm_id, symbol,
                               coalesce(sum(CASE WHEN side = 'BID' THEN total_qty END), 0) AS qty_buy,
                               coalesce(sum(CASE WHEN side = 'ASK' THEN total_qty END), 0) AS qty_sell
                        FROM side_totals
                        GROUP BY mm_id, symbol
                      ),
                      with_obligations AS (
                        SELECT b.mm_id, b.symbol, b.qty_buy, b.qty_sell,
                               o.obligation_id, o.min_qty, o.max_spread, o.spread_type
                        FROM both_sides b
                        JOIN mm_obligations o ON b.mm_id = o.mm_id AND b.symbol = o.symbol
                      ),
                      pre_check AS (
                        SELECT *,
                               CASE
                                 WHEN qty_buy = 0 AND qty_sell = 0 THEN 'NoOrders'
                                 WHEN qty_buy = 0               THEN 'BuyQuantity'
                                 WHEN qty_sell = 0              THEN 'SellQuantity'
                                 WHEN qty_buy < min_qty AND qty_sell < min_qty THEN 'Quantity'
                                 WHEN qty_buy < min_qty         THEN 'BuyQuantity'
                                 WHEN qty_sell < min_qty        THEN 'SellQuantity'
                                 ELSE NULL
                               END AS early_fail
                        FROM with_obligations
                      ),
                      bid_sweep AS (
                        SELECT p.mm_id, p.symbol, p.obligation_id, p.min_qty,
                               sum(bk.price * LEAST(bk.qty,
                                   GREATEST(0, p.min_qty - (bk.cum_qty - bk.qty)))
                               ) / p.min_qty AS avg_price_buy
                        FROM pre_check p
                        JOIN LATERAL (
                          SELECT price, qty,
                                 sum(qty) OVER (ORDER BY price DESC) AS cum_qty
                          FROM mm_book
                          WHERE mm_id = p.mm_id AND symbol = p.symbol
                            AND side = 'BID' AND qty > 0
                        ) bk ON bk.cum_qty - bk.qty < p.min_qty
                        WHERE p.early_fail IS NULL
                        GROUP BY p.mm_id, p.symbol, p.obligation_id, p.min_qty
                      ),
                      ask_sweep AS (
                        SELECT p.mm_id, p.symbol, p.obligation_id, p.min_qty,
                               sum(bk.price * LEAST(bk.qty,
                                   GREATEST(0, p.min_qty - (bk.cum_qty - bk.qty)))
                               ) / p.min_qty AS avg_price_sell
                        FROM pre_check p
                        JOIN LATERAL (
                          SELECT price, qty,
                                 sum(qty) OVER (ORDER BY price ASC) AS cum_qty
                          FROM mm_book
                          WHERE mm_id = p.mm_id AND symbol = p.symbol
                            AND side = 'ASK' AND qty > 0
                        ) bk ON bk.cum_qty - bk.qty < p.min_qty
                        WHERE p.early_fail IS NULL
                        GROUP BY p.mm_id, p.symbol, p.obligation_id, p.min_qty
                      )
                    SELECT
                      p.mm_id, p.symbol, p.obligation_id,
                      CASE
                        WHEN p.early_fail IS NOT NULL THEN p.early_fail
                        WHEN p.spread_type = 'Pct'
                          AND (a.avg_price_sell / b.avg_price_buy) - 1 > p.max_spread THEN 'Spread'
                        WHEN p.spread_type = 'Abs'
                          AND a.avg_price_sell - b.avg_price_buy > p.max_spread THEN 'Spread'
                        ELSE 'None'
                      END AS non_compliance_reason,
                      b.avg_price_buy,
                      a.avg_price_sell,
                      p.qty_buy,
                      p.qty_sell,
                      CASE WHEN p.spread_type = 'Pct'
                        THEN (a.avg_price_sell / b.avg_price_buy) - 1
                        ELSE a.avg_price_sell - b.avg_price_buy
                      END AS spread
                    FROM pre_check p
                    LEFT JOIN bid_sweep b ON p.mm_id = b.mm_id AND p.symbol = b.symbol
                      AND p.obligation_id = b.obligation_id
                    LEFT JOIN ask_sweep a ON p.mm_id = a.mm_id AND p.symbol = a.symbol
                      AND p.obligation_id = a.obligation_id
                    ORDER BY p.mm_id, p.symbol
                    """)
                    .noLeakCheck()
                    .returns("""
                            mm_id\tsymbol\tobligation_id\tnon_compliance_reason\tavg_price_buy\tavg_price_sell\tqty_buy\tqty_sell\tspread
                            mm1\tAAPL\t1\tNone\t100.0\t102.0\t300.0\t300.0\t0.020000000000000018
                            mm2\tAAPL\t2\tSellQuantity\tnull\tnull\t100.0\t0.0\tnull
                            mm3\tMSFT\t3\tSpread\t100.0\t125.0\t200.0\t200.0\t0.25
                            mm4\tMSFT\t4\tNone\t50.0\t51.0\t200.0\t200.0\t1.0
                            mm5\tGOOG\t5\tQuantity\tnull\tnull\t30.0\t30.0\tnull
                            mm6\tGOOG\t6\tBuyQuantity\tnull\tnull\t0.0\t200.0\tnull
                            """);
        });
    }

    // TODO: mat views do not support window functions on the base table
    @Ignore
    @Test
    public void testT63bMmComplianceMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mm_book (
                        mm_id SYMBOL, symbol SYMBOL, side SYMBOL,
                        price DOUBLE, qty DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    CREATE TABLE mm_obligations (
                        mm_id SYMBOL, symbol SYMBOL, obligation_id INT,
                        min_qty DOUBLE, max_spread DOUBLE, spread_type SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);

            execute("""
                    CREATE MATERIALIZED VIEW mm_compliance WITH BASE mm_book AS (
                    WITH
                      side_totals AS (
                        SELECT mm_id, symbol, side, sum(qty) AS total_qty
                        FROM mm_book
                        WHERE qty > 0
                        GROUP BY mm_id, symbol, side
                      ),
                      both_sides AS (
                        SELECT mm_id, symbol,
                               coalesce(sum(CASE WHEN side = 'BID' THEN total_qty END), 0) AS qty_buy,
                               coalesce(sum(CASE WHEN side = 'ASK' THEN total_qty END), 0) AS qty_sell
                        FROM side_totals
                        GROUP BY mm_id, symbol
                      ),
                      with_obligations AS (
                        SELECT b.mm_id, b.symbol, b.qty_buy, b.qty_sell,
                               o.obligation_id, o.min_qty, o.max_spread, o.spread_type
                        FROM both_sides b
                        JOIN mm_obligations o ON b.mm_id = o.mm_id AND b.symbol = o.symbol
                      ),
                      pre_check AS (
                        SELECT *,
                               CASE
                                 WHEN qty_buy = 0 AND qty_sell = 0 THEN 'NoOrders'
                                 WHEN qty_buy = 0               THEN 'BuyQuantity'
                                 WHEN qty_sell = 0              THEN 'SellQuantity'
                                 WHEN qty_buy < min_qty AND qty_sell < min_qty THEN 'Quantity'
                                 WHEN qty_buy < min_qty         THEN 'BuyQuantity'
                                 WHEN qty_sell < min_qty        THEN 'SellQuantity'
                                 ELSE NULL
                               END AS early_fail
                        FROM with_obligations
                      ),
                      bid_sweep AS (
                        SELECT p.mm_id, p.symbol, p.obligation_id, p.min_qty,
                               sum(bk.price * LEAST(bk.qty,
                                   GREATEST(0, p.min_qty - (bk.cum_qty - bk.qty)))
                               ) / p.min_qty AS avg_price_buy
                        FROM pre_check p
                        JOIN LATERAL (
                          SELECT price, qty,
                                 sum(qty) OVER (ORDER BY price DESC) AS cum_qty
                          FROM mm_book
                          WHERE mm_id = p.mm_id AND symbol = p.symbol
                            AND side = 'BID' AND qty > 0
                        ) bk ON bk.cum_qty - bk.qty < p.min_qty
                        WHERE p.early_fail IS NULL
                        GROUP BY p.mm_id, p.symbol, p.obligation_id, p.min_qty
                      ),
                      ask_sweep AS (
                        SELECT p.mm_id, p.symbol, p.obligation_id, p.min_qty,
                               sum(bk.price * LEAST(bk.qty,
                                   GREATEST(0, p.min_qty - (bk.cum_qty - bk.qty)))
                               ) / p.min_qty AS avg_price_sell
                        FROM pre_check p
                        JOIN LATERAL (
                          SELECT price, qty,
                                 sum(qty) OVER (ORDER BY price ASC) AS cum_qty
                          FROM mm_book
                          WHERE mm_id = p.mm_id AND symbol = p.symbol
                            AND side = 'ASK' AND qty > 0
                        ) bk ON bk.cum_qty - bk.qty < p.min_qty
                        WHERE p.early_fail IS NULL
                        GROUP BY p.mm_id, p.symbol, p.obligation_id, p.min_qty
                      )
                    SELECT
                      p.mm_id, p.symbol, p.obligation_id,
                      CASE
                        WHEN p.early_fail IS NOT NULL THEN p.early_fail
                        WHEN p.spread_type = 'Pct'
                          AND (a.avg_price_sell / b.avg_price_buy) - 1 > p.max_spread THEN 'Spread'
                        WHEN p.spread_type = 'Abs'
                          AND a.avg_price_sell - b.avg_price_buy > p.max_spread THEN 'Spread'
                        ELSE 'None'
                      END AS non_compliance_reason,
                      b.avg_price_buy,
                      a.avg_price_sell,
                      p.qty_buy,
                      p.qty_sell,
                      CASE WHEN p.spread_type = 'Pct'
                        THEN (a.avg_price_sell / b.avg_price_buy) - 1
                        ELSE a.avg_price_sell - b.avg_price_buy
                      END AS spread
                    FROM pre_check p
                    LEFT JOIN bid_sweep b ON p.mm_id = b.mm_id AND p.symbol = b.symbol
                      AND p.obligation_id = b.obligation_id
                    LEFT JOIN ask_sweep a ON p.mm_id = a.mm_id AND p.symbol = a.symbol
                      AND p.obligation_id = a.obligation_id
                    ORDER BY p.mm_id, p.symbol
                    )
                    """);

            execute("""
                    INSERT INTO mm_book VALUES
                    ('mm1', 'AAPL', 'BID', 100.0, 200.0, '2024-01-01T00:00:00.000000Z'),
                    ('mm1', 'AAPL', 'ASK', 102.0, 200.0, '2024-01-01T00:00:01.000000Z'),
                    ('mm2', 'AAPL', 'BID',  50.0, 100.0, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("""
                    INSERT INTO mm_obligations VALUES
                    ('mm1', 'AAPL', 1, 100.0, 0.05, 'Pct', '2024-01-01T00:00:00.000000Z'),
                    ('mm2', 'AAPL', 2, 100.0, 0.05, 'Pct', '2024-01-01T00:00:01.000000Z')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT * FROM mm_compliance ORDER BY mm_id, symbol")
                    .noLeakCheck()
                    .returns("""
                            mm_id\tsymbol\tobligation_id\tnon_compliance_reason\tavg_price_buy\tavg_price_sell\tqty_buy\tqty_sell\tspread
                            mm1\tAAPL\t1\tNone\t100.0\t102.0\t200.0\t200.0\t0.020000000000000018
                            mm2\tAAPL\t2\tSellQuantity\tnull\tnull\t100.0\t0.0\tnull
                            """);
        });
    }

    // T64: Cascading lateral — lateral B references lateral A's output
    @Test
    public void testT64CascadingLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fees (order_id INT, qty_threshold DOUBLE, fee DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO fees VALUES
                    (1, 15.0, 0.5, '2024-01-01T00:00:00.000000Z'),
                    (1, 25.0, 1.0, '2024-01-01T00:00:01.000000Z'),
                    (2, 10.0, 0.3, '2024-01-01T01:00:00.000000Z'),
                    (2, 50.0, 2.0, '2024-01-01T01:00:01.000000Z')
                    """);

            // lateral A: total_qty per order
            // lateral B: fees where qty_threshold < A.total_qty (references A's output)
            // order 1: total_qty=30 → fees with threshold < 30: 15(0.5), 25(1.0)
            // order 2: total_qty=30 → fees with threshold < 30: 10(0.3)
            // order 3: no trades → dropped by INNER
            assertQuery("""
                    SELECT o.id, a.total_qty, b.fee
                    FROM orders o
                    JOIN LATERAL (
                        SELECT sum(qty) AS total_qty FROM trades WHERE order_id = o.id
                    ) a
                    JOIN LATERAL (
                        SELECT fee FROM fees
                        WHERE order_id = o.id AND qty_threshold < a.total_qty
                    ) b
                    ORDER BY o.id, b.fee
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal_qty\tfee
                            1\t30.0\t0.5
                            1\t30.0\t1.0
                            2\t30.0\t0.3
                            """);
        });
    }

    // T64b: Cascading lateral where first lateral has window function — verifies deepClone
    // handles WindowExpression correctly. Without deep clone, the shared model between
    // orders.jm[1] and the second lateral's outer ref subquery causes SqlBinder
    // to corrupt the model on the second processing pass.
    @Test
    public void testT64bCascadingLateralWithWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bonuses (min_rank LONG, bonus DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 50.0, '2024-01-01T01:20:00.000000Z')
                    """);
            execute("""
                    INSERT INTO bonuses VALUES
                    (1, 100.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 200.0, '2024-01-01T00:00:01.000000Z'),
                    (3, 300.0, '2024-01-01T00:00:02.000000Z')
                    """);

            // Lateral A: window function (row_number) per order — top trade by qty
            // Lateral B: references A's rank to find matching bonuses
            // order 1: top trade qty=30 rank=1 → bonuses with min_rank <= 1: bonus=100
            // order 2: top trade qty=50 rank=1 → bonuses with min_rank <= 1: bonus=100
            assertQuery("""
                    SELECT o.id, a.qty, a.rank, b.bonus
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, rank FROM (
                            SELECT qty, row_number() OVER (ORDER BY qty DESC) AS rank
                            FROM trades
                            WHERE order_id = o.id
                        ) WHERE rank = 1
                    ) a
                    JOIN LATERAL (
                        SELECT bonus FROM bonuses
                        WHERE min_rank <= a.rank
                        ORDER BY bonus DESC
                        LIMIT 1
                    ) b
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\trank\tbonus
                            1\t30.0\t1\t100.0
                            2\t50.0\t1\t100.0
                            """);
        });
    }

    // T65: 3-level nested lateral — t1 → lateral(t2 → lateral(t3 → lateral(t4)))
    @Test
    public void testT65ThreeLevelNestedLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (b INT, t1_a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (c INT, t2_b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t4 (d INT, t3_c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t2 VALUES (10, 1, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO t3 VALUES (100, 10, '2024-01-01T00:20:00.000000Z')");
            execute("INSERT INTO t4 VALUES (1000, 100, '2024-01-01T00:30:00.000000Z')");

            assertQuery("""
                    SELECT t1.a, s1.b, s1.c, s1.d
                    FROM t1
                    JOIN LATERAL (
                        SELECT t2.b, s2.c, s2.d
                        FROM t2
                        JOIN LATERAL (
                            SELECT t3.c, s3.d
                            FROM t3
                            JOIN LATERAL (
                                SELECT d FROM t4 WHERE t4.t3_c = t3.c
                            ) s3
                            WHERE t3.t2_b = t2.b
                        ) s2
                        WHERE t2.t1_a = t1.a
                    ) s1
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td
                            1\t10\t100\t1000
                            """);
        });
    }

    // T66: 3-way UNION ALL inside lateral
    @Test
    public void testT66ThreeWayUnionAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_c (order_id INT, qty INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("INSERT INTO trades_a VALUES (1, 10, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO trades_b VALUES (1, 20, '2024-01-01T00:20:00.000000Z'), (2, 30, '2024-01-01T01:10:00.000000Z')");
            execute("INSERT INTO trades_c VALUES (2, 40, '2024-01-01T01:20:00.000000Z')");

            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades_a WHERE order_id = o.id
                        UNION ALL
                        SELECT qty FROM trades_b WHERE order_id = o.id
                        UNION ALL
                        SELECT qty FROM trades_c WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty
                            1\t10
                            1\t20
                            2\t30
                            2\t40
                            """);
        });
    }

    // T67: UNION ALL with heterogeneous branches (aggregate vs scan)
    @Test
    public void testT67UnionHeterogeneousBranches() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // Branch 1: aggregate (sum), Branch 2: scan (individual rows)
            // order 1: sum=30 + rows 10,20 → 10,20,30
            // order 2: sum=30 + row 30 → 30,30 (duplicate value from two branches)
            assertQuery("""
                    SELECT o.id, t.val
                    FROM orders o
                    JOIN LATERAL (
                        SELECT sum(qty) AS val FROM trades WHERE order_id = o.id
                        UNION ALL
                        SELECT qty AS val FROM trades WHERE order_id = o.id
                    ) t
                    ORDER BY o.id, t.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10.0
                            1\t20.0
                            1\t30.0
                            2\t30.0
                            2\t30.0
                            """);
        });
    }

    // T68: Nested lateral where inner references outermost level (skip level)
    @Test
    public void testT68NestedLateralSkipLevel() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (b INT, t1_a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (c INT, t1_a INT, t2_b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("""
                    INSERT INTO t2 VALUES
                    (10, 1, '2024-01-01T00:10:00.000000Z'),
                    (20, 2, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (100, 1, 10, '2024-01-01T00:20:00.000000Z'),
                    (200, 2, 20, '2024-01-01T01:20:00.000000Z'),
                    (300, 1, 20, '2024-01-01T01:30:00.000000Z')
                    """);

            // Inner lateral references both t2 (immediate parent) and t1 (grandparent)
            // t1.a=1, t2.b=10: t3 where t1_a=1 AND t2_b=10 → c=100
            // t1.a=2, t2.b=20: t3 where t1_a=2 AND t2_b=20 → c=200
            assertQuery("""
                    SELECT t1.a, s1.b, s1.c
                    FROM t1
                    JOIN LATERAL (
                        SELECT t2.b, s2.c
                        FROM t2
                        JOIN LATERAL (
                            SELECT c FROM t3
                            WHERE t3.t1_a = t1.a AND t3.t2_b = t2.b
                        ) s2
                        WHERE t2.t1_a = t1.a
                    ) s1
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            1\t10\t100
                            2\t20\t200
                            """);
        });
    }

    // T69: Cascading lateral with LEFT — second lateral references first, unmatched rows
    @Test
    public void testT69CascadingLateralLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE discounts (min_qty DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 100.0, '2024-01-01T00:10:00.000000Z'),
                    (2,  20.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO discounts VALUES
                    (50.0, 0.1, '2024-01-01T00:00:00.000000Z'),
                    (80.0, 0.2, '2024-01-01T00:00:01.000000Z')
                    """);

            // A: total_qty per order (LEFT → order 3 gets null)
            // B: discounts where min_qty <= A.total_qty (LEFT → order 2 qty=20 gets no discount)
            // order 1: qty=100 → discounts 50(0.1), 80(0.2)
            // order 2: qty=20 → no discount match → null
            // order 3: no trades → null total_qty → null
            assertQuery("""
                    SELECT o.id, a.total_qty, b.rate
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT sum(qty) AS total_qty FROM trades WHERE order_id = o.id
                    ) a
                    LEFT JOIN LATERAL (
                        SELECT rate FROM discounts WHERE min_qty <= a.total_qty
                    ) b
                    ORDER BY o.id, b.rate
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal_qty\trate
                            1\t100.0\t0.1
                            1\t100.0\t0.2
                            2\t20.0\tnull
                            3\tnull\tnull
                            """);
        });
    }

    // T70: Multiple correlated joins inside lateral — both inner join branches reference outer
    @Test
    public void testT70MultipleCorrelatedJoinsInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (order_id INT, product STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE payments (order_id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO items VALUES
                    (1, 'Apple', '2024-01-01T00:10:00.000000Z'),
                    (1, 'Banana', '2024-01-01T00:20:00.000000Z'),
                    (2, 'Cherry', '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO payments VALUES
                    (1, 50.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Inside the lateral: CROSS JOIN of two subqueries, BOTH correlated to outer o.id
            assertQuery("""
                    SELECT o.id, sub.item_cnt, sub.total_paid
                    FROM orders o
                    JOIN LATERAL (
                        SELECT ic.item_cnt, ps.total_paid
                        FROM (SELECT count(*)::INT AS item_cnt FROM items WHERE order_id = o.id) ic
                        CROSS JOIN (SELECT sum(amount) AS total_paid FROM payments WHERE order_id = o.id) ps
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\titem_cnt\ttotal_paid
                            1\t2\t50.0
                            2\t1\t50.0
                            """);
        });
    }

    // T71: Post-join WHERE filter on lateral output + aggregate filter inside lateral
    @Test
    public void testT71PostJoinFilterAndAggregateFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'X', 5.0,  '2024-01-01T00:10:00.000000Z'),
                    (1, 'X', 15.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'Y', 3.0,  '2024-01-01T00:30:00.000000Z'),
                    (2, 'X', 25.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'Y', 30.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Inner subquery: GROUP BY + WHERE total > 10 filters small groups
            // Post-join WHERE t.total > 20 further filters results
            // order 1: cat X total=20 (passes inner, fails post-join), cat Y total=3 (fails inner)
            // order 2: cat X total=25 (passes both), cat Y total=30 (passes both)
            assertQuery("""
                    SELECT o.id, t.category, t.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, total FROM (
                            SELECT category, sum(qty) AS total
                            FROM trades
                            WHERE order_id = o.id
                            GROUP BY category
                        ) WHERE total > 10
                    ) t
                    WHERE t.total > 20
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            2\tX\t25.0
                            2\tY\t30.0
                            """);
        });
    }

    @Test
    public void testT72FunctionLimitExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (1, 30, '2024-01-01T00:30:00.000000Z')
                    """);

            // Non-constant LIMIT expression: abs(2) = 2
            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2 WHERE t2.t1_id = t1.id ORDER BY val LIMIT abs(2)
                    ) sub
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            1\t10
                            1\t20
                            """);
        });
    }

    // T73: Window function embedded in expression (not top-level WindowExpression column)
    @Test
    public void testT73EmbeddedWindowExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z'),
                    (2, 40, '2024-01-01T01:20:00.000000Z')
                    """);

            assertQuery("""
                    SELECT t1.id, sub.val, sub.doubled_running
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, (sum(val) OVER (ORDER BY ts)) * 2 AS doubled_running
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	val	doubled_running
                            1	10	20.0
                            1	20	60.0
                            2	30	60.0
                            2	40	140.0
                            """);
        });
    }

    // T74: Window function inside UNION branch of lateral
    @Test
    public void testT74WindowInUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (2, 30, '2024-01-01T01:10:00.000000Z'),
                    (2, 40, '2024-01-01T01:20:00.000000Z')
                    """);

            // Each UNION branch has its own row_number() window function
            assertQuery("""
                    SELECT t1.id, sub.val, sub.rn
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, row_number() OVER (ORDER BY ts) AS rn
                        FROM t2
                        WHERE t2.t1_id = t1.id
                        UNION ALL
                        SELECT val, row_number() OVER (ORDER BY ts) AS rn
                        FROM t3
                        WHERE t3.t1_id = t1.id
                    ) sub
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval\trn
                            1\t10\t1
                            1\t20\t2
                            2\t30\t1
                            2\t40\t2
                            """);
        });
    }

    // T75: SELECT * with simple lateral — outer ref elimination + wildcard handling
    @Test
    public void testT75WildcardWithOuterRefElimination() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_a INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // SELECT * must not expose __qdb_outer_ref__ columns
            assertQuery("""
                    SELECT *
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, ts FROM t2 WHERE t2.t1_a = t1.a
                    ) sub
                    ORDER BY t1.a, sub.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tts\tval\tts1
                            1\t2024-01-01T00:00:00.000000Z\t10\t2024-01-01T00:10:00.000000Z
                            1\t2024-01-01T00:00:00.000000Z\t20\t2024-01-01T00:20:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z\t30\t2024-01-01T01:10:00.000000Z
                            """);
        });
    }

    // T76: UNION branch with non-eq correlation blocks outer ref elimination
    @Test
    public void testT76UnionBranchBlocksElimination() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (threshold INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (0, 100, '2024-01-01T00:00:00.000000Z'),
                    (1, 200, '2024-01-01T00:00:01.000000Z'),
                    (2, 300, '2024-01-01T00:00:02.000000Z')
                    """);

            // Branch 1: equality correlation (can eliminate)
            // Branch 2: non-equality correlation t3.threshold < t1.id (blocks elimination)
            // id=1: t2 val=10; t3 threshold<1 → threshold=0(val=100)
            // id=2: t2 val=20; t3 threshold<2 → threshold=0(val=100), threshold=1(val=200)
            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2 WHERE t2.t1_id = t1.id
                        UNION ALL
                        SELECT val FROM t3 WHERE t3.threshold < t1.id
                    ) sub
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10
                            1\t100
                            2\t20
                            2\t100
                            2\t200
                            """);
        });
    }

    // T77: LATEST BY inside UNION branch of lateral
    @Test
    public void testT77LatestByInUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_a VALUES
                    (1, 'X', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'X', 15.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'Y', 5.0,  '2024-01-01T00:30:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades_b VALUES
                    (2, 'X', 20.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'Y', 25.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 'Y', 30.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // LATEST BY inside each UNION branch: keeps last row per category
            assertQuery("""
                    SELECT o.id, sub.category, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, qty FROM trades_a
                        WHERE order_id = o.id
                        LATEST ON ts PARTITION BY category
                        UNION ALL
                        SELECT category, qty FROM trades_b
                        WHERE order_id = o.id
                        LATEST ON ts PARTITION BY category
                    ) sub
                    ORDER BY o.id, sub.category
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcategory\tqty
                            1\tX\t15.0
                            1\tY\t5.0
                            2\tX\t20.0
                            2\tY\t30.0
                            """);
        });
    }

    // T77b: LATEST BY + LEFT lateral — unmatched outer rows get NULL
    @Test
    public void testT77bLatestByLeft() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'B', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'A', 40.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // order 1: latest A=20, latest B=30
            // order 2: latest A=40
            // order 3: no trades → NULL fill
            assertQuery("""
                    SELECT o.id, t.category, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT category, qty FROM trades
                        WHERE order_id = o.id
                        LATEST ON ts PARTITION BY category
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\tqty
                            1\tA\t20.0
                            1\tB\t30.0
                            2\tA\t40.0
                            3\t\tnull
                            """);
        });
    }

    // T77c: LATEST BY + multiple correlation columns (fast path with 2 physical cols)
    @Test
    public void testT77cLatestByMultiCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE markets (mm_id SYMBOL, symbol SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (mm_id SYMBOL, symbol SYMBOL, side SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO markets VALUES
                    ('mm1', 'AAPL', '2024-01-01T00:00:00.000000Z'),
                    ('mm2', 'AAPL', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                    ('mm1', 'AAPL', 'BID', 99.0,  '2024-01-01T00:10:00.000000Z'),
                    ('mm1', 'AAPL', 'BID', 100.0, '2024-01-01T00:20:00.000000Z'),
                    ('mm1', 'AAPL', 'ASK', 101.0, '2024-01-01T00:30:00.000000Z'),
                    ('mm2', 'AAPL', 'BID', 98.0,  '2024-01-01T01:10:00.000000Z'),
                    ('mm2', 'AAPL', 'ASK', 102.0, '2024-01-01T01:20:00.000000Z'),
                    ('mm2', 'AAPL', 'ASK', 103.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // Two correlation columns: mm_id + symbol
            // mm1/AAPL: latest BID=100, latest ASK=101
            // mm2/AAPL: latest BID=98, latest ASK=103
            assertQuery("""
                    SELECT m.mm_id, m.symbol, q.side, q.price
                    FROM markets m
                    JOIN LATERAL (
                        SELECT side, price FROM quotes
                        WHERE mm_id = m.mm_id AND symbol = m.symbol
                        LATEST ON ts PARTITION BY side
                    ) q
                    ORDER BY m.mm_id, q.side
                    """)
                    .noLeakCheck()
                    .returns("""
                            mm_id\tsymbol\tside\tprice
                            mm1\tAAPL\tASK\t101.0
                            mm1\tAAPL\tBID\t100.0
                            mm2\tAAPL\tASK\t103.0
                            mm2\tAAPL\tBID\t98.0
                            """);
        });
    }

    // T77d: LATEST BY + non-eq correlation → fallback to window function
    @Test
    public void testT77dLatestByNonEqFallback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:15:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    ('A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    ('B', 30.0, '2024-01-01T00:30:00.000000Z'),
                    ('A', 40.0, '2024-01-01T01:10:00.000000Z'),
                    ('B', 50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Non-eq correlation: ts > o.start_ts (no equality → fallback to window func)
            // order 1 (start_ts=00:15): trades after 00:15 → A@00:20(20), B@00:30(30)
            //   latest per category: A=20, B=30
            // order 2 (start_ts=01:00): trades after 01:00 → A@01:10(40), B@01:20(50)
            //   latest per category: A=40, B=50
            assertQuery("""
                    SELECT o.id, t.category, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, qty FROM trades
                        WHERE ts > o.start_ts
                        LATEST ON ts PARTITION BY category
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	category	qty
                            1	A	40.0
                            1	B	50.0
                            2	A	40.0
                            2	B	50.0
                            """);

            assertQuery("""
                    SELECT o.id, t.*
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, qty
                        FROM (
                            SELECT category, qty FROM trades
                            WHERE ts > o.start_ts
                            LATEST ON ts PARTITION BY category
                        ) latest_trade
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\tqty
                            1\tA\t40.0
                            1\tB\t50.0
                            2\tA\t40.0
                            2\tB\t50.0
                            """);
        });
    }

    // T77e1: LATEST BY PARTITION BY references outer column directly (no WHERE correlation)
    // Correlation is ONLY in PARTITION BY (o.id), not in WHERE → fallback to window function
    @Test
    public void testT77e1LatestByPartitionByOuterCol() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // PARTITION BY o.id → outer column in PARTITION BY, no WHERE
            // For each order, all trades are considered, grouped by o.id
            // Since o.id is constant per lateral execution, each order gets the latest trade overall
            // order 1: latest of ALL trades = qty=30 (ts=01:10)
            // order 2: latest of ALL trades = qty=30 (ts=01:10)
            assertQuery("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        LATEST ON ts PARTITION BY id
                    ) t
                    ORDER BY o.id
                    """)
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t30.0
                            2\t30.0
                            """);
        });
    }

    // T77e: LATEST BY + eq + non-eq mixed correlation → fallback to window function
    @Test
    public void testT77eLatestByMixedCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:15:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:15:00.000000Z', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'B', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'A', 40.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'A', 50.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 'B', 60.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // eq: order_id = o.id (→ fast path, add order_id to PARTITION BY)
            // non-eq: ts > o.min_ts (stays in WHERE as filter)
            // order 1 (min_ts=00:15): trades with order_id=1 AND ts>00:15 → A@00:20(20), B@00:30(30)
            //   latest per category: A=20, B=30
            // order 2 (min_ts=01:15): trades with order_id=2 AND ts>01:15 → A@01:20(50), B@01:30(60)
            //   latest per category: A=50, B=60
            assertQuery("""
                    SELECT o.id, t.category, t.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, qty FROM trades
                        WHERE order_id = o.id AND ts > o.min_ts
                        LATEST ON ts PARTITION BY category
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\tqty
                            1\tA\t20.0
                            1\tB\t30.0
                            2\tA\t50.0
                            2\tB\t60.0
                            """);
        });
    }

    // T77f: LATEST BY + LEFT + non-eq fallback — unmatched rows get NULL
    @Test
    public void testT77fLatestByLeftNonEqFallback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, start_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, '2024-01-01T00:15:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T23:00:00.000000Z', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    ('A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    ('B', 30.0, '2024-01-01T00:30:00.000000Z')
                    """);

            // order 1 (start_ts=00:15): trades after 00:15 → A=20, B=30
            // order 2 (start_ts=23:00): no trades after 23:00 → NULL
            assertQuery("""
                    SELECT o.id, t.category, t.qty
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT category, qty FROM trades
                        WHERE ts > o.start_ts
                        LATEST ON ts PARTITION BY category
                    ) t
                    ORDER BY o.id, t.category
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\tqty
                            1\tA\t20.0
                            1\tB\t30.0
                            2\t\tnull
                            """);
        });
    }

    // T78: LEFT lateral with empty outer table — zero rows propagated
    @Test
    public void testT78EmptyOuterTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t2 VALUES (1, 10, '2024-01-01T00:10:00.000000Z')");

            // Empty outer with INNER → 0 rows
            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    JOIN LATERAL (SELECT val FROM t2 WHERE t2.t1_id = t1.id) sub
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            """);

            // Empty outer with LEFT → 0 rows (LEFT doesn't create rows from nothing)
            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    LEFT JOIN LATERAL (SELECT val FROM t2 WHERE t2.t1_id = t1.id) sub
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tval
                            """);
        });
    }

    // T79: Correlated ref only in ORDER BY (not in WHERE, SELECT, or GROUP BY)
    @Test
    public void testT79CorrelatedRefInOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, sort_dir INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 1, '2024-01-01T00:00:00.000000Z'),
                    (2, -1, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z'),
                    (2, 40, '2024-01-01T01:20:00.000000Z')
                    """);

            // ORDER BY uses outer column in expression: val * t1.sort_dir
            // id=1 sort_dir=1: order by val*1 ASC → 10, 20
            // id=2 sort_dir=-1: order by val*(-1) ASC → 40, 30 (since -40 < -30)
            assertQuery("""
                    SELECT t1.id, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2
                        WHERE t2.t1_id = t1.id
                        ORDER BY val * t1.sort_dir
                    ) sub
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id	val
                            1	20
                            1	10
                            2	30
                            2	40
                            """);
        });
    }

    // T80: Window function compensation — multiple windows with different ORDER BY
    @Test
    public void testT80WindowCompensation() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 30.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 50.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 40.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Two window functions with different ORDER BY inside lateral
            // rn_ts: rank by timestamp, rn_qty: rank by qty DESC
            assertQuery("""
                    SELECT o.id, sub.qty, sub.rn_ts, sub.rn_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty,
                               row_number() OVER (ORDER BY ts) AS rn_ts,
                               row_number() OVER (ORDER BY qty DESC) AS rn_qty
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.rn_ts
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\trn_ts\trn_qty
                            1\t10.0\t1\t3
                            1\t30.0\t2\t1
                            1\t20.0\t3\t2
                            2\t50.0\t1\t1
                            2\t40.0\t2\t2
                            """);
        });
    }

    // T80b: Complex window functions — running sum, lag, rank with PARTITION BY + frame
    @Test
    public void testT80bComplexWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, category SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, 100.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 20.0, 200.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'A', 30.0, 150.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'B', 40.0, 300.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'B', 50.0, 250.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 'B', 60.0, 350.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // Multiple complex window functions:
            // running_qty: cumulative sum of qty
            // prev_price: lag(price, 1) — previous trade's price (null for first)
            // price_rank: dense_rank by price DESC
            // avg_qty: running average of qty
            assertQuery("""
                    SELECT o.id, sub.qty, sub.price, sub.running_qty,
                           sub.prev_price, sub.price_rank, sub.avg_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty, price,
                               sum(qty) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_qty,
                               lag(price, 1) OVER (ORDER BY ts) AS prev_price,
                               dense_rank() OVER (ORDER BY price DESC) AS price_rank,
                               avg(qty) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS avg_qty
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty\tprice\trunning_qty\tprev_price\tprice_rank\tavg_qty
                            1\t10.0\t100.0\t10.0\tnull\t3\t10.0
                            1\t20.0\t200.0\t30.0\t100.0\t1\t15.0
                            1\t30.0\t150.0\t60.0\t200.0\t2\t20.0
                            2\t40.0\t300.0\t40.0\tnull\t2\t40.0
                            2\t50.0\t250.0\t90.0\t300.0\t3\t45.0
                            2\t60.0\t350.0\t150.0\t250.0\t1\t50.0
                            """);
        });
    }

    // T80c: Window function with explicit PARTITION BY inside lateral
    @Test
    public void testT80cWindowWithPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'BUY',  10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'SELL', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'BUY',  30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'BUY',  40.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'BUY',  50.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // Window with user-specified PARTITION BY side — decorrelation must
            // add outer ref grouping cols to PARTITION BY alongside the user's column
            // rn: row_number per side within each order
            // side_total: running sum per side within each order
            assertQuery("""
                    SELECT o.id, sub.side, sub.qty, sub.rn, sub.side_total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT side, qty,
                               row_number() OVER (PARTITION BY side ORDER BY ts) AS rn,
                               sum(qty) OVER (PARTITION BY side ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS side_total
                        FROM trades
                        WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.side, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tside\tqty\trn\tside_total
                            1\tBUY\t10.0\t1\t10.0
                            1\tBUY\t30.0\t2\t40.0
                            1\tSELL\t20.0\t1\t20.0
                            2\tBUY\t40.0\t1\t40.0
                            2\tBUY\t50.0\t2\t90.0
                            """);
        });
    }

    // T81: JOIN inside UNION inside lateral
    @Test
    public void testT81JoinInsideUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE refunds (order_id INT, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE labels (order_id INT, label SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO refunds VALUES
                    (1, 5.0, '2024-01-01T00:20:00.000000Z')
                    """);
            execute("""
                    INSERT INTO labels VALUES
                    (1, 'trade', '2024-01-01T00:10:00.000000Z'),
                    (2, 'trade', '2024-01-01T01:10:00.000000Z'),
                    (1, 'refund', '2024-01-01T00:20:00.000000Z')
                    """);

            // UNION branch 1: trades JOIN labels (both correlated)
            // UNION branch 2: refunds JOIN labels (both correlated)
            assertQuery("""
                    SELECT o.id, sub.val, sub.label
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty AS val, l.label
                        FROM trades t
                        JOIN labels l ON l.order_id = t.order_id AND l.label = 'trade'
                        WHERE t.order_id = o.id
                        UNION ALL
                        SELECT r.amount AS val, l.label
                        FROM refunds r
                        JOIN labels l ON l.order_id = r.order_id AND l.label = 'refund'
                        WHERE r.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.val DESC
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval\tlabel
                            1\t10.0\ttrade
                            1\t5.0\trefund
                            2\t20.0\ttrade
                            """);
        });
    }

    // T82: UNION inside JOIN inside lateral
    @Test
    public void testT82UnionInsideJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_a (order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades_b (order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tags (order_id INT, tag SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("INSERT INTO trades_a VALUES (1, 10.0, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO trades_b VALUES (1, 20.0, '2024-01-01T00:20:00.000000Z'), (2, 30.0, '2024-01-01T01:10:00.000000Z')");
            execute("""
                    INSERT INTO tags VALUES
                    (1, 'VIP', '2024-01-01T00:00:00.000000Z'),
                    (2, 'STD', '2024-01-01T01:00:00.000000Z')
                    """);

            // Inner UNION (trades_a + trades_b) cross joined with tags — both correlated to outer
            assertQuery("""
                    SELECT o.id, sub.total_qty, sub.tag
                    FROM orders o
                    JOIN LATERAL (
                        SELECT u.total_qty, tg.tag
                        FROM (
                            SELECT sum(qty) AS total_qty FROM (
                                SELECT qty FROM trades_a WHERE order_id = o.id
                                UNION ALL
                                SELECT qty FROM trades_b WHERE order_id = o.id
                            )
                        ) u
                        CROSS JOIN (SELECT tag FROM tags WHERE order_id = o.id) tg
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttotal_qty\ttag
                            1\t30.0\tVIP
                            2\t30.0\tSTD
                            """);
        });
    }

    // T83: JOIN with mixed correlation — some branches correlated, some not
    @Test
    public void testT83JoinMixedCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, product_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE products (id INT, name STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 100, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 200, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 100, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO products VALUES
                    (100, 'Apple', '2024-01-01T00:00:00.000000Z'),
                    (200, 'Banana', '2024-01-01T00:00:01.000000Z')
                    """);

            // trades: correlated (order_id = o.id)
            // products: NOT correlated (joined to trades, not to outer)
            assertQuery("""
                    SELECT o.id, sub.name, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT p.name, t.qty
                        FROM trades t
                        JOIN products p ON p.id = t.product_id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.name
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tqty
                            1\tApple\t10.0
                            1\tBanana\t20.0
                            2\tApple\t30.0
                            """);
        });
    }

    // T84: UNION with mixed correlation — one branch correlated, other uncorrelated
    @Test
    public void testT84UnionMixedCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // Branch 1: correlated (order_id = o.id)
            // Branch 2: uncorrelated constant row
            assertQuery("""
                    SELECT o.id, sub.val
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty AS val FROM trades WHERE order_id = o.id
                        UNION ALL
                        SELECT 0 AS val FROM long_sequence(1)
                    ) sub
                    ORDER BY o.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t0.0
                            1\t10.0
                            2\t0.0
                            2\t20.0
                            """);
        });
    }

    // T85: ASOF JOIN inside lateral
    @Test
    public void testT85AsofJoinInsideLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                    (100.0, '2024-01-01T00:05:00.000000Z'),
                    (101.0, '2024-01-01T00:15:00.000000Z'),
                    (102.0, '2024-01-01T01:05:00.000000Z')
                    """);

            // ASOF JOIN inside lateral: each trade gets the most recent price at trade time
            // trade(qty=10,ts=00:10) asof prices → price=100 (at 00:05)
            // trade(qty=20,ts=00:30) asof prices → price=101 (at 00:15)
            // trade(qty=30,ts=01:10) asof prices → price=102 (at 01:05)
            assertQuery("""
                    SELECT o.id, sub.qty, sub.price
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, p.price
                        FROM trades t
                        ASOF JOIN prices p
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tprice
                            1\t10.0\t100.0
                            1\t20.0\t101.0
                            2\t30.0\t102.0
                            """);

            assertQuery("""
                    SELECT o.id, sub.qty, sub.price, sub.rn
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, p.price, row_number() OVER (ORDER BY p.ts DESC) AS rn
                        FROM trades t
                        ASOF JOIN prices p
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .returns("""
                            id	qty	price	rn
                            1	10.0	100.0	2
                            1	20.0	101.0	1
                            2	30.0	102.0	1
                            """);
        });
    }

    // T86: Correlated JOIN ON with uncorrelated branches
    @Test
    public void testT86CorrelatedJoinOnUncorrelatedBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, category SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE limits (category SYMBOL, max_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'A', '2024-01-01T00:00:00.000000Z'),
                    (2, 'B', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    ('A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    ('A', 20.0, '2024-01-01T00:20:00.000000Z'),
                    ('B', 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO limits VALUES
                    ('A', 15.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', 50.0, '2024-01-01T00:00:01.000000Z')
                    """);

            // JOIN ON has correlation (o.category) but both branches (trades, limits) are uncorrelated
            // Only the JOIN condition references the outer table
            assertQuery("""
                    SELECT o.id, sub.qty, sub.max_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, l.max_qty
                        FROM trades t
                        JOIN limits l ON l.category = t.category
                        WHERE t.category = o.category
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tmax_qty
                            1\t10.0\t15.0
                            1\t20.0\t15.0
                            2\t30.0\t50.0
                            """);
        });
    }

    // T87: Correlated JOIN ON + correlated branch — both criteria and branch have correlation
    @Test
    public void testT87CorrelatedJoinOnAndBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, min_qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE factors (trade_order_id INT, factor DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, 5.0,  '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO factors VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // trades: correlated WHERE (order_id = o.id AND qty > o.min_qty)
            // factors: joined to trades via non-correlated ON
            // WHERE has both eq correlation (order_id) and non-eq correlation (qty > min_qty)
            // order 1 (min_qty=15): only qty=20 passes ON condition, factor=1.5, result=30
            // order 2 (min_qty=5): only qty=30 passes ON condition, factor=2.0, result=60
            assertQuery("""
                    SELECT o.id, sub.adjusted_qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty * f.factor AS adjusted_qty
                        FROM trades t
                        JOIN factors f ON f.trade_order_id = t.order_id
                        WHERE t.order_id = o.id AND t.qty > o.min_qty
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tadjusted_qty
                            1\t30.0
                            2\t60.0
                            """);
        });
    }

    @Test
    public void testT87bCommaLateral() throws Exception {
        assertQuery("""
                SELECT ss1.x, ss2.y, ss3.z FROM
                  (SELECT 1 AS x) ss1
                  LEFT JOIN (SELECT 2 AS y) ss2 ON (true),
                  LATERAL (SELECT ss2.y AS z FROM long_sequence(1) LIMIT 1) ss3
                """)
                .noRandomAccess()
                .expectSize()
                .returns("""
                        x\ty\tz
                        1\t2\t2
                        """);
    }

    // T88: Unqualified correlated ref — exercises LateralBinder no-dot fallback
    @Test
    public void testT88UnqualifiedCorrelatedRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_a INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t1 VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (2, 20, '2024-01-01T01:10:00.000000Z')
                    """);

            // 'a' in WHERE is unqualified — resolves to t1.a via no-dot fallback
            assertQuery("""
                    SELECT t1.a, sub.val
                    FROM t1
                    JOIN LATERAL (
                        SELECT val FROM t2 WHERE t1_a = a
                    ) sub
                    ORDER BY t1.a
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tval
                            1\t10
                            2\t20
                            """);
        });
    }

    // T89: GROUP BY in UNION branch inside lateral
    @Test
    public void testT89GroupByInUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE refunds (order_id INT, category SYMBOL, amt DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'X', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'X', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 'Y', 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO refunds VALUES
                    (1, 'X', 5.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'Y', 8.0, '2024-01-01T01:20:00.000000Z')
                    """);

            // UNION: branch 1 has GROUP BY, branch 2 has GROUP BY
            // Both need groupingCols added to their GROUP BY
            assertQuery("""
                    SELECT o.id, sub.category, sub.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, sum(qty) AS total FROM trades
                        WHERE order_id = o.id GROUP BY category
                        UNION ALL
                        SELECT category, sum(amt) AS total FROM refunds
                        WHERE order_id = o.id GROUP BY category
                    ) sub
                    ORDER BY o.id, sub.total DESC
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcategory\ttotal
                            1\tX\t30.0
                            1\tX\t5.0
                            2\tY\t30.0
                            2\tY\t8.0
                            """);
        });
    }

    // T90: LIMIT + offset with GROUP BY (exercises LateralBinder.bindCorrelatedLimit wrapping path)
    @Test
    public void testT90LimitOffsetWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'B', 20.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'C', 30.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'A', 40.0, '2024-01-01T01:10:00.000000Z'),
                    (2, 'B', 50.0, '2024-01-01T01:20:00.000000Z'),
                    (2, 'C', 60.0, '2024-01-01T01:30:00.000000Z')
                    """);

            // GROUP BY + ORDER BY total DESC + LIMIT 1, 2 (skip top-1, take next 2)
            // order 1: A=10, B=20, C=30 → sorted DESC: C(30), B(20), A(10) → skip 1, take 2: B(20), A(10)
            // order 2: A=40, B=50, C=60 → sorted DESC: C(60), B(50), A(40) → skip 1, take 2: B(50), A(40)
            assertQuery("""
                    SELECT o.id, sub.category, sub.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT category, sum(qty) AS total
                        FROM trades WHERE order_id = o.id
                        GROUP BY category
                        ORDER BY total DESC
                        LIMIT 1, 3
                    ) sub
                    ORDER BY o.id, sub.total
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcategory\ttotal
                            1\tA\t10.0
                            1\tB\t20.0
                            2\tA\t40.0
                            2\tB\t50.0
                            """);
        });
    }

    // T91: Subquery as outer table — exercises LateralBinder deepClone path
    @Test
    public void testT91SubqueryOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, status SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'active', '2024-01-01T00:00:00.000000Z'),
                    (2, 'closed', '2024-01-01T01:00:00.000000Z'),
                    (3, 'active', '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 30.0, '2024-01-01T02:10:00.000000Z')
                    """);

            // Outer is a subquery (not a bare table) — LateralBinder
            // takes the nestedModel path and deep-clones it
            assertQuery("""
                    SELECT o.id, sub.total
                    FROM (SELECT id, ts FROM orders WHERE status = 'active') o
                    JOIN LATERAL (
                        SELECT sum(qty) AS total FROM trades WHERE order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ttotal
                            1\t30.0
                            3\t30.0
                            """);
        });
    }

    // T92: SELECT * with mixed eq/non-eq correlation — wildcard + partial elimination
    @Test
    public void testT92WildcardMixedCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, threshold INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 15, '2024-01-01T00:00:00.000000Z'),
                    (2, 25, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z'),
                    (2, 40, '2024-01-01T01:20:00.000000Z')
                    """);

            // SELECT * + eq correlation (t1_id = id) + non-eq (val > threshold)
            // id=1, threshold=15: val>15 → val=20
            // id=2, threshold=25: val>25 → val=30, val=40
            // __qdb_outer_ref__ columns must NOT appear in output
            assertQuery("""
                    SELECT *
                    FROM t1
                    JOIN LATERAL (
                        SELECT val, ts FROM t2
                        WHERE t2.t1_id = t1.id AND t2.val > t1.threshold
                    ) sub
                    ORDER BY t1.id, sub.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tthreshold\tts\tval\tts1
                            1\t15\t2024-01-01T00:00:00.000000Z\t20\t2024-01-01T00:20:00.000000Z
                            2\t25\t2024-01-01T01:00:00.000000Z\t30\t2024-01-01T01:10:00.000000Z
                            2\t25\t2024-01-01T01:00:00.000000Z\t40\t2024-01-01T01:20:00.000000Z
                            """);
        });
    }

    // T93: Correlated subquery inside lateral WHERE (IN subquery)
    @Test
    public void testT93CorrelatedSubqueryInLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE valid_orders (order_id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 30.0, '2024-01-01T02:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO valid_orders VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);

            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id
                          AND order_id IN (SELECT order_id FROM valid_orders)
                    ) sub
                    ORDER BY o.id
                    """)
                    .fails(126, "cannot compare LONG with type CURSOR");
        });
    }

    // T94: Lateral with DISTINCT + GROUP BY on same query (LateralBinder + LateralBinder.compensateScalarAggregate)
    @Test
    public void testT94DistinctWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (order_id INT, category SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 'A', 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 10.0, '2024-01-01T00:20:00.000000Z'),
                    (1, 'B', 20.0, '2024-01-01T00:30:00.000000Z'),
                    (2, 'A', 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // DISTINCT on top of GROUP BY — both compensations must add groupingCols
            assertQuery("""
                    SELECT o.id, sub.category, sub.total
                    FROM orders o
                    JOIN LATERAL (
                        SELECT DISTINCT category, sum(qty) AS total
                        FROM trades
                        WHERE order_id = o.id
                        GROUP BY category
                    ) sub
                    ORDER BY o.id, sub.category
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcategory\ttotal
                            1\tA\t20.0
                            1\tB\t20.0
                            2\tA\t30.0
                            """);
        });
    }

    // T95: LEFT LATERAL count — outer table has column with same name as count alias
    // Scalar-count identity must NOT wrap t1.cnt with coalesce
    @Test
    public void testT95LeftCountAliasClashWithOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, cnt INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, '2024-01-01T01:00:00.000000Z'),
                    (3, 300, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // t1.cnt is a regular column (100, 200, 300), sub.cnt is count(*)
            // Only sub.cnt should become coalesce(sub.cnt, 0) for the LEFT unmatched row
            assertQuery("""
                    SELECT t1.cnt, sub.cnt
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt FROM t2 WHERE t2.t1_id = t1.id
                    ) sub ON true
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            cnt\tcnt1
                            100\t2
                            200\t1
                            300\t0
                            """);
        });
    }

    // T95b: Same as T95 but with wildcard SELECT *
    @Test
    public void testT95bLeftCountAliasClashWithOuterColumnWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, cnt INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, '2024-01-01T01:00:00.000000Z'),
                    (3, 300, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // With SELECT *, wildcard expansion may rename sub.cnt to cnt1
            // Only the lateral count column should get coalesce, not t1.cnt
            assertQuery("""
                    SELECT *
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt FROM t2 WHERE t2.t1_id = t1.id
                    ) sub ON true
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\tts\tcnt1
                            1\t100\t2024-01-01T00:00:00.000000Z\t2
                            2\t200\t2024-01-01T01:00:00.000000Z\t1
                            3\t300\t2024-01-01T02:00:00.000000Z\t0
                            """);
        });
    }

    // T96: LEFT LATERAL with multiple count columns + wildcard
    @Test
    public void testT96LeftMultipleCountColumnsWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, category SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 'A', 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 'A', 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 'B', 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // GROUP BY can remove the aggregate row. Both counts must remain NULL for an unmatched group.
            assertQuery("""
                    SELECT *
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT category, count(*) AS cnt_all, count(category) AS cnt_cat
                        FROM t2
                        WHERE t2.t1_id = t1.id
                        GROUP BY category
                    ) sub ON true
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tcategory\tcnt_all\tcnt_cat
                            1\t2024-01-01T00:00:00.000000Z\tA\t2\t2
                            2\t2024-01-01T01:00:00.000000Z\tB\t1\t1
                            3\t2024-01-01T02:00:00.000000Z\t\tnull\tnull
                            """);
        });
    }

    // T96b: LEFT LATERAL count with explicit column list (non-wildcard)
    @Test
    public void testT96bLeftCountExplicitColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // Non-wildcard: explicit t1.id and sub.cnt columns
            assertQuery("""
                    SELECT t1.id, sub.cnt, sub.total
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, sum(val) AS total
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON true
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt\ttotal
                            1\t2\t30
                            2\t1\t30
                            3\t0\tnull
                            """);
        });
    }

    // T97: LEFT LATERAL count + sum with wildcard, no GROUP BY (scalar aggregate)
    @Test
    public void testT97LeftCountAndSumWildcard() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 30, '2024-01-01T01:10:00.000000Z')
                    """);

            // count(*) should be 0 for unmatched, sum should be null
            assertQuery("""
                    SELECT *
                    FROM t1
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt, sum(val) AS total
                        FROM t2
                        WHERE t2.t1_id = t1.id
                    ) sub ON true
                    ORDER BY t1.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tts\tcnt\ttotal
                            1\t2024-01-01T00:00:00.000000Z\t2\t30
                            2\t2024-01-01T01:00:00.000000Z\t1\t30
                            3\t2024-01-01T02:00:00.000000Z\t0\tnull
                            """);
        });
    }

    // T97: LIMIT 0 inside lateral — should return no rows per group
    @Test
    public void testT97LimitZero() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 20.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // LIMIT 0 should produce zero rows → INNER join produces empty result
            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id
                        ORDER BY qty
                        LIMIT 0
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            """);
        });
    }

    // T98: NULL in non-equality correlation predicate
    @Test
    public void testT98NullInNonEqualityCorrelation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, threshold DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 15.0, '2024-01-01T00:00:00.000000Z'),
                    (2, NULL, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // NULL threshold: qty > NULL is false, so order 2 matches no trades
            assertQuery("""
                    SELECT o.id, sub.qty
                    FROM orders o
                    JOIN LATERAL (
                        SELECT qty FROM trades
                        WHERE order_id = o.id AND qty > o.threshold
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tqty
                            1\t20.0
                            """);
        });
    }

    // T98: outer WHERE filter + non-equality lateral correlation.
    @Test
    public void testT98OuterWhereFilterWithNonEqLateral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, status SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'ACTIVE', '2024-01-01T00:00:00.000000Z'),
                    (2, 'CLOSED', '2024-01-01T01:00:00.000000Z'),
                    (3, 'ACTIVE', '2024-01-01T02:00:00.000000Z'),
                    (4, 'ACTIVE', '2024-01-01T03:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 40.0, '2024-01-01T02:10:00.000000Z')
                    """);

            // Non-equality correlation (order_id > o.id) prevents elimination
            // Only ACTIVE orders are included
            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id >= o.id AND order_id < o.id + 1
                    ) sub ON true
                    WHERE o.status = 'ACTIVE'
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tcnt
                            1\t2
                            3\t1
                            4\t0
                            """);
        });
    }

    // T98b: single source + unqualified WHERE column name
    // Regression test: LateralBinder must resolve unqualified columns
    @Test
    public void testT98bOuterWhereUnqualifiedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, status SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 'ACTIVE', '2024-01-01T00:00:00.000000Z'),
                    (2, 'CLOSED', '2024-01-01T01:00:00.000000Z'),
                    (3, 'ACTIVE', '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);

            // Unqualified 'status' (no alias prefix) — must still be pushed down
            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id >= o.id AND order_id < o.id + 1
                    ) sub ON true
                    WHERE status = 'ACTIVE'
                    ORDER BY o.id
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [id]
                                VirtualRecord
                                  functions: [o.id,coalesce(sub.cnt,0L)]
                                    Hash Left Outer Join Light
                                      condition: sub.__qdb_outer_ref__0_id=o.id
                                      filter: true
                                        Async JIT Filter workers: 1
                                          filter: status='ACTIVE'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: orders
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_id]
                                                  values: [count(*)]
                                                    Filter filter: (order_id>=__qdb_outer_ref__0.__qdb_outer_ref__0_id and order_id<__qdb_outer_ref__0.__qdb_outer_ref__0_id+1)
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: trades
                                                            Async JIT Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_id]
                                                              filter: status='ACTIVE'
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: orders
                            """)
                    .returns("""
                            id\tcnt
                            1\t2
                            3\t0
                            """);
        });
    }

    // T98c: WHERE with function expression — push down abs(o.id) > 1
    @Test
    public void testT98cOuterWhereWithFunction() throws Exception {
        assertMemoryLeak(() -> {
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z'),
                    (3, '2024-01-01T02:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z'),
                    (3, 40.0, '2024-01-01T02:10:00.000000Z')
                    """);

            // Function expression: abs(o.id) > 1 filters orders 2 and 3
            assertQuery("""
                    SELECT o.id, sub.cnt
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM trades
                        WHERE order_id >= o.id AND order_id < o.id + 1
                    ) sub ON true
                    WHERE abs(o.id) > 1
                    ORDER BY o.id
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [id]
                                VirtualRecord
                                  functions: [o.id,coalesce(sub.cnt,0L)]
                                    Hash Left Outer Join Light
                                      condition: sub.__qdb_outer_ref__0_id=o.id
                                      filter: true
                                        Async Filter workers: 1
                                          filter: 1<abs(id)
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: orders
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_id]
                                                  values: [count(*)]
                                                    Filter filter: (order_id>=__qdb_outer_ref__0.__qdb_outer_ref__0_id and order_id<__qdb_outer_ref__0.__qdb_outer_ref__0_id+1)
                                                        Cross Join
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: trades
                                                            Async Group By workers: 1
                                                              keys: [__qdb_outer_ref__0_id]
                                                              filter: 1<abs(id)
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: orders
                            """)
                    .returns("""
                            id\tcnt
                            2\t1
                            3\t1
                            """);
        });
    }

    // T98d: multi-source lateral + qualified WHERE on one source
    @Test
    public void testT98dMultiSourceOuterWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, status SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, category SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (a INT, b SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 'ACTIVE', '2024-01-01T00:00:00.000000Z'),
                    (2, 'CLOSED', '2024-01-01T01:00:00.000000Z'),
                    (3, 'ACTIVE', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 'X', '2024-01-01T00:00:00.000000Z'),
                    (2, 'Y', '2024-01-01T01:00:00.000000Z'),
                    (3, 'X', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (1, 'X', 10, '2024-01-01T00:10:00.000000Z'),
                    (1, 'X', 20, '2024-01-01T00:20:00.000000Z'),
                    (2, 'Y', 30, '2024-01-01T01:10:00.000000Z'),
                    (3, 'X', 40, '2024-01-01T02:10:00.000000Z')
                    """);

            // Correlates with both t1 and t2; WHERE filters only t1
            assertQuery("""
                    SELECT t1.id, t2.category, sub.cnt
                    FROM t1
                    JOIN t2 ON t1.id = t2.t1_id
                    JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t3
                        WHERE t3.a >= t1.id AND t3.a < t1.id + 1
                          AND t3.b = t2.category
                    ) sub ON true
                    WHERE t1.status = 'ACTIVE'
                    ORDER BY t1.id
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [id]
                                VirtualRecord
                                  functions: [t1.id,t2.category,coalesce(sub.cnt,0L)]
                                    Hash Left Outer Join Light
                                      condition: sub.__qdb_outer_ref__0_id=t1.id and sub.__qdb_outer_ref__0_category=t2.category
                                      symbolKeyJoin: true
                                        Hash Join Light
                                          condition: t2.t1_id=t1.id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: status='ACTIVE'
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t1
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_category]
                                                  values: [count(*)]
                                                    Filter filter: (a>=__qdb_outer_ref__0.__qdb_outer_ref__0_id and a<__qdb_outer_ref__0.__qdb_outer_ref__0_id+1)
                                                        Hash Join Light
                                                          condition: __qdb_outer_ref__0_category=b
                                                          symbolKeyJoin: true
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: t3
                                                            Hash
                                                                GroupBy vectorized: false
                                                                  keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_category]
                                                                    Hash Join Light
                                                                      condition: t2.t1_id=t1.id
                                                                        PageFrame
                                                                            Row forward scan
                                                                            Frame forward scan on: t2
                                                                        Hash
                                                                            Async JIT Filter workers: 1
                                                                              filter: status='ACTIVE'
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: t1
                            """)
                    .returns("""
                            id\tcategory\tcnt
                            1\tX\t2
                            3\tX\t1
                            """);
        });
    }

    // T98e: WHERE predicate references both outer sources — must NOT be pushed
    // to any single base (predicate stays only in outer WHERE)
    @Test
    public void testT98eWhereAcrossMultipleSources() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (t1_id INT, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 (a INT, b INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t1 VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T01:00:00.000000Z'),
                    (3, 30, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t2 VALUES
                    (1, 5, '2024-01-01T00:00:00.000000Z'),
                    (2, 25, '2024-01-01T01:00:00.000000Z'),
                    (3, 15, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t3 VALUES
                    (1, 5, '2024-01-01T00:10:00.000000Z'),
                    (2, 25, '2024-01-01T01:10:00.000000Z'),
                    (3, 15, '2024-01-01T02:10:00.000000Z')
                    """);

            // WHERE t1.val > t2.val spans both sources — cannot be pushed to either base
            assertQuery("""
                    SELECT t1.id, t2.val AS t2_val, sub.cnt
                    FROM t1
                    JOIN t2 ON t1.id = t2.t1_id
                    JOIN LATERAL (
                        SELECT count(*) AS cnt
                        FROM t3
                        WHERE t3.a >= t1.id AND t3.a < t1.id + 1
                          AND t3.b = t2.val
                    ) sub ON true
                    WHERE t1.val > t2.val
                    ORDER BY t1.id
                    """)
                    .withPlan("""
                            Encode sort
                              keys: [id]
                                VirtualRecord
                                  functions: [t1.id,t2.val,coalesce(sub.cnt,0L)]
                                    Hash Left Outer Join Light
                                      condition: sub.__qdb_outer_ref__0_id=t1.id and sub.__qdb_outer_ref__0_val1=t2.val
                                        Filter filter: t2.val<t1.val
                                            Hash Join Light
                                              condition: t2.t1_id=t1.id
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t2
                                        Hash
                                            SelectedRecord
                                                GroupBy vectorized: false
                                                  keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_val1]
                                                  values: [count(*)]
                                                    Filter filter: (a>=__qdb_outer_ref__0.__qdb_outer_ref__0_id and a<__qdb_outer_ref__0.__qdb_outer_ref__0_id+1)
                                                        Hash Join Light
                                                          condition: __qdb_outer_ref__0_val1=b
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: t3
                                                            Hash
                                                                GroupBy vectorized: false
                                                                  keys: [__qdb_outer_ref__0_id,__qdb_outer_ref__0_val1]
                                                                    Filter filter: t2.val<t1.val
                                                                        Hash Join Light
                                                                          condition: t2.t1_id=t1.id
                                                                            PageFrame
                                                                                Row forward scan
                                                                                Frame forward scan on: t1
                                                                            Hash
                                                                                PageFrame
                                                                                    Row forward scan
                                                                                    Frame forward scan on: t2
                            """)
                    .returns("""
                            id\tt2_val\tcnt
                            1\t5\t1
                            3\t15\t1
                            """);
        });
    }

    // T99: BETWEEN with outer refs — common time-range lateral pattern
    @Test
    public void testT99BetweenWithOuterRefs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE windows (id INT, start_ts TIMESTAMP, end_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE events (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO windows VALUES
                    (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T01:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T02:00:00.000000Z', '2024-01-01T03:00:00.000000Z', '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO events VALUES
                    (10, '2024-01-01T00:30:00.000000Z'),
                    (20, '2024-01-01T00:45:00.000000Z'),
                    (30, '2024-01-01T01:30:00.000000Z'),
                    (40, '2024-01-01T02:30:00.000000Z')
                    """);

            assertQuery("""
                    SELECT w.id, sub.val
                    FROM windows w
                    JOIN LATERAL (
                        SELECT val FROM events
                        WHERE ts >= w.start_ts AND ts < w.end_ts
                    ) sub
                    ORDER BY w.id, sub.val
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tval
                            1\t10
                            1\t20
                            2\t40
                            """);
        });
    }

    // T99: correlated ON on join branch (ji > 0, INNER JOIN)
    // The join branch (t3) has correlated ON: t3.order_id = o.id
    // LateralBinder moves it to t3's WHERE
    @Test
    public void testT99CorrelatedOnJoinBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);

            // Main chain (trades): correlated WHERE order_id = o.id
            // Join branch (adjustments): correlated ON order_id = o.id
            // Both branches get independent __qdb_outer_ref__ clones
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        JOIN adjustments a ON a.order_id = o.id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            1\t20.0\t1.5
                            2\t30.0\t2.0
                            """);
        });
    }

    // T99b: LEFT JOIN branch with correlated ON inside lateral
    // The LEFT JOIN semantics must be preserved: unmatched trades rows should
    // produce NULL for the adjustment columns
    @Test
    public void testT99bLeftJoinBranchCorrelatedOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            // Only order 1 has an adjustment
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z')
                    """);

            // LEFT JOIN: order 2 trades should still appear with NULL adj
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj
                        FROM trades t
                        LEFT JOIN adjustments a ON a.order_id = o.id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id, sub.qty
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj
                            1\t10.0\t1.5
                            1\t20.0\t1.5
                            2\t30.0\tnull
                            """);
        });
    }

    // T99c: multiple correlated join branches inside lateral
    // Both join branches (adjustments and discounts) have correlated ON criteria
    @Test
    public void testT99cMultipleCorrelatedJoinBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE adjustments (order_id INT, adj DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE discounts (order_id INT, disc DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            createOrders("""
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T01:00:00.000000Z')
                    """);
            createTrades("""
                    (1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 30.0, '2024-01-01T01:10:00.000000Z')
                    """);
            execute("""
                    INSERT INTO adjustments VALUES
                    (1, 1.5, '2024-01-01T00:00:00.000000Z'),
                    (2, 2.0, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO discounts VALUES
                    (1, 0.9, '2024-01-01T00:00:00.000000Z'),
                    (2, 0.8, '2024-01-01T01:00:00.000000Z')
                    """);

            // Three branches: trades (WHERE), adjustments (ON), discounts (ON)
            // Each correlated branch gets its own cloned __qdb_outer_ref__
            assertQuery("""
                    SELECT o.id, sub.qty, sub.adj, sub.disc
                    FROM orders o
                    JOIN LATERAL (
                        SELECT t.qty, a.adj, d.disc
                        FROM trades t
                        JOIN adjustments a ON a.order_id = o.id
                        JOIN discounts d ON d.order_id = o.id
                        WHERE t.order_id = o.id
                    ) sub
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tqty\tadj\tdisc
                            1\t10.0\t1.5\t0.9
                            2\t30.0\t2.0\t0.8
                            """);
        });
    }

    @Test
    public void testWindowBodySelectsOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, y INT)");
            execute("INSERT INTO o VALUES (1, 'a', 100), (2, 'b', 200), (3, 'c', 300)");
            execute("CREATE TABLE t (sym SYMBOL, v INT)");
            execute("INSERT INTO t VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)");

            final String expected = """
                    id\tv\ty\trn
                    1\t2\t100\t1
                    1\t1\t100\t2
                    2\t4\t200\t1
                    2\t3\t200\t2
                    """;
            final String expectedPlain = """
                    id\tv\ty
                    1\t2\t100
                    1\t1\t100
                    2\t4\t200
                    2\t3\t200
                    """;
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedPlain);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, o.y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, o.y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedPlain);
            assertQuery("SELECT o.id, l.* FROM o CROSS JOIN LATERAL (SELECT v, y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym ORDER BY y, v) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT v, y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ty\trn
                            1\t2\t100\t1
                            1\t1\t100\t2
                            2\t4\t200\t1
                            2\t3\t200\t2
                            3\tnull\tnull\tnull
                            """);
            assertQuery("SELECT o.id, l.* FROM o LEFT JOIN LATERAL (SELECT v, y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ty
                            1\t2\t100
                            1\t1\t100
                            2\t4\t200
                            2\t3\t200
                            3\tnull\tnull
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y AS oy, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns("""
                            id\tv\toy\trn
                            1\t2\t100\t1
                            1\t1\t100\t2
                            2\t4\t200\t1
                            2\t3\t200\t2
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y AS oy FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\toy
                            1\t2\t100
                            1\t1\t100
                            2\t4\t200
                            2\t3\t200
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, v + y vy, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns("""
                            id\tv\tvy\trn
                            1\t2\t102\t1
                            1\t1\t101\t2
                            2\t4\t204\t1
                            2\t3\t203\t2
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, v + y vy FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .returns("""
                            id\tv\tvy
                            1\t2\t102
                            1\t1\t101
                            2\t4\t204
                            2\t3\t203
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y + 1 AS y, row_number() OVER (ORDER BY v DESC) rn FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.rn")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ty\trn
                            1\t2\t101\t1
                            1\t1\t101\t2
                            2\t4\t201\t1
                            2\t3\t201\t2
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, y + 1 AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v DESC")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ty
                            1\t2\t101
                            1\t1\t101
                            2\t4\t201
                            2\t3\t201
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, sum(y) OVER () AS y FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.v")
                    .noLeakCheck()
                    .returns("""
                            id\tv\ty
                            1\t1\t200.0
                            1\t2\t200.0
                            2\t3\t400.0
                            2\t4\t400.0
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v * 2 AS y, sum(y) OVER () s FROM t WHERE t.sym = o.sym) l ORDER BY o.id, l.y")
                    .noLeakCheck()
                    .returns("""
                            id\ty\ts
                            1\t2\t6.0
                            1\t4\t6.0
                            2\t6\t14.0
                            2\t8\t14.0
                            """);
            assertQuery("SELECT o.id, l.* FROM o, LATERAL (SELECT v, id AS y, y AS id, row_number() OVER (ORDER BY v) rn FROM t WHERE t.sym = o.sym) l")
                    .fails(44, "Invalid column: id");
        });
    }

    @Test
    public void testWindowFunctionOverMappedKeyMatchesPartitionedWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t (k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-01T00:01:00.000000Z'),
                    (1, '2024-01-01T00:02:00.000000Z'),
                    (3, '2024-01-01T00:03:00.000000Z'),
                    (4, '2024-01-01T00:04:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t VALUES
                    (1, NULL, '2024-01-01T00:00:00.000000Z'),
                    (2, 5, '2024-01-01T00:30:00.000000Z'),
                    (1, 10, '2024-01-01T01:00:00.000000Z'),
                    (5, 50, '2024-01-01T01:15:00.000000Z'),
                    (1, NULL, '2024-01-01T01:30:00.000000Z'),
                    (2, NULL, '2024-01-01T02:00:00.000000Z'),
                    (1, 30, '2024-01-01T02:30:00.000000Z'),
                    (3, NULL, '2024-01-01T03:00:00.000000Z'),
                    (1, 40, '2024-01-01T04:00:00.000000Z'),
                    (2, 7, '2024-01-01T04:30:00.000000Z'),
                    (5, 55, '2024-01-01T05:00:00.000000Z')
                    """);
            final String[] frameFunctions = {
                    "first_value(v)", "first_value(v) IGNORE NULLS", "last_value(v)", "last_value(v) IGNORE NULLS",
                    "nth_value(v, 2)", "sum(v)", "avg(v)", "count(v)", "count(*)", "min(v)", "max(v)"
            };
            final String[] windows = {
                    "",
                    "ORDER BY ts",
                    "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    "ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
                    "ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    "ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW"
            };
            final String[] orderedFunctions = {
                    "row_number()", "rank()", "dense_rank()", "percent_rank()", "cume_dist()", "ntile(2)",
                    "lag(v)", "lead(v)", "lag(v) IGNORE NULLS", "lead(v) IGNORE NULLS"
            };
            final ObjList<String> calls = new ObjList<>();
            for (String function : frameFunctions) {
                for (String window : windows) {
                    calls.add(function + " OVER (" + window + ")");
                }
            }
            for (String function : orderedFunctions) {
                calls.add(function + " OVER (ORDER BY ts)");
            }
            for (int i = 0, n = calls.size(); i < n; i++) {
                final String call = calls.getQuick(i);
                assertSqlCursors(
                        "SELECT o.k, o.ts, x.ts lts, x.fv FROM o JOIN (SELECT k, ts, "
                                + call.replace("OVER (", "OVER (PARTITION BY k ") + " fv FROM t) x ON x.k = o.k ORDER BY o.k, o.ts, lts",
                        "SELECT o.k, o.ts, l.ts lts, l.fv FROM o, LATERAL (SELECT ts, " + call
                                + " fv FROM t WHERE t.k = o.k) l ORDER BY o.k, o.ts, lts"
                );
            }
        });
    }

    private static void assertRandomLateralRows(String sql, RandomLateralRowCheck check) throws Exception {
        int kept = 0;
        int rows = 0;
        final boolean[] isSeen = new boolean[51];
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                rows++;
                final int id = record.getInt(0);
                Assert.assertFalse(sql, isSeen[id]);
                isSeen[id] = true;
                kept += check.isKept(id, record.getInt(1), record.getLong(2), record.getLong(3)) ? 1 : 0;
            }
        }
        Assert.assertEquals(sql, 50, rows);
        Assert.assertTrue(sql, kept > 0 && kept < rows);
    }

    /**
     * Runs the body, which reads the outer key as {@code t1.k} and projects {@code v}, once per outer key of
     * {@link #createLimitOracleTables} with the key in place of {@code t1.k}.
     */
    private static String lateralBodyOracle(String body) {
        final String[] keys = {"1", "2", "3", "NULL::INT", "4"};
        final StringBuilder oracle = new StringBuilder("SELECT * FROM (");
        for (int i = 0; i < keys.length; i++) {
            if (i > 0) {
                oracle.append(" UNION ALL ");
            }
            oracle.append("SELECT ").append(keys[i]).append(" k, v FROM (").append(body.replace("t1.k", keys[i])).append(')');
        }
        return oracle.append(") ORDER BY k, v").toString();
    }

    private static String lateralBodyQuery(String body) {
        return "SELECT t1.k, l.v FROM t1 JOIN LATERAL (" + body + ") l ON true ORDER BY t1.k, l.v";
    }

    private static BindVarTuple limitBounds(String description, String expected, long lo, long hi) {
        return BindVarTuple.ok(description, expected, bindVariableService -> {
            bindVariableService.setLong("lo", lo);
            bindVariableService.setLong("hi", hi);
        });
    }

    /**
     * The trimmed line of the plan that holds {@code part}.
     */
    private static String planLineOf(String plan, String part) {
        final int index = plan.indexOf(part);
        Assert.assertTrue(plan, index > -1);
        return plan.substring(plan.lastIndexOf('\n', index) + 1, plan.indexOf('\n', index)).trim();
    }

    private void assertLateralBodyMatchesOracle(String body, ObjList<BindVarTuple> cases) throws Exception {
        assertQuery(lateralBodyQuery(body)).noLeakCheck().assertBinds(cases);
        assertQuery(lateralBodyOracle(body)).noLeakCheck().sizeMayVary().assertBinds(cases);
    }

    private void assertLateralBodyMatchesOracle(String body, String expected) throws Exception {
        assertQuery(lateralBodyQuery(body)).noLeakCheck().returns(expected);
        assertQuery(lateralBodyOracle(body)).noLeakCheck().sizeMayVary().returns(expected);
    }

    private void assertLateralLimitMatchesOracle(String limit, String expected) throws Exception {
        assertLateralBodyMatchesOracle("SELECT v FROM t2 WHERE t2.k = t1.k " + limit, expected);
    }

    private void assertLateralScalarBodyMatchesOracle(String body, String expected) throws Exception {
        assertQuery(lateralBodyQuery(body)).noLeakCheck().sizeMayVary().returns(expected);
        assertQuery(lateralBodyOracle(body)).noLeakCheck().sizeMayVary().returns(expected);
    }

    private void assertPlainScalarAggregateRuntimeLimit(
            CharSequence sql,
            String expectedAtOne,
            String expectedAtZero
    ) throws Exception {
        execute("CREATE TABLE t1 (k INT)");
        execute("INSERT INTO t1 VALUES (1), (2)");
        execute("CREATE TABLE t2 (k INT, v INT)");
        execute("INSERT INTO t2 VALUES (1, 10), (1, 20), (2, 30)");

        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "limit keeps the plain aggregate row",
                expectedAtOne,
                bindVariableService -> bindVariableService.setLong("lim", 1)
        ));
        cases.add(BindVarTuple.ok(
                "limit drops the plain aggregate row",
                expectedAtZero,
                bindVariableService -> bindVariableService.setLong("lim", 0)
        ));
        cases.add(BindVarTuple.ok(
                "limit keeps the plain aggregate row again",
                expectedAtOne,
                bindVariableService -> bindVariableService.setLong("lim", 1)
        ));

        assertQuery(sql)
                .noLeakCheck()
                .assertBinds(cases);
    }

    private void createCountSetOperationTables() throws Exception {
        execute("CREATE TABLE o (id INT, k INT)");
        execute("INSERT INTO o VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)");
        execute("CREATE TABLE a (x INT, v INT)");
        execute("INSERT INTO a VALUES (10, 1), (10, NULL), (20, 5), (30, NULL)");
        execute("CREATE TABLE b (y INT, w INT)");
        execute("INSERT INTO b VALUES (1, 7), (3, 8), (3, 9), (4, 3), (20, 6)");
    }

    private void createLimitOracleTables() throws Exception {
        createT1("(1), (2), (3), (NULL), (4)");
        execute("CREATE TABLE t2 (k INT, v INT)");
        execute("""
                INSERT INTO t2 VALUES
                (1, 10), (1, 13), (1, 11), (1, 12), (2, 21), (2, 20), (3, 30), (NULL, 7), (NULL, 8)
                """);
    }

    private void createOrders(String rows) throws Exception {
        execute("CREATE TABLE orders (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO orders VALUES " + rows);
    }

    private void createOrdersAndTrades() throws Exception {
        execute("CREATE TABLE orders (id INT, customer STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                (1, 'Alice', '2024-01-01T00:00:00.000000Z'),
                (2, 'Bob', '2024-01-01T01:00:00.000000Z'),
                (3, 'Charlie', '2024-01-01T02:00:00.000000Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                (1, 1, 10.0, 100.0, '2024-01-01T00:30:00.000000Z'),
                (2, 1, 20.0, 200.0, '2024-01-01T00:45:00.000000Z'),
                (3, 2, 30.0, 300.0, '2024-01-01T01:30:00.000000Z'),
                (4, 3, 40.0, 400.0, '2024-01-01T02:30:00.000000Z'),
                (5, 3, 50.0, 500.0, '2024-01-01T02:45:00.000000Z')
                """);
    }

    private void createSetOperationTables() throws Exception {
        execute("CREATE TABLE o (id INT, k INT)");
        execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3), (4, NULL)");
        execute("CREATE TABLE ol (id INT, k LONG)");
        execute("INSERT INTO ol VALUES (1, 1), (2, 2), (3, 3), (4, NULL)");
        execute("CREATE TABLE a (s SYMBOL, x INT)");
        execute("INSERT INTO a VALUES ('p', 1), ('p', 1), ('q', 2), ('r', 3), ('p', 3), ('q', 3)");
        execute("CREATE TABLE b (s SYMBOL, y INT)");
        execute("INSERT INTO b VALUES ('p', 1), ('q', 3), ('p', 3), ('r', 2)");
        execute("CREATE TABLE c (s SYMBOL, z LONG)");
        execute("INSERT INTO c VALUES ('p', 2), ('r', 1), ('q', 3)");
    }

    private void createT0(String rows) throws Exception {
        execute("CREATE TABLE t0 (a INT)");
        execute("INSERT INTO t0 VALUES " + rows);
    }

    private void createT1(String rows) throws Exception {
        execute("CREATE TABLE t1 (k INT)");
        execute("INSERT INTO t1 VALUES " + rows);
    }

    private void createT2(String rows) throws Exception {
        execute("CREATE TABLE t2 (x INT)");
        execute("INSERT INTO t2 VALUES " + rows);
    }

    // 30m buckets per order: 1 -> 00:00 10, 00:30 20, 01:00 35, 01:30 40, 02:00 50;
    // 2 -> 01:00 100, 01:30 200, 02:00 300, 02:30 400; 3 -> no trades
    private void createT28fBucketTables() throws Exception {
        execute("CREATE TABLE orders (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE trades (id INT, order_id INT, side SYMBOL, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                (1, '2024-01-01T00:00:00.000000Z'),
                (2, '2024-01-01T01:00:00.000000Z'),
                (3, '2024-01-01T02:00:00.000000Z')
                """);
        execute("""
                INSERT INTO trades VALUES
                (1, 1, 'buy', 10.0, '2024-01-01T00:10:00.000000Z'),
                (2, 1, 'sell', 20.0, '2024-01-01T00:40:00.000000Z'),
                (3, 1, 'buy', 30.0, '2024-01-01T01:10:00.000000Z'),
                (4, 1, 'sell', 5.0, '2024-01-01T01:20:00.000000Z'),
                (5, 1, 'buy', 40.0, '2024-01-01T01:50:00.000000Z'),
                (6, 1, 'sell', 50.0, '2024-01-01T02:20:00.000000Z'),
                (7, 2, 'buy', 100.0, '2024-01-01T01:05:00.000000Z'),
                (8, 2, 'sell', 200.0, '2024-01-01T01:35:00.000000Z'),
                (9, 2, 'buy', 300.0, '2024-01-01T02:05:00.000000Z'),
                (10, 2, 'sell', 400.0, '2024-01-01T02:35:00.000000Z')
                """);
    }

    private void createT3(String rows) throws Exception {
        execute("CREATE TABLE t3 (k INT)");
        execute("INSERT INTO t3 VALUES " + rows);
    }

    private void createTrades(String rows) throws Exception {
        execute("CREATE TABLE trades (order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO trades VALUES " + rows);
    }

    @FunctionalInterface
    private interface RandomLateralRowCheck {
        boolean isKept(int id, int k, long first, long second);
    }
}
