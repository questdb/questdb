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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * The optimiser plans a RIGHT or FULL join of a LATERAL body whose ON clause reads the outer row as an
 * INNER join when a WHERE conjunct, or an ON conjunct of a later INNER join, drops every row that the
 * join NULL-extends. The INNER join reads each side once, where the outer join reads the side that it
 * keeps once per outer key. The tests check the plan of each rule that reduces a join and of each shape
 * that keeps it, and the rows of each query.
 * <p>
 * Per outer row, the RIGHT join of trades and refunds on t.x = r.k AND r.k = o.k returns refund 100
 * with trade 10 for o.k = 1 and refund 101 with trade 11 for o.k = 2, and NULL-extends the other
 * refunds. The NULL o.k of order 3 matches no refund, so the join NULL-extends all three there. Trade
 * 10 holds 5 in c and s, and trade 11 holds -3; a NULL-extended row holds NULL in c, and 0 in the SHORT
 * column s, which has no NULL.
 */
public class LateralJoinOuterJoinReductionTest extends AbstractCairoTest {
    // the rows of the body as written, per outer row
    private static final String ALL_ROWS = """
            id\ttid\trid
            1\tnull\t101
            1\tnull\t102
            1\t10\t100
            2\tnull\t100
            2\tnull\t102
            2\t11\t101
            3\tnull\t100
            3\tnull\t101
            3\tnull\t102
            """;
    private static final String BODY = "trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o.k";
    private static final String BOTH_TRADES = """
            id\ttid\trid
            1\t10\t100
            2\t11\t101
            """;
    private static final String NO_ROWS = "id\ttid\trid\n";
    // the rows that the RIGHT join NULL-extends, per outer row
    private static final String NULL_EXTENDED_ROWS = """
            id\ttid\trid
            1\tnull\t101
            1\tnull\t102
            2\tnull\t100
            2\tnull\t102
            3\tnull\t100
            3\tnull\t101
            3\tnull\t102
            """;
    private static final String[] BATCH_OUTER_JOINS = {"Hash Right Join", "Hash Full Join", "Nested Loop Right Join", "Nested Loop Full Join"};
    private static final String[] OUTER_JOINS = {"Right Outer Join", "Full Outer Join", "Nested Loop Right Join", "Nested Loop Full Join"};
    private static final String TRADE_10 = """
            id\ttid\trid
            1\t10\t100
            """;
    private static final String TRADE_11 = """
            id\ttid\trid
            2\t11\t101
            """;

    // Strict inequalities that widen CHAR to numeric (or widen an unmatched other-side column through a
    // throwing conversion) fail with ImplicitCastException on NULL-extended rows and must not reduce
    // RIGHT or FULL joins to INNER joins. Valid CHAR-vs-CHAR inequalities still reduce.
    @Test
    public void testCharNumericWideningAndThrowingCrossTableInequality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, ch CHAR, s VARCHAR)");
            execute("INSERT INTO o VALUES (1, 'x', 'abc')");
            execute("CREATE TABLE a (id INT, k INT, ch CHAR, s VARCHAR)");
            execute("INSERT INTO a VALUES (1, 1, '1', '1')");
            execute("CREATE TABLE b (id INT, ch CHAR, s VARCHAR)");
            execute("INSERT INTO b VALUES (1, '1', '10'), (2, 'x', 'abc')");

            final String[] throwingQueries = {
                    "SELECT o.k, j.aid, j.ch, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.ch, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.ch < 9"
                            + ") j",
                    "SELECT o.k, j.aid, j.ch, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.ch, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE coalesce(a.ch, a.ch) < 9"
                            + ") j",
                    "SELECT o.k, j.aid, j.s, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.s, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.s::char < 9"
                            + ") j",
                    "SELECT o.k, j.aid, j.ch, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.ch, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < a.ch"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < b.ch"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < coalesce(b.ch, b.ch)"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < b.s::char"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < b.s"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < o.ch"
                            + ") j",
                    "SELECT o.k, j.aid, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.id < o.s"
                            + ") j",
                    "SELECT o.k, j.aid, j.ch, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.ch, b.id bid FROM a FULL JOIN b ON a.id = b.id AND a.k = o.k WHERE a.ch < 9 AND b.ch < 9"
                            + ") j"
            };
            for (String sql : throwingQueries) {
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException for: " + sql);
                } catch (ImplicitCastException expected) {
                    // expected on NULL-extended row
                }
            }

            // Valid CHAR-vs-CHAR inequality still reduces LATERAL RIGHT JOIN to INNER JOIN
            assertQuery(
                    "SELECT o.k, j.aid, j.ch, j.bid FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.id aid, a.ch, b.id bid FROM a RIGHT JOIN b ON a.id = b.id AND a.k = o.k WHERE a.ch < '9'"
                            + ") j"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            k\taid\tch\tbid
                            1\t1\t1\t1
                            """);
        });
    }

    // A column that trades does not have proves nothing, and the body fails on it as written.
    @Test
    public void testFailsOnUnknownColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(lateral(BODY + " WHERE t.nosuch > o.k"))
                    .noLeakCheck()
                    .failsWith("Invalid column: t.nosuch");
        });
    }

    // A FULL join keeps the trades that match no refund too, with r NULL, so WHERE on t alone leaves
    // it the rows of a LEFT join, and WHERE on r alone those of a RIGHT join, which filters refunds as it
    // reads them.
    @Test
    public void testKeepsFullJoinRejectedOnOneSide() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(lateral("trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE t.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Cross Join", "Hash Left Outer Join")
                    .withBatchPlanContaining("Cross Join", "Hash Left Join")
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            1\t11\tnull
                            2\t10\tnull
                            2\t11\t101
                            3\t10\tnull
                            3\t11\tnull
                            """);
            assertQuery(lateral("trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE r.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join", "filter: 0<id")
                    .withBatchPlanContaining("Hash Right Join", "filter: r.id > 0")
                    .returns(ALL_ROWS);
        });
    }

    // A RIGHT join before a nested LATERAL join, whose body reads it, reduces to Hash Join Light, and the
    // layer then reads the outer row only through its join key.
    @Test
    public void testReducesRightJoinBeforeNestedLateralJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT o.id, l.tid, l.rid, l.mv FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, z.mv FROM "
                    + BODY + " JOIN LATERAL (SELECT max(v) mv FROM xs WHERE xs.k = r.k) z WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "Hash Join Light")
                    .withPlanNotContaining("Cross Join", "Right")
                    .withBatchPlanContaining("Hash Left Join", "Hash Join")
                    .withBatchPlanNotContaining("Cross Join", "Right")
                    .returns("""
                            id\ttid\trid\tmv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
        });
    }

    // A RIGHT join ahead of the first ON clause that reads the outer row runs once for all outer rows
    // (no decorrelated Cross Join), and reduces to Hash Join Light.
    @Test
    public void testKeepsRightJoinBeforeTheOuterRowIsRead() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM "
                    + "trades t RIGHT JOIN refunds r ON t.x = r.k JOIN xs x ON x.k = r.k AND x.k = o.k WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Join Light\n")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Cross Join", "Hash Right Join", "Hash Full Join")
                    .returns("""
                            id\ttid\trid\tv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
        });
    }

    // A FROM sub-query or a joined sub-query that reads the outer row joins the distinct outer values before
    // the RIGHT join, the decorrelated Cross Join; a LEFT join whose ON clause reads it does not, and the
    // RIGHT join reduces to Hash Join Light.
    @Test
    public void testKeepsRightJoinNextToCorrelatedSubQueryOrLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(lateral("(SELECT * FROM trades WHERE x >= o.k) t JOIN xs x ON x.k = t.x RIGHT JOIN refunds r ON x.k = r.k AND r.k = o.k WHERE x.v > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Cross Join")
                    .withBatchPlanContaining("Cross Join")
                    .returns(BOTH_TRADES);
            assertQuery(lateral("trades t RIGHT JOIN (SELECT * FROM refunds WHERE k <= o.k) r ON t.x = r.k AND r.k = o.k WHERE t.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("condition: __qdb_outer_ref__0_k=k")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("condition: k = __qdb_outer_ref__0.__qdb_outer_ref__0_k")
                    .withBatchPlanNotContaining("Cross Join")
                    .returns(BOTH_TRADES);
            assertQuery("SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM "
                    + BODY + " LEFT JOIN xs x ON x.k = r.k AND x.k = o.k WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "Hash Join Light")
                    .withPlanNotContaining("Cross Join", "Right")
                    .withBatchPlanContaining("Hash Left Join", "Hash Join")
                    .withBatchPlanNotContaining("Cross Join", "Right")
                    .returns("""
                            id\ttid\trid\tv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
        });
    }

    // A layer that does not read the outer row runs once for all outer rows (no decorrelated Cross Join),
    // and its RIGHT join reduces to Hash Join Light.
    @Test
    public void testKeepsRightJoinOfLayerThatDoesNotReadTheOuterRow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(lateral("(SELECT t.id, r.id rid, r.k rk FROM trades t RIGHT JOIN refunds r ON t.x = r.k WHERE t.id > 0) t "
                    + "JOIN refunds r ON r.id = t.rid WHERE t.rk = o.k"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Cross Join", "Hash Right Join", "Hash Full Join")
                    .returns(BOTH_TRADES);
        });
    }

    // Each conjunct keeps rows that the RIGHT join NULL-extends, for some outer row or some value, so the
    // join stays: IS NULL and != hold on NULL; coalesce() turns NULL into a value; s holds 0, not NULL; an
    // OR, and a conjunct on refunds, which the join keeps whole, keep the rows; = <= and >= hold when the
    // NULL o.k of order 3 meets the NULL t.id. An unqualified s > 0 reduces it, as 0 > 0 is false.
    @Test
    public void testKeepsRightJoinOnConjunctThatMayKeepNullExtendedRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String order3NullExtended = """
                    id\ttid\trid
                    3\tnull\t100
                    3\tnull\t101
                    3\tnull\t102
                    """;
            final String[][] cases = {
                    {"t.id IS NULL", NULL_EXTENDED_ROWS},
                    // NOT holds where the comparison of a NULL operand does not
                    {"NOT (t.id > 0)", NULL_EXTENDED_ROWS},
                    {"t.id != 10", """
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            2\tnull\t100
                            2\tnull\t102
                            2\t11\t101
                            3\tnull\t100
                            3\tnull\t101
                            3\tnull\t102
                            """},
                    {"coalesce(t.id, 10) > 5", ALL_ROWS},
                    {"t.s > -5", ALL_ROWS},
                    {"t.id > 0 OR r.id > 0", ALL_ROWS},
                    {"r.id > 0", ALL_ROWS},
                    {"t.id = o.k", order3NullExtended},
                    // the SHORT column s holds 0 in a NULL-extended row
                    {"t.s = 0 OR t.id = 10", """
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            2\tnull\t100
                            2\tnull\t102
                            3\tnull\t100
                            3\tnull\t101
                            3\tnull\t102
                            """},
                    {"coalesce(t.id, t.c, 0) >= 0", ALL_ROWS},
                    {"t.id <= o.k", order3NullExtended},
                    {"t.id >= o.k", """
                            id\ttid\trid
                            1\t10\t100
                            2\t11\t101
                            3\tnull\t100
                            3\tnull\t101
                            3\tnull\t102
                            """},
            };
            for (String[] c : cases) {
                assertQuery(lateral(BODY + " WHERE " + c[0]))
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Hash Right Outer Join")
                        .withBatchPlanContaining("Hash Right Join")
                        .returns(c[1]);
            }
            // the INNER join keys the body by r.k = o.k, so the lateral join keys the outer rows by r.k
            assertQuery(lateral(BODY + " WHERE s > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("condition: l.__qdb_outer_ref__0_k=o.k", "Hash Join Light", "filter: 0<s")
                    .withPlanNotContaining("Cross Join", "Hash Right Outer Join")
                    .withBatchPlanContaining("condition: o.k = l.__qdb_outer_ref__0_k", "Hash Join", "filter: t.s > 0")
                    .withBatchPlanNotContaining("Cross Join", "Hash Right Join")
                    .returns(TRADE_10);
        });
    }

    // A body that reads the designated timestamp of its rows. A window function, in the body, in a joined
    // sub-query or in a branch of UNION ALL, and LATEST ON in a joined sub-query return the rows of the
    // body. The reduced join keys the body by r.k = o.k, so the window function partitions its rows by
    // that key, LATEST ON reads refunds once, and no branch cross joins the outer keys. The output of a RIGHT join designates no timestamp,
    // reduced or not, so twap(), an ASOF join after the RIGHT join and SAMPLE BY ... ALIGN TO FIRST
    // OBSERVATION, which the optimiser does not rewrite into GROUP BY, fail as the body does on its own,
    // where the INNER join to xs samples the timestamp of trades. sparkline() reads the order of the rows
    // alone, which the reduced join keeps as the INNER join does.
    @Test
    public void testReadsTheTimestampOfReducedRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT o.id, l.tid, l.rid, l.rn FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, row_number() OVER () rn FROM "
                    + BODY + " WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("row_number() over (partition by [__qdb_outer_ref__0_k])", "condition: l.__qdb_outer_ref__0_k=o.k")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("functions: [row_number() AS rn]", "partition by: [__qdb_outer_ref__0_k]", "condition: o.k = l.__qdb_outer_ref__0_k")
                    .withBatchPlanNotContaining("Cross Join")
                    .returns("""
                            id\ttid\trid\trn
                            1\t10\t100\t1
                            2\t11\t101\t1
                            """);
            assertQuery(lateral("trades t RIGHT JOIN (SELECT id, k, row_number() OVER () rn FROM refunds) r ON t.x = r.k AND r.k = o.k WHERE t.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("condition: l.__qdb_outer_ref__0_k=o.k", "condition: r.k=t.x")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("condition: o.k = l.__qdb_outer_ref__0_k", "condition: t.x = r.k")
                    .withBatchPlanNotContaining("Cross Join")
                    .returns(BOTH_TRADES);
            assertQuery(lateral("trades t RIGHT JOIN (SELECT * FROM refunds LATEST ON ts PARTITION BY k) r ON t.x = r.k AND r.k = o.k WHERE t.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestByAllFiltered", "condition: l.__qdb_outer_ref__0_k=o.k")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("Latest By", "condition: o.k = l.__qdb_outer_ref__0_k")
                    .withBatchPlanNotContaining("Cross Join")
                    .returns(BOTH_TRADES);
            assertQuery(lateral(BODY + " WHERE t.id > 0 UNION ALL SELECT k, (row_number() OVER ())::INT FROM xs WHERE k = o.k"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Union All", "row_number() over (partition by [__qdb_outer_ref__0_1.__qdb_outer_ref__0_k])")
                    .withPlanNotContaining("Cross Join")
                    .withBatchPlanContaining("Union All", "partition by: [__qdb_outer_ref__0_1.__qdb_outer_ref__0_k]")
                    .withBatchPlanNotContaining("Cross Join")
                    .returns("""
                            id\ttid\trid
                            1\t1\t1
                            1\t10\t100
                            2\t2\t1
                            2\t11\t101
                            """);
            assertException(
                    "SELECT o.id, l.tw FROM orders o JOIN LATERAL (SELECT twap(t.id::double, t.ts) tw FROM " + BODY + " WHERE t.id > 0) l",
                    53,
                    "twap() requires the table's designated timestamp as the second argument"
            );
            // twap() inside an expression, as the left or right operand or as an argument of a function
            // of three arguments
            assertException(
                    "SELECT o.id, l.tw FROM orders o JOIN LATERAL (SELECT twap(t.id::double, t.ts) + 1 tw FROM " + BODY + " WHERE t.id > 0) l",
                    53,
                    "twap() requires the table's designated timestamp as the second argument"
            );
            assertException(
                    "SELECT o.id, l.tw FROM orders o JOIN LATERAL (SELECT 1 + twap(t.id::double, t.ts) tw FROM " + BODY + " WHERE t.id > 0) l",
                    57,
                    "twap() requires the table's designated timestamp as the second argument"
            );
            assertException(
                    "SELECT o.id, l.tw FROM orders o JOIN LATERAL (SELECT coalesce(twap(t.id::double, t.ts), 0.0, 1.0) tw FROM " + BODY + " WHERE t.id > 0) l",
                    62,
                    "twap() requires the table's designated timestamp as the second argument"
            );
            for (String join : new String[]{"RIGHT", "INNER"}) {
                assertQuery("SELECT o.id, l.sp FROM orders o JOIN LATERAL (SELECT sparkline(t.id::double) sp FROM trades t "
                        + join + " JOIN refunds r ON t.x < r.k + 5 AND r.k = o.k WHERE t.id > 0) l ORDER BY 1")
                        .noLeakCheck()
                        .withPlanNotContaining(OUTER_JOINS)
                        .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                        .returns("""
                                id\tsp
                                1\t▁█
                                2\t▁█
                                3\t
                                """);
            }
            assertException(
                    lateral(BODY + " ASOF JOIN trades t2 WHERE t.id > 0"),
                    142,
                    "left side of time series join has no timestamp"
            );
            assertQuery("SELECT o.id, l.c FROM orders o JOIN LATERAL (SELECT count() c FROM trades t RIGHT JOIN xs x ON t.x = x.k AND x.k = o.k "
                    + "WHERE t.id > 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) l")
                    .noLeakCheck()
                    .failsWith("TIMESTAMP column is required but not provided");
            assertQuery("SELECT o.id, l.c FROM orders o JOIN LATERAL (SELECT count() c FROM trades t JOIN xs x ON t.x = x.k AND x.k = o.k "
                    + "WHERE t.id > 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) l ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            2\t1
                            """);
        });
    }

    // A FULL join reduces when conjuncts drop the rows that it NULL-extends on both sides, and two RIGHT
    // joins reduce together when WHERE drops the rows that each NULL-extends: t.id > 0 drops those of
    // the RIGHT join to xs too, whose master side holds trades, whether its ON clause reads the outer
    // key or not.
    @Test
    public void testReducesFullJoinAndTwoRightJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(lateral("trades t FULL JOIN refunds r ON t.x = r.k AND r.k = o.k WHERE t.id > 0 AND r.id > 0"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(BOTH_TRADES);
            assertQuery("SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM "
                    + BODY + " RIGHT JOIN xs x ON x.k = r.k WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid\tv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
            assertQuery("SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM "
                    + BODY + " RIGHT JOIN xs x ON x.k = r.k AND x.k = o.k WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid\tv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
        });
    }

    // The reduction applies to each context that holds the LATERAL join: a CTE, a view, a sub-query
    // with ORDER BY and LIMIT, a LEFT JOIN LATERAL, which keeps order 3 with NULL, UNION ALL and EXCEPT
    // of two LATERAL joins, and GROUP BY over the LATERAL rows.
    @Test
    public void testReducesRightJoinInEachContext() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String lateral = "SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid FROM " + BODY + " WHERE t.id > 0) l";
            assertQuery("WITH q AS (" + lateral + ") SELECT * FROM q ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(BOTH_TRADES);
            execute("CREATE VIEW v AS (" + lateral + ")");
            assertQuery("SELECT * FROM v ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(BOTH_TRADES);
            assertQuery("SELECT * FROM (" + lateral + ") ORDER BY 1 LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(TRADE_10);
            assertQuery("SELECT * FROM (" + lateral + ") ORDER BY 1 LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(TRADE_11);
            assertQuery("SELECT o.id, l.tid, l.rid FROM orders o LEFT JOIN LATERAL (SELECT t.id tid, r.id rid FROM " + BODY + " WHERE t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlanNotContaining("Right Outer Join", "Full Outer Join", "Nested Loop Right Join", "Nested Loop Full Join")
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\t11\t101
                            3\tnull\tnull
                            """);
            assertQuery("SELECT * FROM (" + lateral + " UNION ALL " + lateral + ") ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            1\t10\t100
                            2\t11\t101
                            2\t11\t101
                            """);
            assertQuery("SELECT * FROM (" + lateral + " EXCEPT SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid FROM "
                    + BODY + " WHERE t.id > 10) l) ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(TRADE_10);
            assertQuery("SELECT l.tid, count() c FROM (" + lateral + ") l GROUP BY l.tid ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            tid\tc
                            10\t1
                            11\t1
                            """);
        });
    }

    // The reduction applies to every layer of the body: below GROUP BY, which returns 0 for order 3,
    // below SAMPLE BY, which the optimiser rewrites into a GROUP BY over timestamp_floor() of the
    // timestamp of trades, in each branch of UNION ALL, and in the body of a
    // LATERAL join nested in the body.
    @Test
    public void testReducesRightJoinInEachLayerOfTheBody() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT o.id, l.c FROM orders o JOIN LATERAL (SELECT count() c FROM " + BODY + " WHERE t.id > 0 SAMPLE BY 1h) l ORDER BY 1")
                    .noLeakCheck()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\tc
                            1\t1
                            2\t1
                            """);
            assertQuery("SELECT o.id, l.c FROM orders o JOIN LATERAL (SELECT count(*) c FROM " + BODY + " WHERE t.id > 0) l ORDER BY 1")
                    .noLeakCheck()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\tc
                            1\t1
                            2\t1
                            3\t0
                            """);
            assertQuery(lateral(BODY + " WHERE t.id > 0 UNION ALL SELECT t.id, r.id FROM " + BODY + " WHERE t.id > 10"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\t11\t101
                            2\t11\t101
                            """);
            assertQuery("SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (SELECT l2.tid, l2.rid FROM orders o2 JOIN LATERAL "
                    + "(SELECT t.id tid, r.id rid FROM trades t RIGHT JOIN refunds r ON t.x = r.k AND r.k = o2.k WHERE t.id > 0) l2 "
                    + "WHERE o2.id = o.id) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(BOTH_TRADES);
        });
    }

    // The joins of WAL tables reduce as those of other tables do.
    @Test
    public void testReducesRightJoinOfWalTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE trades (id INT, x INT, c INT, s SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE refunds (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            insertRows();
            drainWalQueue();
            assertQuery(lateral(BODY + " WHERE t.id > o.k"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns(BOTH_TRADES);
        });
    }

    // A cached plan runs with every value of its bind variables. t.id > $1 is false on NULL whatever
    // the value, so the plan has no outer join, while t.id >= $1 holds on the NULL-extended rows for a
    // NULL value, as NULL >= NULL is true, so the RIGHT join keeps its plan.
    @Test
    public void testReducesRightJoinOnBindVariableComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String reducedSql = lateral(BODY + " WHERE t.id > $1");
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery(reducedSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .assertsPlanNotContaining(OUTER_JOINS);
            final ObjList<BindVarTuple> reducedCases = new ObjList<>();
            reducedCases.add(BindVarTuple.ok("zero", BOTH_TRADES, service -> service.setInt(0, 0)));
            reducedCases.add(BindVarTuple.ok("NULL", NO_ROWS, service -> service.setInt(0, Numbers.INT_NULL)));
            reducedCases.add(BindVarTuple.ok("ten", TRADE_11, service -> service.setInt(0, 10)));
            reducedCases.add(BindVarTuple.ok("zero again", BOTH_TRADES, service -> service.setInt(0, 0)));
            assertQuery(reducedSql).noLeakCheck().expectSize().assertBinds(reducedCases);

            final String keptSql = lateral(BODY + " WHERE t.id >= $1");
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery(keptSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join")
                    .assertsPlanContaining("Hash Right Outer Join");
            final ObjList<BindVarTuple> keptCases = new ObjList<>();
            keptCases.add(BindVarTuple.ok("NULL", NULL_EXTENDED_ROWS, service -> service.setInt(0, Numbers.INT_NULL)));
            keptCases.add(BindVarTuple.ok("ten", BOTH_TRADES, service -> service.setInt(0, 10)));
            keptCases.add(BindVarTuple.ok("NULL again", NULL_EXTENDED_ROWS, service -> service.setInt(0, Numbers.INT_NULL)));
            assertQuery(keptSql).noLeakCheck().expectSize().assertBinds(keptCases);

            // t.id + t.c is NULL in a NULL-extended row, and > is false for it whatever $1 holds
            final String sumSql = lateral(BODY + " WHERE t.id + t.c > $1");
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery(sumSql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .assertsPlanNotContaining(OUTER_JOINS);
            final ObjList<BindVarTuple> sumCases = new ObjList<>();
            sumCases.add(BindVarTuple.ok("ten", TRADE_10, service -> service.setInt(0, 10)));
            sumCases.add(BindVarTuple.ok("NULL", NO_ROWS, service -> service.setInt(0, Numbers.INT_NULL)));
            sumCases.add(BindVarTuple.ok("zero", BOTH_TRADES, service -> service.setInt(0, 0)));
            assertQuery(sumSql).noLeakCheck().expectSize().assertBinds(sumCases);
        });
    }

    // Each conjunct is false on the rows that the RIGHT join NULL-extends, so the optimiser plans the
    // join as an INNER join: < and > with a column of trades on one side, whatever the other side
    // reads, BETWEEN with the column as its value, and a conjunct that reads one column of trades and
    // constants and is false on the NULL of the column, or on the 0 of the SHORT column s, such as IN
    // with an interval. t.x = 1
    // implies the outer key 1 through the ON clause, and the filter that carries it into the outer key
    // sub-query must leave the keys of the joins as they are. A conjunct that reads no column proves
    // nothing, and the next one does.
    @Test
    public void testReducesRightJoinOnNullRejectingConjunct() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[][] cases = {
                    {"t.id > o.k", BOTH_TRADES},
                    {"o.k < t.id", BOTH_TRADES},
                    {"t.id > 0", BOTH_TRADES},
                    {"0 < t.id", BOTH_TRADES},
                    {"t.id < 11", TRADE_10},
                    {"t.c > -5", BOTH_TRADES},
                    {"t.id > (SELECT min(k) FROM xs)", BOTH_TRADES},
                    {"t.id > (SELECT min(k) FROM xs WHERE k > 5)", NO_ROWS},
                    {"t.id BETWEEN 0 AND 10", TRADE_10},
                    {"t.id BETWEEN o.k AND 100", BOTH_TRADES},
                    {"t.id IS NOT NULL", BOTH_TRADES},
                    {"t.id IN (11, 12)", TRADE_11},
                    {"t.id = 10", TRADE_10},
                    {"t.id >= 11", TRADE_11},
                    {"t.id + 1 > 11", TRADE_11},
                    {"coalesce(t.id, 0) > 5", BOTH_TRADES},
                    {"t.s > 0", TRADE_10},
                    {"t.ts IN '1970'", BOTH_TRADES},
                    {"t.x = 1", TRADE_10},
                    {"t.x = 1 AND t.id > 0", TRADE_10},
                    {"1 < 2 AND t.id > 0", BOTH_TRADES},
                    // conjuncts of several columns of trades, false when all of them are NULL, and NULL + 0
                    // is NULL for the SHORT column s
                    {"t.id + t.c > 10", TRADE_10},
                    {"t.id - t.x = 9", BOTH_TRADES},
                    {"t.c + t.s > 0", TRADE_10},
                    {"t.id = 10 OR t.c = -3", BOTH_TRADES},
                    {"t.id * t.c BETWEEN -40 AND 0", TRADE_11},
            };
            for (String[] c : cases) {
                assertQuery(lateral(BODY + " WHERE " + c[0]))
                        .noLeakCheck()
                        .expectSize()
                        .withPlanNotContaining(OUTER_JOINS)
                        .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                        .returns(c[1]);
            }
        });
    }

    // A RIGHT join whose NULL-extended rows an ON conjunct of a later INNER join drops reduces as well.
    // An INNER join that keys on r alone keeps those rows, and so does the ON clause of a LEFT join,
    // which NULL-extends the rows that it does not match rather than dropping them.
    @Test
    public void testReducesRightJoinOnOnClauseOfLaterInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = "SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM ";
            assertQuery(select + BODY + " JOIN xs x ON x.k = r.k AND t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining(OUTER_JOINS)
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .returns("""
                            id\ttid\trid\tv
                            1\t10\t100\t100
                            2\t11\t101\t200
                            """);
            assertQuery(select + BODY + " JOIN xs x ON x.k = r.k) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join")
                    .withBatchPlanContaining("Hash Right Join")
                    .returns("""
                            id\ttid\trid\tv
                            1\tnull\t101\t200
                            1\tnull\t102\t300
                            1\t10\t100\t100
                            2\tnull\t100\t100
                            2\tnull\t102\t300
                            2\t11\t101\t200
                            3\tnull\t100\t100
                            3\tnull\t101\t200
                            3\tnull\t102\t300
                            """);
            assertQuery(select + BODY + " LEFT JOIN xs x ON x.k = r.k AND t.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join")
                    .withBatchPlanContaining("Hash Right Join")
                    .returns("""
                            id\ttid\trid\tv
                            1\tnull\t101\tnull
                            1\tnull\t102\tnull
                            1\t10\t100\t100
                            2\tnull\t100\tnull
                            2\tnull\t102\tnull
                            2\t11\t101\t200
                            3\tnull\t100\tnull
                            3\tnull\t101\tnull
                            3\tnull\t102\tnull
                            """);
        });
    }

    // Each RIGHT join reduces on its own. WHERE r.id > 0 drops the rows that the RIGHT join to xs
    // NULL-extends, as r is NULL in them, but not those that the RIGHT join to refunds NULL-extends, so
    // the first keeps its rows and the second joins INNER. xs reads no outer column, so the INNER join
    // reads xs once, keyed by x.k alone, as no row of xs has to be kept for each outer row.
    @Test
    public void testReducesTheLastOfTwoRightJoinsWhenTheFirstKeepsItsRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT o.id, l.tid, l.rid, l.v FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid, x.v FROM "
                    + BODY + " RIGHT JOIN xs x ON x.k = r.k WHERE r.id > 0) l ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ------------------------------------------------------------
                            |  Id | Operation                      | Table   | Workers |
                            ------------------------------------------------------------
                            |   0 | Sort                           |         |       1 |
                            |   1 | └─Projection                   |         |       1 |
                            |*  2 |   └─Hash Join                  |         |       1 |
                            |   3 |     ├─Table Scan               | orders  |       1 |
                            |   4 |     └─Hash Build               |         |       1 |
                            |   5 |       └─Projection             |         |       1 |
                            |*  6 |         └─Hash Join            |         |       1 |
                            |*  7 |           ├─Hash Right Join    |         |       1 |
                            |   8 |           │ ├─Table Scan       | trades  |       1 |
                            |   9 |           │ └─Hash Build       |         |       1 |
                            |  10 |           │   └─Cross Join     |         |       1 |
                            |* 11 |           │     ├─Table Scan   | refunds |       1 |
                            |  12 |           │     └─Group By     |         |       1 |
                            |  13 |           │       └─Table Scan | orders  |       1 |
                            |  14 |           └─Hash Build         |         |       1 |
                            |  15 |             └─Table Scan       | xs      |       1 |
                            ------------------------------------------------------------
                            
                               0 - keys: [id, tid, rid]
                               1 - columns: [o.id, l.tid, l.rid, l.v]
                               2 - condition: o.k = l.__qdb_outer_ref__0_k
                               5 - columns: [t.id AS tid, r.id AS rid, x.v, r.__qdb_outer_ref__0_k]
                               6 - condition: r.k = x.k
                               7 - condition: t.x = r.k
                                   filter: r.k = r.__qdb_outer_ref__0_k
                              11 - filter: r.id > 0
                              12 - keys: [k AS __qdb_outer_ref__0_k]
                                   values: []
                            
                            Note
                              - operation 10 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id, tid, rid]
                                SelectedRecord
                                    Hash Join
                                      condition: l.__qdb_outer_ref__0_k=o.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: orders
                                        Hash
                                            SelectedRecord
                                                Hash Join Light
                                                  condition: x.k=r.k
                                                    Hash Right Outer Join
                                                      condition: r.k=t.x
                                                      filter: r.k=r."__qdb_outer_ref__0.__qdb_outer_ref__0_k"
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: trades
                                                        Hash
                                                            Cross Join
                                                                Async JIT Filter workers: 1
                                                                  filter: 0<id
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: refunds
                                                                GroupBy vectorized: true workers: 1
                                                                  keys: [k]
                                                                  values: [count(*)]
                                                                    PageFrame
                                                                        Row forward scan
                                                                        Frame forward scan on: orders
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: xs
                            """)
                    .returns("""
                            id\ttid\trid\tv
                            1\tnull\t101\t200
                            1\tnull\t102\t300
                            1\t10\t100\t100
                            2\tnull\t100\t100
                            2\tnull\t102\t300
                            2\t11\t101\t200
                            3\tnull\t100\t100
                            3\tnull\t101\t200
                            3\tnull\t102\t300
                            """);
        });
    }

    // The type of a column decides whether the plan has an outer join, so a compiled query that a column
    // type change invalidates plans again. WHERE t.c > -1 is false on the NULL of an INT, and true on
    // the 0 that a SHORT column holds in the NULL-extended rows. A data change keeps the plan.
    @Test
    public void testReplansAfterColumnTypeChange() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = lateral(BODY + " WHERE t.c > -1");
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                    .assertsPlanNotContaining(OUTER_JOINS);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .mutateWith("INSERT INTO trades VALUES (12, 2, 0, 0, 3::timestamp)")
                    .returns(TRADE_10, """
                            id\ttid\trid
                            1\t10\t100
                            2\t12\t101
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .mutateWith("ALTER TABLE trades ALTER COLUMN c TYPE SHORT")
                    .returns("""
                            id\ttid\trid
                            1\t10\t100
                            2\t12\t101
                            """, """
                            id\ttid\trid
                            1\tnull\t101
                            1\tnull\t102
                            1\t10\t100
                            2\tnull\t100
                            2\tnull\t102
                            2\t12\t101
                            3\tnull\t100
                            3\tnull\t101
                            3\tnull\t102
                            """);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join")
                    .assertsPlanContaining("Hash Right Outer Join");
        });
    }

    @Test
    public void testThrowingStringConversionAndCompoundLhsDoNotReduce() throws Exception {
        // Compound LHS expressions (e.g. (a.x + 0) < b.s or o.s), STRING/VARCHAR binds,
        // string-returning functions (cast(now() as string), concat, to_str), nested throwing
        // conversions (b.k + b.s), and E'...' escape literals must not reduce LATERAL RIGHT/FULL
        // joins to INNER joins and silently return 0 or partial rows instead of throwing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, s VARCHAR)");
            execute("INSERT INTO o VALUES (1, 'not_a_number')");
            execute("CREATE TABLE a_empty (k INT, x INT)");
            execute("CREATE TABLE a_unmatched (k INT, x INT)");
            execute("INSERT INTO a_unmatched VALUES (99, 10)");
            execute("CREATE TABLE a_matched (k INT, x INT)");
            execute("INSERT INTO a_matched VALUES (1, 5)");
            execute("CREATE TABLE b (k INT, x INT, y INT, s VARCHAR, ts TIMESTAMP)");
            execute("INSERT INTO b VALUES (1, 1, 10, '10', '2024-01-01T00:00:00.000000Z'), (2, 2, 20, 'not_a_number', '2024-01-02T00:00:00.000000Z')");
            execute("CREATE TABLE b_single (k INT, x INT, y INT, s VARCHAR, ts TIMESTAMP)");
            execute("INSERT INTO b_single VALUES (2, 2, 20, 'not_a_number', '2024-01-02T00:00:00.000000Z')");

            final String[] throwingQueries = {
                    // Matched row (1, 5) satisfies (5 + 0) < '10', while unmatched b row (2, 'not_a_number')
                    // must throw rather than silently returning partial row (1, 1, 1)
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_matched a RIGHT JOIN b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < b.s"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_empty a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < b.s"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < b.s"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < o.s"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_empty a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < cast(now() as string)"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < concat(b.k, 'x')"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < to_str(b.ts, 'yyyy-MM-dd')"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < (b.k + b.s)"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_empty a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < E'not_a_number'"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_unmatched a FULL JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < b.s AND (b.x + 0) < o.s"
                            + ") j"
            };
            for (String sql : throwingQueries) {
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException for: " + sql);
                } catch (ImplicitCastException expected) {
                    // expected on NULL-extended row
                }
            }

            // STRING and VARCHAR bind variables inside LATERAL RIGHT JOIN
            for (boolean useVarchar : new boolean[]{false, true}) {
                bindVariableService.clear();
                if (useVarchar) {
                    bindVariableService.setVarchar(0, new Utf8String("not_a_number"));
                } else {
                    bindVariableService.setStr(0, "not_a_number");
                }
                for (String sql : new String[]{
                        "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                                + "SELECT a.k ak, b.k bk FROM a_empty a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE a.x < $1"
                                + ") j",
                        "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                                + "SELECT a.k ak, b.k bk FROM a_empty a RIGHT JOIN b_single b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < $1"
                                + ") j"
                }) {
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // force evaluation
                        }
                        Assert.fail("Expected ImplicitCastException for bind query: " + sql);
                    } catch (ImplicitCastException expected) {
                        // expected
                    }
                }
            }

            // Safe compound LHS / RHS expressions still reduce LATERAL RIGHT JOIN to INNER JOIN
            bindVariableService.clear();
            bindVariableService.setInt(0, 100);
            for (String sql : new String[]{
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_matched a RIGHT JOIN b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < b.y"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_matched a RIGHT JOIN b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < (b.y - 1)"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_matched a RIGHT JOIN b ON a.k = b.k AND a.k = o.k WHERE a.x < length(b.s) + 10"
                            + ") j",
                    "SELECT o.k, j.ak, j.bk FROM o CROSS JOIN LATERAL ("
                            + "SELECT a.k ak, b.k bk FROM a_matched a RIGHT JOIN b ON a.k = b.k AND a.k = o.k WHERE (a.x + 0) < $1"
                            + ") j"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanNotContaining(OUTER_JOINS)
                        .withBatchPlanNotContaining(BATCH_OUTER_JOINS)
                        .returns("""
                                k\tak\tbk
                                1\t1\t1
                                """);
            }
        });
    }

    // The rows of each outer row, sorted, with the columns of the body as tid and rid
    private static String lateral(String body) {
        return "SELECT o.id, l.tid, l.rid FROM orders o JOIN LATERAL (SELECT t.id tid, r.id rid FROM " + body + ") l ORDER BY 1, 2, 3";
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE orders (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("CREATE TABLE trades (id INT, x INT, c INT, s SHORT, ts TIMESTAMP) TIMESTAMP(ts)");
        execute("CREATE TABLE refunds (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts)");
        insertRows();
    }

    private void insertRows() throws Exception {
        execute("INSERT INTO orders VALUES (1, 1, 1::timestamp), (2, 2, 2::timestamp), (3, NULL, 3::timestamp)");
        execute("INSERT INTO trades VALUES (10, 1, 5, 5, 1::timestamp), (11, 2, -3, -3, 2::timestamp)");
        execute("INSERT INTO refunds VALUES (100, 1, 1::timestamp), (101, 2, 2::timestamp), (102, 3, 3::timestamp)");
        execute("CREATE TABLE xs (k INT, v INT)");
        execute("INSERT INTO xs VALUES (1, 100), (2, 200), (3, 300)");
    }
}
