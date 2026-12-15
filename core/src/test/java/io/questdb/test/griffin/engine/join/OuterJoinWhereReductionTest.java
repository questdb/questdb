/*******************************************************************************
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

import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * An outer join whose NULL-extended rows WHERE drops runs as the join its other spelling states: LEFT and RIGHT as
 * INNER, FULL as LEFT, RIGHT or INNER. Each case checks that the query compiles to the plan of that spelling, and
 * returns the rows of the written join, which a LIMIT between the joins and WHERE keeps from reducing.
 */
public class OuterJoinWhereReductionTest extends AbstractCairoTest {

    @Test
    public void testCascadeReducesEarlierFullJoin() throws Exception {
        // a.x > 0 drops the rows that RIGHT JOIN c NULL-extends on its master side, so it runs as an INNER join, whose
        // ON clause c.x > b.x then drops the rows that FULL JOIN b NULL-extends on its own side; a.x > 0 drops those it
        // NULL-extends on its master side, so FULL JOIN b runs as an INNER join too
        assertReduced(
                "a FULL JOIN b ON a.k = b.k RIGHT JOIN c ON c.x > b.x",
                "a.x > 0",
                "a JOIN b ON a.k = b.k JOIN c ON c.x > b.x"
        );
    }

    @Test
    public void testChainReducesOnlyRejectedJoins() throws Exception {
        // c.x > 0 drops the rows whose c is NULL, which FULL JOIN d NULL-extends on its master side, so it runs as LEFT
        // JOIN d. RIGHT JOIN c preserves c, and b is NULL in rows c.x > 0 keeps, so both stay.
        assertReduced(
                "a LEFT JOIN b ON a.k = b.k RIGHT JOIN c ON c.k = a.k FULL JOIN d ON d.k = c.k",
                "c.x > 0",
                "a LEFT JOIN b ON a.k = b.k RIGHT JOIN c ON c.k = a.k LEFT JOIN d ON d.k = c.k"
        );
    }

    @Test
    public void testChainReducesRejectedLeftJoinBeforeKeptOne() throws Exception {
        // b.x > 0 is false on the NULL row of b, and true or false on that of c
        assertReduced(
                "a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k",
                "b.x > 0",
                "a JOIN b ON a.k = b.k LEFT JOIN c ON b.k = c.k"
        );
    }

    @Test
    public void testForwardReferenceOfReducedJoinFails() throws Exception {
        // the ON clause of the written FULL JOIN reads c, which joins later, so the query fails although WHERE reduces
        // the FULL JOIN to INNER, whose ON clause may read c
        assertMemoryLeak(() -> {
            createTables();
            final String query = query("a FULL JOIN b ON b.x > c.x JOIN c ON c.k = a.k", "a.x > 0 AND b.x > 0");
            assertExceptionNoLeakCheck(query, query.indexOf("> c.x") + 2, "join condition references a table joined later [column=c.x]");
            assertSqlCursors(
                    query("a JOIN c ON c.k = a.k JOIN b ON b.x > c.x", "a.x > 0 AND b.x > 0"),
                    query("a JOIN b ON b.x > c.x JOIN c ON c.k = a.k", "a.x > 0 AND b.x > 0")
            );
        });
    }

    @Test
    public void testFullJoinKeptByCoalesceOfBothSides() throws Exception {
        // coalesce(a.x, b.x) > 0 holds on the rows FULL JOIN NULL-extends on either side
        assertKept("a FULL JOIN b ON a.k = b.k", "coalesce(a.x, b.x) > 0", "Hash Full Outer Join Light");
    }

    @Test
    public void testFullJoinReducesToInner() throws Exception {
        // a.x > b.x is false when either side is NULL
        assertReduced("a FULL JOIN b ON a.k = b.k", "a.x > b.x", "a JOIN b ON a.k = b.k");
    }

    @Test
    public void testFullJoinReducesToLeft() throws Exception {
        // a.x > 0 drops the b rows that FULL JOIN NULL-extends a for
        assertReduced("a FULL JOIN b ON a.k = b.k", "a.x > 0", "a LEFT JOIN b ON a.k = b.k");
    }

    @Test
    public void testFullJoinReducesToRight() throws Exception {
        // b.x > 0 drops the a rows that FULL JOIN NULL-extends b for
        assertReduced("a FULL JOIN b ON a.k = b.k", "b.x > 0", "a RIGHT JOIN b ON a.k = b.k");
    }

    @Test
    public void testImpliedKeyOfEarlierOuterJoin() throws Exception {
        // b.x > 2 reduces LEFT JOIN b, whose key b.k = d.k and the keys of c then imply d.k = a.k, the key of LEFT JOIN d
        assertReduced(
                "a LEFT JOIN d ON a.x > d.x LEFT JOIN b ON b.k = d.k AND a.x > b.x JOIN c ON a.k = c.k AND b.k = c.k",
                "b.x > 2",
                "a LEFT JOIN d ON a.x > d.x JOIN b ON b.k = d.k AND a.x > b.x JOIN c ON a.k = c.k AND b.k = c.k"
        );
    }

    @Test
    public void testLeftJoinKeptByCoalesce() throws Exception {
        // coalesce(b.x, 0) >= 0 is true on the NULL row of b
        assertKept("a LEFT JOIN b ON a.k = b.k", "coalesce(b.x, 0) >= 0", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinKeptByIsNull() throws Exception {
        // b.k IS NULL holds on the rows that the LEFT JOIN NULL-extends
        assertKept("a LEFT JOIN b ON a.k = b.k", "b.k IS NULL", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinKeptByOrWithMaster() throws Exception {
        // a.x > 15 holds on the a rows that the LEFT JOIN NULL-extends, whatever b.x > 0 says
        assertKept("a LEFT JOIN b ON a.k = b.k", "b.x > 0 OR a.x > 15", "Hash Left Outer Join Light");
    }

    @Test
    public void testLeftJoinReducesToInner() throws Exception {
        assertReduced("a LEFT JOIN b ON a.k = b.k", "b.x > 0", "a JOIN b ON a.k = b.k");
    }

    @Test
    public void testRightJoinReducesToInner() throws Exception {
        assertReduced("a RIGHT JOIN b ON a.k = b.k", "a.x > 0", "a JOIN b ON a.k = b.k");
    }

    private static String columns(String join) {
        final StringBuilder columns = new StringBuilder();
        for (char table = 'a'; table <= 'd'; table++) {
            if (join.startsWith(table + " ") || join.contains(" " + table + " ")) {
                if (!columns.isEmpty()) {
                    columns.append(", ");
                }
                columns.append(table).append(".k ").append(table).append("k, ").append(table).append(".x ").append(table).append('x');
            }
        }
        return columns.toString();
    }

    private static void createTables() throws SqlException {
        execute("CREATE TABLE a (k INT, x INT)");
        execute("INSERT INTO a VALUES (1, 10), (2, 20), (3, null), (null, 40), (5, 3), (7, 70)");
        execute("CREATE TABLE b (k INT, x INT)");
        execute("INSERT INTO b VALUES (1, 11), (2, null), (4, 41), (null, 42), (5, 1)");
        execute("CREATE TABLE c (k INT, x INT)");
        execute("INSERT INTO c VALUES (1, 12), (3, 32), (5, 52), (null, 2)");
        execute("CREATE TABLE d (k INT, x INT)");
        execute("INSERT INTO d VALUES (2, 23), (4, null), (6, 63), (1, 1)");
    }

    private static String orderBy(String columns) {
        final StringBuilder orderBy = new StringBuilder(" ORDER BY 1");
        for (int i = 2, n = columns.split(",").length; i <= n; i++) {
            orderBy.append(", ").append(i);
        }
        return orderBy.toString();
    }

    private static String query(String join, String where) {
        final String columns = columns(join);
        return "SELECT " + columns + " FROM " + join + " WHERE " + where + orderBy(columns);
    }

    private static String reference(String join, String where) {
        final String columns = columns(join);
        return "SELECT * FROM (SELECT " + columns + " FROM " + join + " LIMIT 1_000_000) WHERE "
                + where.replaceAll("\\b([a-d])\\.([kx])\\b", "$1$2") + orderBy(columns);
    }

    private void assertKept(String join, String where, String outerJoin) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = query(join, where);
            assertSqlCursors(reference(join, where), query);
            assertQuery(query).noLeakCheck().assertsPlanContaining(outerJoin);
        });
    }

    private void assertReduced(String join, String where, String reducedJoin) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String query = query(join, where);
            final String spelling = query(reducedJoin, where);
            assertSqlCursors(reference(join, where), query);
            assertSqlCursors(spelling, query);
            assertQuery(query).noLeakCheck().assertsPlanOf(spelling);
        });
    }
}
