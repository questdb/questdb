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

package io.questdb.test.griffin.batch;

import io.questdb.griffin.QueryEngine;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The batch engine joins on the values of expressions by a key that an input computes. The LEGACY engine, which tests
 * the expressions for every pair of rows, is the reference of the rows; it runs {@code reference} where it has no plan
 * for the query.
 */
public class JoinKeyProjectionTest extends AbstractCairoTest {
    private static final String[] JOINS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};

    @After
    @Override
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testComputedColumnsStayHidden() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertKeyed("SELECT * FROM a JOIN b ON a.x * 2 = b.y", "a.x * 2 = b.y");
            assertKeyed("SELECT a.*, b.y FROM a LEFT JOIN b ON a.x + 1 = b.y - 1", "a.x + 1 = b.y - 1");
            assertKeyed("SELECT * FROM (SELECT * FROM a JOIN b ON a.x * 2 = b.y) WHERE x > 5", "a.x * 2 = b.y");
            assertKeyed("SELECT * FROM a JOIN b ON a.x * 2 = b.y UNION ALL SELECT * FROM a JOIN b ON a.x = b.y + 7", "a.x = b.y + 7");
            assertKeyed("SELECT count() FROM a JOIN b ON a.x * 2 = b.y", "a.x * 2 = b.y");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            execute("CREATE TABLE copied AS (SELECT * FROM a JOIN b ON a.x * 2 = b.y)");
            execute("INSERT INTO copied SELECT * FROM a JOIN b ON a.x * 2 = b.y");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String join = "SELECT * FROM a JOIN b ON a.x * 2 = b.y";
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, join + " UNION ALL " + join), rows(QueryEngine.LEGACY, "copied"));
        });
    }

    @Test
    public void testCorrelatedSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String pairs = "SELECT DISTINCT a.id FROM a JOIN b ON ";
            for (String condition : new String[]{
                    "b.y = a.x + 1", "a.x + 1 = b.y", "b.y * 2 = a.x + 1", "b.y - 1 = a.x", "b.y::LONG = a.x", "b.y = a.x + 1 AND b.k = a.k",
                    "b.y = a.x + 1 AND b.k + 1 = a.k * 2", "b.y = a.x + 1 AND b.id > a.id", "b.y = a.x + 1 AND b.id + a.id < 150", "b.y = a.x + 1 AND b.k > 3",
                    "concat('v', b.y) = concat('v', a.v)"
            }) {
                assertKeyed("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + condition + ")", "Hash Semi Join", pairs + condition);
                assertKeyed("SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE " + condition + ")", "Hash Anti Join",
                        "SELECT a.id FROM a LEFT JOIN (" + pairs + condition + ") q ON a.id = q.id WHERE q.id IS NULL");
                assertKeyed("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE " + condition + ") q", "Hash",
                        "SELECT a.id, b.id qid FROM a JOIN b ON " + condition);
                assertKeyed("SELECT a.id, q.id qid FROM a LEFT JOIN LATERAL (SELECT id FROM b WHERE " + condition + ") q", "Hash",
                        "SELECT a.id, b.id qid FROM a LEFT JOIN b ON " + condition);
            }
            for (String condition : new String[]{"b.y = a.x + 1", "b.y * 2 = a.x + 1", "b.y - 1 = a.x", "b.k + 1 = a.k * 2 AND b.y > 9"}) {
                assertKeyed("SELECT id FROM a WHERE k < (SELECT max(k) FROM b WHERE " + condition + ")", "Hash");
                assertKeyed("SELECT id FROM a WHERE k > (SELECT count() FROM b WHERE " + condition + ")", "Hash");
                assertKeyed("SELECT a.id, q.n, q.s FROM a JOIN LATERAL (SELECT count() n, sum(id) s FROM b WHERE " + condition + ") q", "Hash");
                assertKeyed("SELECT a.id, q.k, q.s FROM a LEFT JOIN LATERAL (SELECT k, sum(id) s FROM b WHERE " + condition + " GROUP BY k) q", "Hash");
                assertKeyed("SELECT a.id, q.k FROM a JOIN LATERAL (SELECT DISTINCT k FROM b WHERE " + condition + ") q", "Hash");
                assertKeyed("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE " + condition + " ORDER BY id DESC LIMIT 2) q", "Hash");
                assertKeyed("SELECT a.id, q.id qid, q.r FROM a JOIN LATERAL (SELECT id, row_number() OVER (ORDER BY id) r FROM b WHERE " + condition + ") q", "Hash");
            }
        });
    }

    @Test
    public void testCorrelatedSubqueryOfAJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String body = "SELECT b.id FROM b JOIN c ON b.k = c.id WHERE ";
            for (String condition : new String[]{"b.y = a.x + 1", "b.y + c.z = a.x + 1", "b.y + 1 = a.x AND c.z = a.k", "c.z + 2 = a.k + 1 AND b.y > a.x"}) {
                assertRows("SELECT id FROM a WHERE EXISTS (" + body + condition + ")",
                        "SELECT DISTINCT a.id FROM a CROSS JOIN b JOIN c ON b.k = c.id WHERE " + condition);
                assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (" + body + condition + ") q",
                        "SELECT a.id, b.id qid FROM a CROSS JOIN b JOIN c ON b.k = c.id WHERE " + condition);
            }
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b LEFT JOIN c ON b.k = c.id WHERE coalesce(c.z, 5) = a.x + 1) q",
                    "SELECT a.id, b.id qid FROM a CROSS JOIN b LEFT JOIN c ON b.k = c.id WHERE coalesce(c.z, 5) = a.x + 1");
            // a value of several inputs of the sub-query, whose rows it does not first join with the distinct values of a
            for (String condition : new String[]{"b.y + c.z = a.x + 1", "b.y + c.z = a.x", "b.y + c.z = a.x + 1 AND c.z = a.k + 1", "b.k + 1 = a.k AND b.y + c.z = a.x + 1"}) {
                for (String sql : new String[]{
                        "SELECT id FROM a WHERE EXISTS (" + body + condition + ")",
                        "SELECT id FROM a WHERE EXISTS (SELECT b.id FROM b JOIN c ON b.k = c.id AND " + condition + ")",
                        "SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b LEFT JOIN c ON b.k = c.id WHERE " + condition + ") q",
                }) {
                    final String plan = plan(sql);
                    Assert.assertEquals(plan, 3, plan.split("Table Scan", -1).length - 1);
                }
                for (String join : JOINS) {
                    assertRows("SELECT a.id, q.id qid, q.z FROM a JOIN LATERAL (SELECT b.id, c.z FROM b " + join + " c ON b.k = c.id WHERE " + condition + ") q",
                            "SELECT a.id, p.id qid, p.z FROM a CROSS JOIN (SELECT b.id, b.y, b.k, c.z FROM b " + join + " c ON b.k = c.id) p WHERE "
                                    + condition.replace("b.", "p.").replace("c.", "p."));
                }
            }
            // a later step NULL-extends the rows that the condition keeps
            for (String join : new String[]{"RIGHT JOIN", "FULL JOIN"}) {
                assertRows("SELECT a.id, q.n, q.s FROM a JOIN LATERAL (SELECT count(*) n, sum(b.id) s FROM b JOIN c ON b.k = c.id AND b.y + c.z = a.x + 1 " + join + " c d ON d.id = b.k) q");
            }
            // a set operation, and a sub-query in the sub-query that reads the outermost row
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE y = a.x + 1 UNION ALL SELECT id FROM c WHERE z * 2 = a.x) q");
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b JOIN LATERAL (SELECT id FROM c WHERE c.z = b.k + 1 AND c.id = a.k + 2) p WHERE b.y = a.x + 1) q");
            // the latest row of each key among those that match
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM tb WHERE id + 1 = a.k LATEST ON ts PARTITION BY id) q");
        });
    }

    @Test
    public void testCorrelationWithSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : JOINS) {
                final String from = " FROM a " + join + " b ON a.x = b.y ";
                for (String condition : new String[]{
                        "c.z = a.x + b.k", "c.z + 1 = a.k + b.k", "c.z = coalesce(b.y, 7)", "c.z = coalesce(a.x, b.y)", "c.z = b.y * 3", "c.z = a.x + b.k AND c.id > b.k",
                        "c.z = a.x + b.k AND c.id = a.k"
                }) {
                    final String count = "(SELECT count() FROM c WHERE " + condition + ")";
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE EXISTS (SELECT 1 FROM c WHERE " + condition + ")", "Hash Semi Join",
                            "SELECT a.id, b.id bid" + from + "WHERE 0 < " + count);
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE NOT EXISTS (SELECT 1 FROM c WHERE " + condition + ")", "Hash Anti Join",
                            "SELECT a.id, b.id bid" + from + "WHERE 0 = " + count);
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE a.k > " + count, "Hash");
                    assertKeyed("SELECT a.id, b.id bid, q.id qid" + from + "JOIN LATERAL (SELECT id FROM c WHERE " + condition + ") q", "Hash",
                            "SELECT a.id, b.id bid, c.id qid" + from + "JOIN c ON " + condition);
                }
            }
            // the rows of the join before the sub-query are read once
            final String plan = plan("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.x > (SELECT count() FROM c WHERE c.z = a.x + b.y)");
            Assert.assertEquals(plan, 3, plan.split("Table Scan", -1).length - 1);
            // the step reads the inputs that a hint groups
            for (String hint : new String[]{"", "/*+ leading(a b d) */ ", "/*+ leading(a (b d)) */ ", "/*+ leading((a b) d) */ ", "/*+ leading(d b a) */ "}) {
                assertKeyed("SELECT " + hint + "a.id, b.id bid, d.id did FROM a JOIN b ON a.k = b.k JOIN c d ON d.id = b.k WHERE EXISTS (SELECT 1 FROM c WHERE c.z = a.x + b.y)",
                        "Hash Semi Join",
                        "SELECT a.id, b.id bid, d.id did FROM a JOIN b ON a.k = b.k JOIN c d ON d.id = b.k WHERE 0 < (SELECT count() FROM c WHERE c.z = a.x + b.y)");
            }
            // the sub-query takes the whole group with the input that it reads
            final String grouped = plan("SELECT /*+ leading(a (b d)) */ a.id, b.id, d.id FROM a JOIN b ON a.k = b.k JOIN c d ON d.id = b.k WHERE EXISTS (SELECT 1 FROM c WHERE c.z = a.x + b.y)");
            Assert.assertTrue(grouped, scanDepth(grouped, "b") > scanDepth(grouped, "a") + 1);
        });
    }

    @Test
    public void testCorrelationsThatStay() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String condition : new String[]{
                    // = compares doubles within a tolerance
                    "b.e = a.d * 2",
                    // a value for each pair
                    "b.y = a.x + rnd_int(0, 0, 0)",
                    // it fails for the rows with a value of more digits, which no pair may need
                    "b.y = (a.x * 100)::DECIMAL(3, 0)",
                    // no equality, and a side of both
                    "b.y > a.x + 1", "b.y = a.x + b.k"
            }) {
                TestUtils.assertNotContains(plan("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + condition.replace("0, 0, 0", "0, 1, 0") + ")"), " AS key");
            }
            for (String condition : new String[]{"b.e = a.d * 2", "b.y > a.x + 80", "b.y = a.x + b.k"}) {
                assertRows("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + condition + ")", "SELECT DISTINCT a.id FROM a JOIN b ON " + condition);
            }
        });
    }

    @Test
    public void testEveryJoinKind() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : JOINS) {
                final String from = "SELECT a.id, b.id FROM a " + join + " b ON ";
                assertKeyed(from + "a.x * 2 = b.y", "a.x * 2 = b.y");
                assertKeyed(from + "b.y = a.x * 2", "a.x * 2 = b.y");
                assertKeyed(from + "a.x + 3 = b.y - 1", "a.x + 3 = b.y - 1");
                assertKeyed(from + "a.k = b.k AND a.x + 1 = b.y", "a.x + 1 = b.y");
                assertKeyed(from + "a.x + 1 = b.y AND a.id > b.id", "a.x + 1 = b.y");
                assertKeyed(from + "a.x::LONG = b.y", "a.x::LONG = b.y::LONG");
                assertKeyed(from + "a.x::INT = b.y", "a.x = b.y");
                assertKeyed(from + "a.v::INT = b.y", "a.v::INT = b.y");
                assertKeyed(from + "a.x + 1 = b.y AND a.k * 2 = b.k + 4", "a.k * 2 = b.k + 4");
                assertKeyed(from + "a.x + 1 = b.y AND a.k > 3 AND b.k < 8", "a.x + 1 = b.y");
                // an input without rows
                assertKeyed("SELECT a.id, b.id FROM a " + join + " (SELECT * FROM b WHERE id < 0) b ON a.x * 2 = b.y", "a.x * 2 = b.y");
            }
            assertKeyed("SELECT a.id, b.id FROM a, b WHERE a.x * 2 = b.y AND a.k + 1 > b.k", "a.x * 2 = b.y");
            assertKeyed("SELECT a.id, b.id FROM a CROSS JOIN b WHERE a.x % 7 = b.y % 7", "a.x % 7 = b.y % 7");
        });
    }

    @Test
    public void testExpressionsThatStayWithTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String condition : new String[]{
                    // = compares doubles within a tolerance
                    "a.d * 2 = b.e", "a.x::DOUBLE = b.y",
                    // a value for each pair
                    "a.x + rnd_int(0, 1, 0) = b.y",
                    // it fails for the rows with a value of more digits, which no pair may need
                    "(a.x * 100)::DECIMAL(3, 0) = b.y",
                    // no equality, one input, or no input
                    "a.x * 2 > b.y", "a.x * 2 = a.k", "a.x * 2 = 10",
                    // a side of both inputs
                    "a.x - b.y = 5"
            }) {
                TestUtils.assertNotContains(plan("SELECT a.id, b.id FROM a JOIN b ON " + condition), "Hash");
            }
            assertRows("SELECT a.id, b.id FROM a JOIN b ON a.d * 2 = b.e");
            assertRows("SELECT a.id, b.id FROM a LEFT JOIN b ON a.d * 2 = b.e");
            assertRows("SELECT a.id, b.id FROM a JOIN b ON a.x - b.y = 5");
        });
    }

    @Test
    public void testFilterAfterOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the value of a NULL-extended row is not that of a column of it
            for (String condition : new String[]{
                    "coalesce(b.y, 0) = c.z", "coalesce(b.y, 0) + 1 = c.z", "CASE WHEN b.y IS NULL THEN 3 ELSE b.y END = c.z", "(b.y IS NULL)::INT = c.z"
            }) {
                for (String join : JOINS) {
                    assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x = b.y " + join + " c ON " + condition, "Hash");
                }
                assertKeyed("SELECT a.id, b.id, c.id FROM b RIGHT JOIN a ON a.x = b.y JOIN c ON " + condition, "Hash");
                assertKeyed("SELECT a.id, b.id, c.id FROM a FULL JOIN b ON a.x = b.y JOIN c ON " + condition, "Hash");
                assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x = b.y CROSS JOIN c WHERE " + condition, "Hash");
            }
            for (String join : JOINS) {
                assertKeyed("SELECT a.id, b.id, c.id FROM a " + join + " b ON a.x = b.y JOIN c ON b.y * 3 = c.z", "b.y * 3 = c.z");
                assertKeyed("SELECT a.id, b.id, c.id FROM a " + join + " b ON a.x = b.y LEFT JOIN c ON b.y * 3 = c.z", "b.y * 3 = c.z");
                assertRows("SELECT a.id, b.id, c.id FROM a " + join + " b ON a.x = b.y CROSS JOIN c WHERE b.y * 3 = c.z OR b.y IS NULL");
                assertRows("SELECT a.id, b.id, c.id FROM a " + join + " b ON a.x = b.y CROSS JOIN c WHERE b.y * 3 = c.z");
                assertRows("SELECT a.id, b.id FROM a " + join + " b ON a.x * 2 = b.y WHERE a.k + 1 = b.k");
                assertRows("SELECT a.id, b.id FROM a " + join + " b ON a.x * 2 = b.y WHERE coalesce(b.y, 4) = a.x + 3");
            }
        });
    }

    @Test
    public void testInAndExists() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String rowsOfB = " IN (SELECT y FROM b)";
            assertKeyed("SELECT id FROM a WHERE x + 1" + rowsOfB, "condition: a.x + 1 = ",
                    "SELECT DISTINCT a.id FROM a JOIN b ON a.x + 1 = b.y");
            assertKeyed("SELECT id FROM a WHERE x + 1 IN (SELECT y * 2 FROM b)", "condition: a.x + 1 = ",
                    "SELECT DISTINCT a.id FROM a JOIN b ON a.x + 1 = b.y * 2");
            assertKeyed("SELECT id FROM a WHERE x + 1 NOT" + rowsOfB, "condition: a.x + 1 = ",
                    "SELECT a.id FROM a LEFT JOIN (SELECT DISTINCT y, 1 found FROM b) b ON a.x + 1 = b.y WHERE b.found IS NULL");
            assertKeyed("SELECT id FROM a WHERE x::LONG" + rowsOfB, "condition: a.x::LONG = ",
                    "SELECT DISTINCT a.id FROM a JOIN b ON a.x = b.y");
            // the sub-query reads the row outside
            assertKeyed("SELECT id FROM a WHERE x + 1 IN (SELECT y FROM b WHERE b.k = a.k)", "a.x + 1 = ",
                    "SELECT DISTINCT a.id FROM a JOIN b ON a.x + 1 = b.y AND a.k = b.k");
            assertKeyed("SELECT id FROM a WHERE x::LONG IN (SELECT y FROM b WHERE b.k = a.k)", "a.x::LONG = ",
                    "SELECT DISTINCT a.id FROM a JOIN b ON a.x = b.y AND a.k = b.k");
            assertRows("SELECT id FROM a WHERE x % 14 = (SELECT count() + 1 FROM b WHERE b.y = a.k)",
                    "SELECT a.id FROM a LEFT JOIN (SELECT y, count() n FROM b GROUP BY y) b ON b.y = a.k WHERE a.x % 14 = coalesce(b.n, 0) + 1");
        });
    }

    @Test
    public void testPlansOverAKeyedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String keyed = "a JOIN b ON a.x * 2 = b.y";
            // the inputs that a comma separates join on their own
            assertRows("SELECT a.x, b.y, c.z FROM a, b RIGHT JOIN c ON c.z = b.y * 2");
            assertRows("SELECT a.x, b.y, c.z, d.z dz FROM a, b RIGHT JOIN c ON c.z = b.y * 2 JOIN c d ON d.z = b.y WHERE a.x < 9");
            assertKeyed("SELECT a.x, a.y, c.z FROM c LEFT JOIN (SELECT a.x, b.y FROM " + keyed + ") a ON c.z = a.x", "a.x * 2 = b.y");
            assertKeyed("SELECT id, x, y, count(*) OVER (PARTITION BY x) n FROM (SELECT a.id, a.x, b.y FROM " + keyed + ")", "a.x * 2 = b.y");
            assertKeyed("SELECT a.id, b.y, count(*) OVER (PARTITION BY a.x) n FROM " + keyed, "a.x * 2 = b.y");
            assertKeyed("SELECT a.id, b.id bid FROM " + keyed + " ORDER BY a.id, b.id LIMIT 7", "a.x * 2 = b.y");
            assertKeyed("SELECT DISTINCT a.k, b.k bk FROM " + keyed, "a.x * 2 = b.y");
            assertKeyed("SELECT a.k, max(b.y) m FROM " + keyed + " WHERE a.id + b.id > 9 GROUP BY a.k", "a.x * 2 = b.y");
            final String window = " WINDOW JOIN tb u RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING";
            // the row outside of a LATERAL sub-query
            for (String join : new String[]{"JOIN", "LEFT JOIN"}) {
                assertRows("SELECT a.id, b.id bid, q.id qid FROM a, b " + join + " LATERAL (SELECT id FROM c WHERE z = b.y * 2) q RIGHT JOIN c d ON d.id = b.id WHERE a.id < 9",
                        "SELECT a.id, b.id bid, c.id qid FROM a, b " + join + " c ON c.z = b.y * 2 RIGHT JOIN c d ON d.id = b.id WHERE a.id < 9");
                assertKeyed("SELECT t.id, q.id qid, sum(u.v) s FROM ta t " + join + " LATERAL (SELECT id FROM c WHERE z = t.id * 2) q" + window, "t.id * 2 = ",
                        "SELECT t.id, c.qid, sum(u.v) s FROM ta t " + join + " (SELECT id qid, z FROM c) c ON c.z = t.id * 2" + window);
            }
            // LEGACY takes no two inputs with the same column names before a WINDOW JOIN
            for (String sql : new String[]{
                    "SELECT t.id, b.id bid, sum(u.v) s FROM ta t JOIN b ON t.id * 2 = b.y" + window,
                    "SELECT t.id, b.id bid, sum(u.v) s, max(w.id) m FROM ta t LEFT JOIN b ON t.id * 2 = b.y" + window + window.replace("tb u", "tb w").replace("5 S", "9 S"),
                    "SELECT t.id, b.id bid, c.id cid, sum(u.v) s FROM ta t JOIN b ON t.id = b.k JOIN c ON t.id + b.y = c.z" + window,
            }) {
                final String renamed = sql.replace("b.id", "b.b_id").replace("b.k", "b.b_k").replace("c.id", "c.c_id")
                        .replace("JOIN b ", "JOIN (SELECT id b_id, y, k b_k FROM b) b ").replace("JOIN c ", "JOIN (SELECT id c_id, z FROM c) c ");
                assertKeyed(sql, sql.contains("JOIN c ") ? "t.id + b.y = c.z" : "t.id * 2 = b.y", renamed);
            }
            // a nested join keeps the timestamp that the clause names
            assertRows("SELECT t.id, c.id cid FROM ta t TIMESTAMP(ts) RIGHT JOIN b ON t.id = b.y JOIN c ON coalesce(t.id, 0) = c.z");
        });
    }

    @Test
    public void testRowsWithoutAValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, l LONG, s SYMBOL, v VARCHAR, t STRING, m DECIMAL(10, 2), ts TIMESTAMP)");
            execute("""
                    INSERT INTO a VALUES
                    (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (2, 2147483647, 9223372036854775807, '', '', '', 0.00m, 0),
                    (3, -2147483647, -9223372036854775807, 'Zażółć 😀', 'Zażółć 😀', 'Zażółć 😀', 99999999.99m, -1),
                    (4, 0, 0, 'a', 'a', 'a', -99999999.99m, '2024-02-29T23:59:59.999999Z'),
                    (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (6, 7, 7, 'a text of more than twelve bytes', 'a text of more than twelve bytes', 'a text of more than twelve bytes', 1.50m, '1969-12-31')
                    """);
            for (String join : JOINS) {
                for (String condition : new String[]{
                        "a.x + 0 = b.x", "a.x + 1 = b.x + 1", "a.x * 2 = b.x * 2", "a.l + 0 = b.l", "a.l - 1 = b.l - 1", "a.l + 0 = b.x", "a.x + 0 = b.l", "a.x + 1 = b.l + 1",
                        "upper(a.v) = upper(b.t)", "lower(a.s) = b.s", "concat(a.s, 'x') = concat(b.v, 'x')", "a.v = lower(b.v)", "a.s = lower(b.t)",
                        "a.m + 0.00m = b.m", "a.m * 2 = b.m * 2", "a.m + 0.5m = b.m + 0.50m", "dateadd('d', 1, a.ts) = dateadd('h', 24, b.ts)",
                        "nullif(a.x, 7) = nullif(b.x, 0)", "coalesce(a.x, 0) = b.x", "coalesce(a.x, 0) = coalesce(b.x, 7)"
                }) {
                    assertRows("SELECT a.id, b.id bid FROM a " + join + " a b ON " + condition);
                }
                for (String condition : new String[]{
                        "a.x + b.x = c.x * 2", "a.l + b.x = c.l * 2", "coalesce(a.l, b.x) = c.l", "coalesce(b.x, 0) = c.l", "concat(a.v, b.s) = concat(c.v, c.t)",
                        "coalesce(b.v, a.t) = c.s", "a.m + b.m = c.m * 2", "dateadd('d', b.id - a.id, a.ts) = c.ts", "nullif(a.x, b.id) = c.x"
                }) {
                    assertRows("SELECT a.id, b.id bid, c.id cid FROM a " + join + " a b ON a.id = b.id JOIN a c ON " + condition);
                    assertRows("SELECT a.id, b.id bid, c.id cid FROM a " + join + " a b ON a.id = b.id FULL JOIN a c ON " + condition);
                    assertRows("SELECT a.id, b.id bid, q.id cid FROM a " + join + " a b ON a.id = b.id JOIN LATERAL (SELECT id FROM a c WHERE " + condition + ") q",
                            "SELECT a.id, b.id bid, c.id cid FROM a " + join + " a b ON a.id = b.id JOIN a c ON " + condition);
                }
            }
        });
    }

    @Test
    public void testSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON a.x + 1 = c.z", "a.x + 1 = c.z");
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON b.y + 1 = c.z", "b.y + 1 = c.z");
            assertKeyed("SELECT a.id, b.id, c.id FROM a CROSS JOIN b CROSS JOIN c WHERE a.x * 2 = b.y AND b.y + 1 = c.z", "a.x * 2 = b.y");
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON a.x * 2 = c.z", "a.x * 2 = c.z");
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.x + 1 = c.z AND b.y - 1 = c.z", "a.k = b.k AND a.x + 1 = b.y - 1");
            assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x * 2 = b.y LEFT JOIN c ON a.x + 1 = c.z", "a.x + 1 = c.z");
            assertKeyed("SELECT a.id, b.id, c.id FROM a RIGHT JOIN b ON a.x * 2 = b.y JOIN c ON b.y + 1 = c.z", "b.y + 1 = c.z");
            assertKeyed("SELECT a.k, count() n, sum(b.y) s FROM a JOIN b ON a.x * 2 = b.y GROUP BY a.k", "a.x * 2 = b.y");
            assertKeyed("SELECT q.k, b.id FROM (SELECT k, sum(x) s FROM a GROUP BY k) q JOIN b ON q.s % 50 = b.y", "q.s % 50 = b.y");
        });
    }

    @Test
    public void testSideOfSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String first : JOINS) {
                for (String second : JOINS) {
                    final String from = "SELECT a.id, b.id, c.id FROM a " + first + " b ON a.k = b.k AND a.id > b.id + 40 " + second + " c ON ";
                    assertKeyed(from + "a.x + b.y = c.z", "a.x + b.y = c.z");
                    assertKeyed(from + "c.z * 2 = a.x - b.y", "a.x - b.y = c.z * 2");
                    assertKeyed(from + "a.x + b.y = c.z AND a.k = c.id", "a.x + b.y = c.z");
                    assertKeyed(from + "a.x + b.y = c.z AND a.id > c.id", "a.x + b.y = c.z");
                    assertKeyed(from + "coalesce(a.x, b.y) = c.z", "coalesce(a.x, b.y) = c.z");
                }
                // the step after it reads columns of every input
                assertKeyed("SELECT a.id, b.id, c.id, d.id did FROM a " + first + " b ON a.k = b.k AND a.id > b.id + 40 JOIN c ON a.x + b.y = c.z LEFT JOIN c d ON a.k + c.z = d.id",
                        "a.k + c.z = d.id");
            }
            assertKeyed("SELECT a.id, b.id, c.id FROM a, b, c WHERE a.k = b.k AND a.x + b.y = c.z AND a.id < 60", "a.x + b.y = c.z");
            assertKeyed("SELECT count() FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z", "Hash Join");
            assertKeyed("SELECT * FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z", "a.x + b.y = c.z");
            for (String hint : new String[]{"leading(a b c)", "leading(b a c)", "leading(c (a b))", "leading((a b) c)", "leading(a c b)"}) {
                assertRows("SELECT /*+ " + hint + " */ a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z");
            }
            // no side that a step may compute before it pairs the rows
            for (String condition : new String[]{"a.d + b.e = c.z", "a.x + b.y + rnd_int(0, 1, 0) = c.z", "(a.x * b.y)::DECIMAL(3, 0) = c.z", "a.x + b.y > c.z"}) {
                TestUtils.assertNotContains(plan("SELECT a.id, b.id, c.id FROM a CROSS JOIN b JOIN c ON " + condition), "Hash");
            }
            assertRows("SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.d + b.e = c.z");
        });
    }

    @Test
    public void testTemporalSteps() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{"ASOF", "LT"}) {
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + join + " JOIN tb u JOIN b ON t.id * 2 = b.y", "t.id * 2 = b.y");
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + join + " JOIN tb u JOIN b ON u.id * 2 = b.y", "u.id * 2 = b.y");
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + join + " JOIN tb u LEFT JOIN b ON u.id * 2 = b.y", "u.id * 2 = b.y");
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + join + " JOIN tb u JOIN b ON t.id - u.id = b.y", "t.id - u.id = b.y");
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + join + " JOIN tb u JOIN b ON coalesce(u.id, 3) = b.y", "coalesce(u.id, 3) = b.y");
            }
        });
    }

    @Test
    public void testUpdateFrom() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE ub AS (SELECT * FROM ta) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE ul AS (SELECT * FROM ta) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            update("UPDATE ub SET v = b.y FROM b WHERE ub.id * 2 = b.id");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            update("UPDATE ul SET v = b.y FROM b WHERE ul.id * 2 = b.id");
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, "ul"), rows(QueryEngine.LEGACY, "ub"));
        });
    }

    /**
     * Expects the join of the query to look its rows up by a key of the condition, and the rows of LEGACY.
     */
    private void assertKeyed(String sql, String condition) throws Exception {
        assertKeyed(sql, condition, sql);
    }

    private void assertKeyed(String sql, String condition, String reference) throws Exception {
        final String plan = plan(sql);
        TestUtils.assertContains(plan, condition);
        TestUtils.assertNotContains(plan, "Nested Loop");
        TestUtils.assertNotContains(plan, "Cross Join");
        assertRows(sql, reference);
    }

    private void assertRows(String sql) throws Exception {
        assertRows(sql, sql);
    }

    private void assertRows(String sql, String reference) throws Exception {
        TestUtils.assertEquals(sql, rows(QueryEngine.LEGACY, reference), rows(QueryEngine.BATCH, sql));
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE a AS (SELECT x::INT id, (CASE WHEN x % 11 = 0 THEN NULL ELSE x % 90 END)::INT x, (x % 10)::INT k, (x % 90)::DOUBLE d, "
                + "(CASE WHEN x % 20 = 5 THEN 'five' ELSE x::STRING END)::VARCHAR v FROM long_sequence(200))");
        execute("CREATE TABLE b AS (SELECT x::INT id, (CASE WHEN x % 13 = 0 THEN NULL ELSE x % 70 END)::INT y, (x % 12)::INT k, (x % 70)::DOUBLE e FROM long_sequence(150))");
        execute("CREATE TABLE c AS (SELECT x::INT id, (CASE WHEN x % 7 = 0 THEN NULL ELSE x - 1 END)::INT z FROM long_sequence(40))");
        execute("CREATE TABLE ta AS (SELECT x::INT id, x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tb AS (SELECT x::INT id, x v, (x * 3_000_000 - 500_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private String plan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        print(QueryEngine.BATCH, "EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void print(QueryEngine queryEngine, String sql, StringSink sink) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try {
            printSql(sql, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * The rows of the query under their header, sorted by their text.
     */
    private String rows(QueryEngine queryEngine, String sql) throws Exception {
        final StringSink sink = new StringSink();
        print(queryEngine, sql, sink);
        final String[] lines = sink.toString().split("\n", 2);
        return lines[0] + "\n" + lines[1].lines().sorted().collect(Collectors.joining("\n"));
    }

    /**
     * How deep the plan reads the table, in the levels that the operations of the plan are indented by.
     */
    private static int scanDepth(String plan, String table) {
        final Matcher scan = Pattern.compile("([^|]*)Table Scan +\\| " + table + " ").matcher(plan);
        Assert.assertTrue(plan, scan.find());
        return scan.group(1).length() / 2;
    }
}
