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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Plans that a statement holds several times: the batch engine computes a GROUP BY, or a join that only GROUP BYs read,
 * once for all of its consumers, in any part of the statement, a scalar sub-query included. Each shared query is
 * checked against an unshared batch plan (with zero shared reads) and/or independently computed expected rows; the plan
 * of the batch engine tells how many consumers read the rows of another copy.
 */
public class SubplanSharingTest extends AbstractBatchPlanTest {
    private static final String TOTALS = "WITH totals AS (SELECT shop, sum(amount) amount, count(*) rows, max(price) price FROM sales GROUP BY shop) ";

    @Test
    public void testAlternatives() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String alt1 = TOTALS + "SELECT shop, amount FROM totals WHERE amount = (SELECT max(amount) FROM totals) OR shop = 2 ORDER BY shop";
            assertShared(1, alt1);
            TestUtils.assertEquals("shop\tamount\n2\t2096\n", batchRows(alt1));
            assertShared(2, TOTALS + "SELECT shop, amount FROM totals WHERE (amount = (SELECT max(amount) FROM totals) OR price > (SELECT avg(price) FROM totals))"
                    + " AND rows > 3 ORDER BY shop");
            // a sub-query that holds nothing of the statement stays a sub-query
            assertShared(1, TOTALS + "SELECT shop, amount FROM totals WHERE amount = (SELECT max(amount) FROM totals) OR price > (SELECT avg(area) FROM shops) ORDER BY shop");
            // NOT is no comparison, so the sub-query runs on its own
            assertShared(0, TOTALS + "SELECT shop, amount FROM totals WHERE CASE WHEN amount = (SELECT max(amount) FROM totals) THEN shop = 2 ELSE true END ORDER BY shop");
        });
    }

    @Test
    public void testColumnsOfCopies() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // each copy reads other columns, under other names, in another order, or one twice
            assertShared(1, TOTALS + "SELECT a.shop, a.amount, b.rows FROM totals a JOIN totals b ON a.shop = b.shop ORDER BY 1");
            assertShared(1, TOTALS + "SELECT a.price, b.amount x, b.amount y, b.shop z FROM totals a JOIN totals b ON a.shop = b.shop ORDER BY z");
            assertShared(1, "SELECT a.s, a.m, b.m, b.s FROM (SELECT shop s, max(price) m FROM sales GROUP BY shop) a"
                    + " JOIN (SELECT max(price) m, shop s FROM sales GROUP BY shop) b ON a.s = b.s ORDER BY 1");
            assertShared(1, "SELECT a.s, a.m, b.k, b.m FROM (SELECT shop s, max(price) m, min(qty) FROM sales WHERE qty > 2 AND amount > 0 GROUP BY shop) a"
                    + " JOIN (SELECT x.shop k, max(x.price) m FROM (SELECT * FROM sales) x WHERE x.amount > 0 AND x.qty > 2 GROUP BY x.shop) b ON a.s = b.k ORDER BY 1");
            // the second copy has an aggregate that the first one lacks
            assertShared(0, "SELECT a.s, a.m, b.m, b.s FROM (SELECT shop s, max(price) m FROM sales GROUP BY shop) a"
                    + " JOIN (SELECT max(price) m, min(price), shop s FROM sales GROUP BY shop) b ON a.s = b.s ORDER BY 1, b.min");
        });
    }

    @Test
    public void testCommonTableExpressions() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertShared(1, TOTALS + "SELECT * FROM totals a JOIN totals b ON a.shop = b.shop ORDER BY 1");
            assertShared(1, TOTALS + "SELECT * FROM totals a LEFT JOIN totals b ON a.rows::INT - 40 = b.shop ORDER BY 1, 5");
            assertShared(1, TOTALS + "SELECT * FROM totals a FULL JOIN totals b ON a.rows::INT - 40 = b.shop ORDER BY 1, 5");
            assertShared(1, TOTALS + "SELECT * FROM totals a CROSS JOIN totals b ORDER BY 1, 5");
            assertShared(2, TOTALS + "SELECT * FROM totals a JOIN totals b ON a.shop = b.shop JOIN totals c ON a.amount = c.amount ORDER BY 1, 5, 9");
            // only the batch engine joins the rows of these sub-queries
            final String shop23 = """
                    shop\tamount\trows\tprice
                    2\t2096\t43\t7.5
                    3\t1999\t43\t7.5
                    """;
            assertShared(1, TOTALS + "SELECT * FROM totals WHERE shop IN (SELECT rows::INT - 40 FROM totals) ORDER BY 1", shop23);
            assertShared(1, TOTALS + "SELECT * FROM totals WHERE shop NOT IN (SELECT rows::INT - 40 FROM totals) ORDER BY 1", """
                    shop\tamount\trows\tprice
                    null\t2010\t43\t7.5
                    0\t1886\t42\t7.5
                    1\t1991\t43\t7.5
                    4\t1841\t43\t7.5
                    5\t2023\t43\t7.5
                    """);
            // the join keys on the value of the other copy's rows and does not read its own copy once more
            assertShared(1, TOTALS + "SELECT t.* FROM totals t WHERE EXISTS (SELECT 1 FROM totals WHERE rows::INT - 40 = t.shop) ORDER BY 1", shop23);
            for (String operation : new String[]{"UNION ALL", "UNION", "EXCEPT", "INTERSECT", "EXCEPT ALL", "INTERSECT ALL"}) {
                assertShared(1, TOTALS + "SELECT * FROM (SELECT shop, amount FROM totals WHERE rows > 3 " + operation + " SELECT shop, amount FROM totals) ORDER BY 1, 2");
            }
            // the copy that stays is in a part of the plan that no row reaches
            assertShared(1, TOTALS + "SELECT a.shop, a.amount FROM (SELECT * FROM shops WHERE area < 0) o CROSS JOIN totals a UNION ALL SELECT shop, amount FROM totals ORDER BY 1");
            assertShared(1, TOTALS + "SELECT * FROM (SELECT shop, amount FROM totals LIMIT 0) UNION ALL SELECT shop, amount FROM totals ORDER BY 1");
            // one copy inside of another plan of any kind
            assertShared(1, TOTALS + "SELECT a.shop, b.n FROM totals a JOIN (SELECT rows, count(*) n FROM (SELECT * FROM totals ORDER BY amount LIMIT 4) GROUP BY rows) b"
                    + " ON a.rows = b.rows ORDER BY 1");
            assertShared(1, TOTALS + "SELECT a.shop, b.r FROM totals a JOIN (SELECT shop, row_number() OVER (ORDER BY amount) r FROM totals) b ON a.shop = b.shop ORDER BY 1");
            assertShared(1, TOTALS + "SELECT DISTINCT rows FROM totals WHERE rows IN (SELECT DISTINCT rows FROM totals WHERE amount > 0) ORDER BY 1",
                    "rows\n42\n43\n");
        });
    }

    @Test
    public void testConditionThatMayFail() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, d DECIMAL(10, 2), z DECIMAL(10, 2))");
            execute("INSERT INTO t VALUES (1, 10.00m, 1.00m), (2, 20.00m, 2.00m), (3, 5.00m, 0.00m), (4, 5.00m, 0.00m)");
            final String sums = "WITH sums AS (SELECT k, sum(d) d, sum(z) z FROM t GROUP BY k) ";
            // the division fails for each row that the comparison drops, so it stays behind it
            assertShared(1, sums + "SELECT k FROM sums WHERE d >= (SELECT avg(d) FROM sums) AND d / z > 1.00m ORDER BY k", "k\n1\n2\n");
            assertShared(1, sums + "SELECT s.k FROM sums s JOIN shops o ON s.k = o.shop WHERE s.d + o.shop > (SELECT avg(d) FROM sums) AND s.d / (s.z + o.shop - s.k) > 1.00m ORDER BY k",
                    "k\n1\n2\n", "CREATE TABLE shops AS (SELECT x::INT shop FROM long_sequence(4))");
        });
    }

    @Test
    public void testDifferentInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // rows that a table function returns
            final String numbers = "SELECT x % 5 k, sum(x) s FROM long_sequence(100) GROUP BY k";
            final String numbersJoin = "SELECT * FROM (" + numbers + ") a JOIN (" + numbers + ") b ON a.k = b.k ORDER BY 1";
            assertShared(1, numbersJoin);
            TestUtils.assertEquals("""
                    k\ts\tk1\ts1
                    0\t1050\t0\t1050
                    1\t970\t1\t970
                    2\t990\t2\t990
                    3\t1010\t3\t1010
                    4\t1030\t4\t1030
                    """, batchRows(numbersJoin));
            assertShared(0, "SELECT * FROM (" + numbers + ") a JOIN (" + numbers.replace("100", "101") + ") b ON a.k = b.k ORDER BY 1");
            // rows of a set operation, whose copies differ in the operation, in the columns, or in the table of one branch
            final String union = "SELECT shop, count(*) c FROM (SELECT shop, qty FROM sales UNION SELECT shop, region FROM shops) GROUP BY shop";
            assertShared(1, "SELECT * FROM (" + union + ") a JOIN (" + union + ") b ON a.shop = b.shop ORDER BY 1");
            for (String[] change : new String[][]{{"UNION", "UNION ALL"}, {"UNION", "EXCEPT"}, {"region", "area::INT region"}, {"qty FROM sales", "id FROM sales"}, {"shops", "sales2"}}) {
                final String other = union.replace(change[0], change[1]).replace("region FROM sales2", "id FROM sales2");
                assertShared(0, "SELECT * FROM (" + union + ") a JOIN (" + other + ") b ON a.shop = b.shop ORDER BY 1");
            }
            // grouping sets, as many of them or not
            final String sets = "SELECT shop, qty, count(*) c FROM sales GROUP BY GROUPING SETS ((shop), (qty))";
            for (String other : new String[]{"GROUPING SETS ((shop), (shop, qty))", "GROUPING SETS ((shop), (qty), ())", "ROLLUP (shop, qty)", "shop, qty"}) {
                assertShared(0, "SELECT count(*), sum(a.shop), sum(b.qty) FROM (" + sets + ") a JOIN (" + sets.substring(0, sets.indexOf("GROUPING")) + other + ") b ON a.c = b.c");
            }
            // a table read through a view needs the permissions of the view
            execute("CREATE VIEW totals_view AS (SELECT shop, max(qty) m FROM sales GROUP BY shop)");
            assertShared(0, "SELECT * FROM (SELECT shop, max(qty) m FROM sales GROUP BY shop) a JOIN totals_view b ON a.shop = b.shop ORDER BY 1");
            // a GROUP BY over the rows of a DISTINCT
            final String distinct = "SELECT shop, count(*) c FROM (SELECT DISTINCT shop, row_number() OVER (PARTITION BY shop ORDER BY id) r FROM sales) GROUP BY shop";
            assertShared(1, "SELECT * FROM (" + distinct + ") a JOIN (" + distinct + ") b ON a.shop = b.shop ORDER BY 1");
            assertShared(0, "SELECT * FROM (" + distinct + ") a JOIN (" + distinct.replace("DISTINCT ", "") + ") b ON a.shop = b.shop ORDER BY 1");
            // the keys of a join in any order, one of them in the other join alone, and other columns of a computed one
            final String keyed = "SELECT s.shop, count(*) c FROM sales s JOIN shops p ON s.shop = p.shop AND s.qty = p.region GROUP BY s.shop";
            final String reversed = keyed.replace("s.shop = p.shop AND s.qty = p.region", "s.qty = p.region AND s.shop = p.shop");
            final String single = keyed.replace(" AND s.qty = p.region", "");
            assertShared(1, "SELECT * FROM (" + keyed + ") a JOIN (" + reversed + ") b ON a.shop = b.shop ORDER BY 1");
            assertShared(0, "SELECT * FROM (" + keyed + ") a JOIN (" + single + ") b ON a.shop = b.shop ORDER BY 1");
            assertShared(0, "SELECT * FROM (" + single + ") a JOIN (" + keyed + ") b ON a.shop = b.shop ORDER BY 1");
            final String computed = "SELECT s, count(*) c FROM (SELECT shop + 1 s, qty + 1 q FROM sales LIMIT 50) GROUP BY s";
            assertShared(0, "SELECT * FROM (" + computed + ") a JOIN (" + computed.replace("shop + 1", "shop + 2") + ") b ON a.s = b.s ORDER BY 1");
            // the sides of an equality in any order
            assertShared(1, "SELECT * FROM (SELECT item, count(*) c FROM sales WHERE shop = qty GROUP BY item) a JOIN (SELECT item, count(*) c FROM sales WHERE qty = shop GROUP BY item) b"
                    + " ON a.item = b.item ORDER BY 1");
        });
    }

    @Test
    public void testDifferentPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String join = "SELECT * FROM (SELECT shop, sum(amount) amount FROM sales WHERE qty > 2 GROUP BY shop) a JOIN ";
            final String end = " b ON a.shop = b.shop ORDER BY 1";
            assertShared(1, join + "(SELECT shop, sum(amount) amount FROM sales WHERE qty > 2 GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT shop, sum(amount) amount FROM sales WHERE qty > 3 GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT shop, sum(amount) amount FROM sales GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT shop, sum(amount) amount FROM sales WHERE qty > 2 AND shop > 1 GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT shop, sum(qty) amount FROM sales WHERE qty > 2 GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT qty shop, sum(amount) amount FROM sales WHERE qty > 2 GROUP BY qty)" + end);
            assertShared(0, join + "(SELECT shop, item, sum(amount) amount FROM sales WHERE qty > 2 GROUP BY shop, item)" + end + ", 4");
            assertShared(0, join + "(SELECT shop, sum(amount) amount FROM sales2 WHERE qty > 2 GROUP BY shop)" + end);
            assertShared(0, join + "(SELECT shop, amount FROM (SELECT DISTINCT shop, amount FROM sales WHERE qty > 2))" + end + ", 4");
            // DISTINCT over other columns
            assertShared(1, "SELECT * FROM (SELECT count(*) c FROM (SELECT DISTINCT shop, item FROM sales)) a JOIN (SELECT count(*) c FROM (SELECT DISTINCT shop, item FROM sales)) b ON a.c = b.c");
            assertShared(0, "SELECT * FROM (SELECT count(*) c FROM (SELECT DISTINCT shop, item FROM sales)) a CROSS JOIN (SELECT count(*) c FROM (SELECT DISTINCT shop FROM sales)) b");
        });
    }

    @Test
    public void testEmptyTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("TRUNCATE TABLE sales");
            assertShared(1, TOTALS + "SELECT count(*) FROM totals a JOIN totals b ON a.shop = b.shop", "count\n0\n");
            assertShared(1, TOTALS + "SELECT count(*) FROM totals WHERE amount = (SELECT max(amount) FROM totals)", "count\n0\n");
            assertShared(1, "WITH t AS (SELECT sum(amount) a FROM sales) SELECT * FROM t WHERE a = (SELECT a FROM t)", "a\nnull\n");
            assertShared(1, "WITH t AS (SELECT sum(amount) a FROM sales) SELECT * FROM t WHERE a != (SELECT a FROM t)", "a\n");
            assertShared(1, "WITH t AS (SELECT sum(amount) a FROM sales) SELECT * FROM t WHERE a > (SELECT a FROM t)", "a\n");
        });
    }

    @Test
    public void testGroupingShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String grouping : new String[]{
                    "shop, item", "item", "shop + 1, qty", "sold", "cost", "ROLLUP(shop, item)", "CUBE(shop, qty)", "GROUPING SETS ((shop), (item), ())", "id % 5"
            }) {
                final String groups = "SELECT count(*) c, sum(price) p, min(name) n, first(amount) f, avg(cost) a FROM (SELECT s.*, s.item::VARCHAR name FROM sales s) GROUP BY " + grouping;
                assertShared(1, "SELECT count(*), sum(a.c), sum(b.p), min(a.n), max(b.f) FROM (" + groups + ") a JOIN (" + groups + ") b ON a.c = b.c AND a.f = b.f");
            }
            // no key at all
            assertShared(1, "SELECT * FROM (SELECT max(price) m, count(*) c FROM sales WHERE qty > 1) a JOIN (SELECT max(price) m FROM sales WHERE qty > 1) b ON a.m = b.m");
        });
    }

    @Test
    public void testGroupsByTimeAreNotShared() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // these may leave the GROUP BY one by one, in the order of the rows
            assertShared(0, "WITH t AS (SELECT ts, sum(amount) a FROM sales SAMPLE BY 1h) SELECT count(*), sum(x.a), sum(y.a) FROM t x JOIN t y ON x.ts = y.ts",
                    "count\tsum\tsum1\n50\t13846\t13846\n");
            assertShared(0, "WITH t AS (SELECT ts, sum(amount) a FROM sales GROUP BY ts) SELECT count(*), sum(x.a), sum(y.a) FROM t x JOIN t y ON x.ts = y.ts",
                    "count\tsum\tsum1\n300\t13846\t13846\n");
            assertShared(0, "WITH t AS (SELECT timestamp_floor('1h', ts) h, sum(amount) a FROM sales GROUP BY h) SELECT count(*), sum(x.a), sum(y.a) FROM t x JOIN t y ON x.h = y.h",
                    "count\tsum\tsum1\n50\t13846\t13846\n");
            assertShared(0, "WITH t AS (SELECT day_of_week(ts) d, sum(amount) a FROM sales GROUP BY d) SELECT count(*), sum(x.a), sum(y.a) FROM t x JOIN t y ON x.d = y.d",
                    "count\tsum\tsum1\n3\t13846\t13846\n");
        });
    }

    @Test
    public void testGroupsOverOperators() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the inputs of a group differ in one part of their operator
            final String[][] groups = {
                    {
                            "SELECT * FROM sales ORDER BY id LIMIT 40", "SELECT * FROM sales ORDER BY id DESC LIMIT 40", "SELECT * FROM sales ORDER BY id LIMIT 50",
                            "SELECT * FROM sales ORDER BY amount, id LIMIT 40", "SELECT * FROM sales ORDER BY amount NULLS LAST, id LIMIT 40", "SELECT * FROM sales ORDER BY id LIMIT 5, 40"
                    },
                    {
                            "SELECT * FROM sales LATEST ON ts PARTITION BY item", "SELECT * FROM sales LATEST ON ts PARTITION BY shop", "SELECT * FROM sales LATEST ON ts PARTITION BY item, shop",
                            "SELECT * FROM (SELECT * FROM sales WHERE qty > 2) LATEST ON ts PARTITION BY item"
                    },
                    {
                            "SELECT shop, sum(amount) OVER (PARTITION BY shop ORDER BY id) amount FROM sales", "SELECT shop, sum(amount) OVER (PARTITION BY item ORDER BY id) amount FROM sales",
                            "SELECT shop, sum(amount) OVER (PARTITION BY shop ORDER BY id DESC) amount FROM sales", "SELECT shop, sum(amount) OVER (PARTITION BY shop ORDER BY id ROWS 3 PRECEDING) amount FROM sales",
                            "SELECT shop, max(amount) OVER (PARTITION BY shop ORDER BY id) amount FROM sales"
                    },
                    {
                            "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(NULL)", "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(PREV)",
                            "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(1)", "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(2)",
                            "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 6h FILL(1)", "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FROM '2023-12-31' FILL(1)",
                            "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FROM '2023-12-31' TO '2024-01-08' FILL(1)", "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(LINEAR)",
                            "SELECT ts, shop, sum(amount) amount FROM sales SAMPLE BY 5h FILL(1) ALIGN TO CALENDAR WITH OFFSET '01:00'"
                    },
            };
            for (String[] inputs : groups) {
                for (int i = 0; i < inputs.length; i++) {
                    for (int j = 0; j <= i; j++) {
                        final String sql = "WITH a AS (SELECT shop, sum(amount) v, count(*) c FROM (" + inputs[i] + ") GROUP BY shop),"
                                + " b AS (SELECT shop, sum(amount) v, count(*) c FROM (" + inputs[j] + ") GROUP BY shop)"
                                + " SELECT a.shop, a.v, a.c, b.v bv, b.c bc FROM a JOIN b ON a.shop = b.shop ORDER BY a.shop";
                        final String unshared = "WITH a AS (SELECT shop, sum(amount) v, count(*) c FROM (" + inputs[i] + ") GROUP BY shop),"
                                + " b AS (SELECT shop, sum(amount) v, count(*) c FROM (" + inputs[j].replace("FROM sales", "FROM sales2") + ") GROUP BY shop)"
                                + " SELECT a.shop, a.v, a.c, b.v bv, b.c bc FROM a JOIN b ON a.shop = b.shop ORDER BY a.shop";
                        assertReads(0, unshared);
                        assertShared(i == j ? 1 : 0, sql, batchRows(unshared));
                    }
                }
            }
        });
    }

    @Test
    public void testJoinedRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String from = " FROM sales s JOIN shops o ON s.shop = o.shop WHERE o.region = 1";
            // two GROUP BYs over the rows of one join
            assertShared(1, "SELECT s.item, sum(s.cost) v" + from + " GROUP BY s.item HAVING sum(s.cost) > (SELECT sum(s.cost) * 0.02m" + from + ") ORDER BY v DESC, 1");
            assertShared(1, "SELECT * FROM (SELECT s.item, sum(s.amount) v" + from + " GROUP BY s.item) a JOIN (SELECT max(s.amount * o.area) m, count(*) c" + from + ") b ON a.v < b.m ORDER BY 1");
            assertShared(1, "SELECT s.item k, sum(s.amount) v" + from + " GROUP BY s.item UNION ALL SELECT o.name, count(*)" + from + " GROUP BY o.name ORDER BY 1, 2");
            assertShared(2, "SELECT s.item, sum(s.amount) v" + from + " GROUP BY s.item HAVING sum(s.amount) > (SELECT avg(s.amount)" + from + ")"
                    + " AND sum(s.amount) > (SELECT min(s.amount)" + from + ") ORDER BY 1");
            final String outer = " FROM shops o LEFT JOIN sales s ON s.shop = o.shop AND s.qty > 2";
            assertShared(1, "SELECT o.name, sum(s.amount) v, count(s.id) c" + outer + " GROUP BY o.name HAVING count(s.id) >= (SELECT count(*)::DOUBLE / 10" + outer + ") ORDER BY 1");
            // a GROUP BY that reads its rows in order does not share the join itself, though equal filtered hash-build inputs share
            final String orderedJoin = "SELECT * FROM (SELECT s.item, first(s.amount) v" + from + " GROUP BY s.item) a JOIN (SELECT count(*) c, last(s.id) l" + from + ") b ON a.v <> b.c ORDER BY 1";
            assertShared(1, orderedJoin);
            Assert.assertEquals(2, explain(QueryEngine.BATCH, orderedJoin).split("Hash Join", -1).length - 1);
            assertShared(0, "SELECT s.item, sum(s.amount) v" + from + " AND s.amount > (SELECT avg(s.amount)" + from + ") GROUP BY s.item ORDER BY 1");
            assertShared(0, "SELECT s.item, sum(s.amount) v" + from + " GROUP BY s.item HAVING sum(s.amount) > (SELECT avg(s.amount) FROM sales s JOIN shops o ON s.qty = o.shop WHERE o.region = 1) ORDER BY 1");
            assertShared(0, "SELECT s.item, sum(s.amount) v" + from + " GROUP BY s.item HAVING sum(s.amount) > (SELECT avg(s.amount) FROM sales s LEFT JOIN shops o ON s.shop = o.shop AND o.region = 1) ORDER BY 1");
            // rows that anything else reads do not share the join itself, though equal filtered hash-build inputs share
            final String limitedJoin = "SELECT count(*) FROM (SELECT s.id" + from + " ORDER BY s.id LIMIT 5) a JOIN (SELECT s.id" + from + " ORDER BY s.id LIMIT 7) b ON a.id = b.id";
            assertShared(1, limitedJoin, "count\n5\n");
            Assert.assertEquals(3, explain(QueryEngine.BATCH, limitedJoin).split("Hash Join", -1).length - 1);
        });
    }

    @Test
    public void testHintedBuildSides() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the hints give both copies one order of joins, as the LEFT JOIN allows no other, but not one build side
            final String sums = "o.region, sum(s.amount) a FROM sales s LEFT JOIN shops o ON s.shop = o.shop GROUP BY o.region";
            final String expectedRegions = """
                    region\ta\tb
                    null\t3864\t3864
                    1\t7991\t7991
                    2\t1991\t1991
                    """;
            final String[][] hints = {{"s o", "s o", "1"}, {"o s", "o s", "1"}, {"s o", "o s", "0"}, {"o s", "s o", "0"}, {"o s", "", "1"}, {"", "o s", "1"}};
            for (String[] pair : hints) {
                final String[] copies = new String[2];
                for (int i = 0; i < 2; i++) {
                    copies[i] = "(SELECT " + (pair[i].isEmpty() ? "" : "/*+ leading(" + pair[i] + ") */ ") + sums + ")";
                }
                final String sql = "SELECT p.region, p.a, q.a b FROM " + copies[0] + " p JOIN " + copies[1] + " q ON p.region = q.region ORDER BY 1";
                assertShared(Integer.parseInt(pair[2]), sql, expectedRegions);
                final String plan = explain(QueryEngine.BATCH, sql);
                TestUtils.assertNotContains(plan, " ignored: ");
                // the shared copy builds the side that either hint names
                Assert.assertEquals(plan, pair[0].equals("o s") || pair[1].equals("o s"), plan.contains("Hash Right Join"));
            }
        });
    }

    @Test
    public void testLegacyEngine() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String plan = explain(QueryEngine.LEGACY, TOTALS + "SELECT a.shop, b.amount FROM totals a JOIN totals b ON a.shop = b.shop WHERE a.amount > (SELECT avg(amount) FROM totals)");
            Assert.assertEquals(plan, 3, plan.split("table: sales|on: sales", -1).length - 1);
            Assert.assertFalse(plan, plan.contains("Shared"));
        });
    }

    @Test
    public void testNestedPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the largest plan that repeats is the one to share, and what stays may share a part of it
            final String perItem = "SELECT item, sum(amount) a FROM sales GROUP BY item, shop";
            assertShared(1, "WITH i AS (" + perItem + "), t AS (SELECT item, max(a) m FROM i GROUP BY item) SELECT * FROM t x JOIN t y ON x.m = y.m ORDER BY 1");
            assertShared(2, "WITH i AS (" + perItem + "), t AS (SELECT item, max(a) m FROM i GROUP BY item)"
                    + " SELECT x.item, y.m, z.n FROM t x JOIN t y ON x.m = y.m JOIN (SELECT item, count(*) n FROM i GROUP BY item) z ON x.item = z.item ORDER BY 1");
            // a sub-query that shares a plan of its own with the statement
            assertShared(2, "WITH t AS (SELECT shop, sum(amount) a FROM sales GROUP BY shop) SELECT * FROM t WHERE a > (SELECT avg(x.a + y.a) / 3 FROM t x JOIN t y ON x.shop = y.shop) ORDER BY 1");
            // at any depth, in any part
            assertShared(1, "SELECT * FROM (" + TOTALS + "SELECT shop, amount FROM (SELECT * FROM totals WHERE amount >= (SELECT max(amount) FROM totals)) UNION ALL SELECT shop, area FROM shops) ORDER BY 1, 2");
            assertShared(1, "SELECT o.name, x.amount FROM shops o LEFT JOIN (" + TOTALS + "SELECT shop, amount FROM totals WHERE amount >= (SELECT avg(amount) FROM totals)) x ON o.shop = x.shop ORDER BY 1, 2");
            final String best = TOTALS + "SELECT shop FROM totals WHERE amount >= (SELECT avg(amount) FROM totals)";
            assertShared(1, "SELECT name FROM shops WHERE shop IN (" + best + ") ORDER BY 1", """
                    name
                    b
                    c
                    d
                    n
                    """);
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertBatchPlan(TOTALS + "SELECT shop, amount FROM totals WHERE amount = (SELECT max(amount) FROM totals) ORDER BY shop", """
                    -----------------------------------------------------
                    | Id | Operation                  | Table | Workers |
                    -----------------------------------------------------
                    |  0 | Sort                       |       |       1 |
                    |  1 | └─Projection               |       |       1 |
                    |* 2 |   └─Filter                 |       |       1 |
                    |  3 |     └─Cross Join           |       |       1 |
                    |  4 |       ├─Shared Result #1   |       |       1 |
                    |  5 |       │ └─Group By         |       |       1 |
                    |  6 |       │   └─Table Scan     | sales |       1 |
                    |  7 |       └─Build              |       |       1 |
                    |  8 |         └─Group By         |       |       1 |
                    |  9 |           └─Shared Read #1 |       |       1 |
                    -----------------------------------------------------
                    
                      0 - keys: [shop]
                      1 - columns: [shop, amount]
                      2 - filter: amount = scalar.max
                      4 - rows: stored for 2 readers
                      5 - keys: [shop]
                          values: [sum(amount) AS amount]
                      8 - values: [max(amount)]
                    """);
        });
    }

    @Test
    public void testRandomValuesAreNotShared() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertReads(0, "WITH t AS (SELECT shop, sum(rnd_double()) r FROM sales GROUP BY shop) SELECT * FROM t a JOIN t b ON a.shop = b.shop");
            assertReads(0, "WITH t AS (SELECT shop, count(*) r FROM sales WHERE rnd_boolean() GROUP BY shop) SELECT * FROM t a JOIN t b ON a.shop = b.shop");
            assertReads(1, "WITH t AS (SELECT shop, count(*) r FROM sales WHERE ts < now() GROUP BY shop) SELECT * FROM t a JOIN t b ON a.shop = b.shop");
        });
    }

    @Test
    public void testScalarSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertShared(1, TOTALS + "SELECT shop, amount FROM totals WHERE amount = (SELECT max(amount) FROM totals) ORDER BY shop");
            assertShared(1, TOTALS + "SELECT o.name, t.amount FROM shops o JOIN totals t ON o.shop = t.shop WHERE t.amount = (SELECT max(amount) FROM totals) ORDER BY 1");
            // a condition of the join
            assertShared(1, TOTALS + "SELECT o.name, t.amount FROM shops o JOIN totals t ON o.shop = t.shop WHERE t.amount + o.area > (SELECT avg(amount) FROM totals) ORDER BY 1");
            assertShared(1, TOTALS + "SELECT o.name, t.amount, p.name FROM shops o JOIN totals t ON o.shop = t.shop LEFT JOIN shops p ON t.rows::INT - 40 = p.shop"
                    + " WHERE t.amount + o.area > (SELECT avg(amount) FROM totals) ORDER BY 1, 3");
            // the statement groups only the sales of the shops that the condition keeps
            assertShared(0, TOTALS + "SELECT o.name, t.amount FROM shops o JOIN totals t ON o.shop = t.shop WHERE t.amount + o.area > (SELECT avg(amount) FROM totals)"
                    + " AND o.name <> 'x' ORDER BY 1");
            assertShared(1, TOTALS + "SELECT o.name, t.amount FROM shops o LEFT JOIN totals t ON o.shop = t.shop WHERE coalesce(t.amount, 1) + o.area > (SELECT avg(amount) FROM totals) ORDER BY 1");
            // the consumers of the filtered rows: a window, DISTINCT, a set operation, a GROUP BY, ORDER BY with LIMIT, a cast
            final String filtered = "(SELECT shop, amount FROM totals WHERE amount >= (SELECT avg(amount) FROM totals))";
            assertShared(1, TOTALS + "SELECT shop, row_number() OVER (ORDER BY amount) FROM " + filtered + " ORDER BY shop");
            assertShared(1, TOTALS + "SELECT DISTINCT shop > 2 b FROM " + filtered + " ORDER BY b");
            assertShared(1, TOTALS + "SELECT * FROM (SELECT * FROM " + filtered + " UNION SELECT shop, area FROM shops) ORDER BY 1, 2");
            assertShared(1, TOTALS + "SELECT count(*), sum(amount) FROM " + filtered);
            assertShared(1, TOTALS + "SELECT * FROM " + filtered + " ORDER BY amount DESC, shop LIMIT 2");
            assertShared(1, TOTALS + "SELECT * FROM " + filtered + " ORDER BY amount DESC, shop LIMIT -1");
            // two sub-queries, each on a part of its own
            assertShared(2, TOTALS + "SELECT * FROM totals WHERE amount >= (SELECT avg(amount) FROM totals) AND price < (SELECT max(price) FROM totals) ORDER BY shop");
            // the sub-queries share a plan that the statement itself does not hold
            assertShared(1, TOTALS + "SELECT name FROM shops WHERE area > (SELECT min(amount) FROM totals) AND area < (SELECT max(amount) FROM totals) ORDER BY 1");
        });
    }

    @Test
    public void testScalarSubqueriesOfOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String condition = " WHERE a.amount >= (SELECT min(amount) FROM totals)";
            for (String join : new String[]{"RIGHT", "FULL"}) {
                // the join returns the shops without an area too
                final String joined = "SELECT a.shop, o.name, b.rows FROM totals a " + join + " JOIN shops o ON o.shop = a.shop AND o.area > 100 ";
                assertShared(2, TOTALS + joined + "JOIN totals b ON b.shop = a.shop" + condition + " ORDER BY 1, 2, 3");
                assertShared(2, TOTALS + joined + "LEFT JOIN totals b ON b.shop = a.shop" + condition + " ORDER BY 1, 2, 3");
                // the optimiser moves the table that no key joins past the outer join
                final String crossed = "SELECT a.shop, o.name, b.rows FROM totals a CROSS JOIN totals b " + join + " JOIN shops o ON o.shop = a.shop ";
                assertShared(1, TOTALS + crossed + "WHERE a.amount >= (SELECT min(amount) FROM totals) OR a.amount IS NULL ORDER BY 1, 2, 3");
                assertShared(2, TOTALS + crossed + "WHERE b.amount + a.amount >= (SELECT min(amount) FROM totals) OR b.amount IS NULL ORDER BY 1, 2, 3");
            }
        });
    }

    @Test
    public void testScalarSubqueriesThatRunOnTheirOwn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // any of these may have no row
            assertShared(0, TOTALS + "SELECT shop FROM totals WHERE amount = (SELECT max(amount) m FROM totals HAVING max(amount) > 0) ORDER BY shop");
            assertShared(0, TOTALS + "SELECT shop FROM totals WHERE amount = (SELECT amount FROM totals ORDER BY amount DESC LIMIT 1) ORDER BY shop");
            assertShared(0, TOTALS + "SELECT shop FROM totals WHERE amount = (SELECT max(amount) FROM totals LIMIT 1) ORDER BY shop");
            // the range of the designated timestamp selects partitions
            assertShared(0, "SELECT count(*) FROM (SELECT ts, amount FROM sales WHERE ts > (SELECT max(ts) - 7_200_000_000L FROM (SELECT shop, max(ts) ts FROM sales GROUP BY shop))) a"
                    + " CROSS JOIN (SELECT count(*) FROM (SELECT shop, max(ts) ts FROM sales GROUP BY shop)) b");
            // the sub-query filters the groups, which are no longer the same
            assertShared(0, TOTALS + "SELECT shop FROM totals WHERE amount > (SELECT avg(amount) FROM totals WHERE shop > 2) ORDER BY shop");
            // a time-series join needs its rows in the order of their time
            assertShared(0, "WITH t AS (SELECT shop, sum(amount) a FROM sales GROUP BY shop) SELECT count(*) FROM sales s ASOF JOIN sales2 r JOIN t ON s.shop = t.shop"
                    + " WHERE s.amount + r.amount > (SELECT avg(a) FROM t)");
        });
    }

    @Test
    public void testScalarTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String[] type : new String[][]{
                    // the value to compare, the column that both copies compute, the value of the sub-query, and whether it joins the plan
                    {"v", "max(qty)", "max(v)", "1"},
                    {"v", "max(qty)", "avg(v)", "1"},
                    {"v", "max(qty)", "count(v)", "1"},
                    {"v::LONG", "max(qty)", "max(v)", "1"},
                    {"v::DOUBLE", "max(qty)", "max(v)", "1"},
                    {"v::SHORT", "max(qty)", "max(v)", "1"},
                    {"v", "max(amount)", "max(v)", "1"},
                    {"v", "max(amount)", "avg(v)", "1"},
                    {"v", "max(amount)", "max(v)::FLOAT", "1"},
                    {"v::DOUBLE", "max(amount)", "max(v)", "1"},
                    {"v", "max(price)", "max(v)", "1"},
                    {"v", "max(price)", "count(v)", "1"},
                    {"v", "sum(price)", "avg(v)", "1"},
                    {"v", "max(cost)", "max(v)", "1"},
                    {"v", "max(ts)", "max(v)", "1"},
                    {"v", "first(ratio)", "max(v)::FLOAT", "1"},
                    {"v", "max(ratio)", "avg(v)", "1"},
                    {"v::DOUBLE", "max(ratio)", "max(v)", "1"},
                    {"v", "max(item::VARCHAR)", "max(v)", "0"}
            }) {
                for (String operator : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                    final String groups = "WITH t AS (SELECT shop, " + type[1] + " v FROM sales WHERE qty <> 9 GROUP BY shop) ";
                    final int reads = Integer.parseInt(type[3]);
                    assertShared(reads, groups + "SELECT * FROM t WHERE " + type[0] + ' ' + operator + " (SELECT " + type[2] + " FROM t) ORDER BY 1");
                    assertShared(reads, groups + "SELECT * FROM t WHERE (SELECT " + type[2] + " FROM t) " + operator + ' ' + type[0] + " ORDER BY 1");
                    // no row has a value
                    assertShared(reads, groups + "SELECT * FROM t WHERE " + type[0] + ' ' + operator + " (SELECT " + type[2] + " FROM t WHERE v IS NULL) ORDER BY 1");
                }
            }
            assertShared(1, "WITH t AS (SELECT shop, count(*) > 5 v FROM sales GROUP BY shop) SELECT * FROM t WHERE v = (SELECT max(shop) > 2 FROM t) ORDER BY 1");
        });
    }

    @Test
    public void testScalarOfSeveralComparisons() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String average = "(SELECT avg(amount) FROM totals)";
            // one condition reads the value twice, and joins one row
            assertShared(1, TOTALS + "SELECT * FROM totals WHERE amount > " + average + " OR amount * 2 < " + average + " ORDER BY 1");
            // each further condition reads the row that the first one joined
            assertShared(3, TOTALS + "SELECT * FROM (SELECT * FROM totals WHERE amount > " + average + ") a"
                    + " JOIN (SELECT * FROM totals WHERE amount * 1.5 > " + average + ") b ON a.shop = b.shop ORDER BY 1");
            assertShared(5, TOTALS + "SELECT * FROM (SELECT * FROM totals WHERE amount > " + average + ") a"
                    + " JOIN (SELECT * FROM totals WHERE amount * 1.5 > " + average + ") b ON a.shop = b.shop"
                    + " JOIN (SELECT * FROM totals WHERE amount * 2 > " + average + ") c ON a.shop = c.shop ORDER BY 1");
            // the value is an expression of the row, or a column of another name
            final String scaled = "(SELECT 0.5 * m + 1 FROM (SELECT max(amount) m, min(price) FROM totals))";
            assertShared(3, TOTALS + "SELECT * FROM (SELECT * FROM totals WHERE amount > " + scaled + ") a"
                    + " JOIN (SELECT * FROM totals WHERE amount * 1.5 > " + scaled + ") b ON a.shop = b.shop ORDER BY 1");
            final String renamed = "(SELECT m FROM (SELECT min(price), max(amount) m FROM totals))";
            assertShared(3, TOTALS + "SELECT * FROM (SELECT * FROM totals WHERE amount >= " + renamed + ") a"
                    + " JOIN (SELECT * FROM totals WHERE amount * 2 >= " + renamed + ") b ON a.shop = b.shop ORDER BY 1");
            // a sub-query that also selects the partitions that a scan reads stays apart, and both read its value
            final String first = "(SELECT min(latest) FROM lasts)";
            assertShared(0, "WITH lasts AS (SELECT shop, max(ts) latest FROM sales GROUP BY shop) SELECT * FROM (SELECT * FROM lasts WHERE latest > " + first + ") a"
                    + " JOIN (SELECT shop, count(*) rows FROM sales WHERE ts >= " + first + " GROUP BY shop) b ON a.shop = b.shop ORDER BY 1");
        });
    }

    @Test
    public void testStatements() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String select = TOTALS + "SELECT shop, amount FROM totals WHERE amount >= (SELECT avg(amount) FROM totals)";
            execute("CREATE VIEW best AS (" + select + ")");
            execute("CREATE VIEW totals_view AS (SELECT shop, sum(amount) amount FROM sales GROUP BY shop)");
            final String expected = """
                    shop\tamount
                    null\t2010
                    1\t1991
                    2\t2096
                    3\t1999
                    5\t2023
                    """;
            assertShared(1, "SELECT * FROM best ORDER BY 1", expected);
            assertShared(3, "SELECT * FROM best a JOIN best b ON a.shop = b.shop ORDER BY 1", """
                    shop\tamount\tshop1\tamount1
                    null\t2010\tnull\t2010
                    1\t1991\t1\t1991
                    2\t2096\t2\t2096
                    3\t1999\t3\t1999
                    5\t2023\t5\t2023
                    """);
            assertShared(1, "SELECT * FROM totals_view WHERE amount = (SELECT max(amount) FROM totals_view) ORDER BY 1", """
                    shop\tamount
                    2\t2096
                    """);
            assertShared(1, "SELECT * FROM totals_view a JOIN totals_view b ON a.amount = b.amount ORDER BY 1", """
                    shop\tamount\tshop1\tamount1
                    null\t2010\tnull\t2010
                    0\t1886\t0\t1886
                    1\t1991\t1\t1991
                    2\t2096\t2\t2096
                    3\t1999\t3\t1999
                    4\t1841\t4\t1841
                    5\t2023\t5\t2023
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE copied AS (" + select + ")");
                execute("CREATE TABLE inserted (shop INT, amount LONG)");
                execute("INSERT INTO inserted SELECT * FROM (" + select + ")");
                execute("CREATE TABLE updated AS (SELECT shop, amount FROM sales)");
                execute("UPDATE updated SET amount = 0 WHERE amount > (SELECT avg(a.amount) FROM (SELECT shop, max(amount) amount FROM updated GROUP BY shop) a"
                        + " JOIN (SELECT shop, max(amount) amount FROM updated GROUP BY shop) b ON a.shop = b.shop)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertQuery("copied ORDER BY shop").noLeakCheck().expectSize().returns(expected);
            assertQuery("inserted ORDER BY shop").noLeakCheck().expectSize().returns(expected);
            assertQuery("SELECT count(*) FROM updated WHERE amount > (SELECT avg(m) FROM (SELECT shop, max(amount) m FROM sales GROUP BY shop))")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String totals = "WITH t AS (SELECT shop, sum(amount) a FROM sales WHERE qty > $1 GROUP BY shop) ";
            for (int qty = 1; qty < 10; qty += 4) {
                bindVariableService.clear();
                bindVariableService.setInt(0, qty);
                assertShared(1, totals + "SELECT * FROM t WHERE a = (SELECT max(a) FROM t) ORDER BY 1");
                assertShared(1, totals + "SELECT * FROM t x JOIN t y ON x.shop = y.shop ORDER BY 1");
                assertShared(1, "DECLARE @q := 2 " + totals.replace("$1", "@q") + "SELECT * FROM t x JOIN t y ON x.shop = y.shop ORDER BY 1");
            }
        });
    }

    @Test
    public void testDifferentDeclaredTimestampsDailyAnchorsAndBacktracking() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Two projections declaring different designated timestamps must NOT be treated as twins
            execute("CREATE TABLE two_ts (k INT, v DOUBLE, ts1 TIMESTAMP, ts2 TIMESTAMP)");
            execute("""
                    INSERT INTO two_ts VALUES
                    (1, 10.0, '2024-01-01T00:00:00', '2024-01-01T00:00:00'),
                    (1, 20.0, '2024-01-01T00:00:10', '2024-01-01T00:00:20'),
                    (1, 30.0, '2024-01-01T00:00:30', '2024-01-01T00:00:30'),
                    (2, 5.0,  '2024-01-01T00:00:00', '2024-01-01T00:00:00'),
                    (2, 15.0, '2024-01-01T00:00:10', '2024-01-01T00:00:25'),
                    (2, 25.0, '2024-01-01T00:00:30', '2024-01-01T00:00:30')
                    """);
            assertShared(0, """
                    SELECT a.k, a.t1, b.t2 FROM
                    (SELECT k, twap(v, ts1) t1 FROM (SELECT k, v, ts1, ts2 FROM two_ts TIMESTAMP(ts1)) GROUP BY k) a
                    JOIN
                    (SELECT k, twap(v, ts2) t2 FROM (SELECT k, v, ts1, ts2 FROM two_ts TIMESTAMP(ts2)) GROUP BY k) b
                    ON a.k = b.k ORDER BY a.k""", """
                    k\tt1\tt2
                    1\t16.666666666666668\t13.333333333333334
                    2\t11.666666666666666\t6.666666666666667
                    """);
            // Two subqueries selecting identical columns and aggregates but declaring TIMESTAMP(ts1) vs TIMESTAMP(ts2)
            assertShared(0, """
                    SELECT a.k, a.s s1, b.s s2 FROM
                    (SELECT k, sum(v) s FROM ((SELECT k, v, ts1, ts2 FROM two_ts) TIMESTAMP(ts1)) GROUP BY k) a
                    JOIN
                    (SELECT k, sum(v) s FROM ((SELECT k, v, ts1, ts2 FROM two_ts) TIMESTAMP(ts2)) GROUP BY k) b
                    ON a.k = b.k ORDER BY a.k""", """
                    k\ts1\ts2
                    1\t60.0\t60.0
                    2\t45.0\t45.0
                    """);

            // WindowSpec.isSameFrame must distinguish anchorKind, anchorDailyTimeUs, and anchorDailyTimeZone
            final WindowSpec base = new WindowSpec();
            final WindowSpec other = new WindowSpec();
            Assert.assertTrue(base.isSameFrame(other));
            other.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 0L, null);
            Assert.assertFalse(base.isSameFrame(other));
            base.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 0L, null);
            Assert.assertTrue(base.isSameFrame(other));
            other.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 3_600_000_000L, null);
            Assert.assertFalse(base.isSameFrame(other));
            other.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 0L, "Europe/Berlin");
            Assert.assertFalse(base.isSameFrame(other));
            base.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 0L, "America/New_York");
            Assert.assertFalse(base.isSameFrame(other));
            base.ofAnchor(null, WindowExpression.ANCHOR_KIND_DAILY, 0, 0L, new StringBuilder("Europe/Berlin"));
            Assert.assertTrue(base.isSameFrame(other));

            // Backtracking in PlanMatcher (commuted '=' and reordered conjunctions containing subqueries)
            assertShared(1, """
                    SELECT a.shop, a.v, b.v bv FROM
                    (SELECT shop, sum(amount) v FROM sales WHERE (CASE WHEN (SELECT min(region) FROM shops WHERE area > 0) > 0 THEN qty ELSE 0 END) = shop OR amount > 50 GROUP BY shop) a
                    JOIN
                    (SELECT shop, sum(amount) v FROM sales WHERE shop = (CASE WHEN (SELECT min(region) FROM shops WHERE area > 0) > 0 THEN qty ELSE 0 END) OR amount > 50 GROUP BY shop) b
                    ON a.shop = b.shop ORDER BY a.shop""");
            // Failed first argument match on '=' (matching left subquery, mismatching right subquery) must roll back
            // scans and twinIds cleanly across both forward and commuted attempts
            assertShared(0, """
                    SELECT a.shop, a.v, b.v bv FROM
                    (SELECT shop, sum(amount) v FROM sales WHERE (CASE WHEN (SELECT min(region) FROM shops WHERE area > 0) > 0 THEN qty ELSE 0 END) = (CASE WHEN (SELECT max(area) FROM shops WHERE region = 1) > 0 THEN shop ELSE 0 END) GROUP BY shop) a
                    JOIN
                    (SELECT shop, sum(amount) v FROM sales WHERE (CASE WHEN (SELECT min(region) FROM shops WHERE area > 0) > 0 THEN qty ELSE 0 END) = (CASE WHEN (SELECT max(area) FROM shops WHERE region = 2) > 0 THEN shop ELSE 0 END) GROUP BY shop) b
                    ON a.shop = b.shop ORDER BY a.shop""");
            assertShared(1, """
                    SELECT a.shop, a.v, b.v bv FROM
                    (SELECT shop, sum(amount) v FROM sales WHERE qty > (SELECT min(region) FROM shops) AND amount > (SELECT min(area) FROM shops WHERE region = 1) GROUP BY shop) a
                    JOIN
                    (SELECT shop, sum(amount) v FROM sales WHERE amount > (SELECT min(area) FROM shops WHERE region = 1) AND qty > (SELECT min(region) FROM shops) GROUP BY shop) b
                    ON a.shop = b.shop ORDER BY a.shop""");
        });
    }

    private static int sharedReads(String plan) {
        return plan.split("Shared Read #", -1).length - 1;
    }

    private static String unsharedSql(String sql) {
        return sql.replaceAll("\\b(FROM|JOIN)\\s+(sales|shops)\\b", "$1 (SELECT * FROM $2 WHERE rnd_double() < 2)")
                .replace("FROM long_sequence(100)", "FROM (SELECT * FROM long_sequence(100) WHERE rnd_double() < 2)");
    }

    private void assertReads(int reads, String sql) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        Assert.assertEquals(sql + '\n' + plan, reads, sharedReads(plan));
    }

    /**
     * Asserts that the batch engine returns the same rows as an unshared plan (when {@code reads > 0}) and consistent
     * rows across repeated executions and {@code toTop()} re-reads, and that many times reads a shared plan.
     */
    private void assertShared(int reads, String sql) throws Exception {
        if (reads == 0) {
            assertShared(0, sql, batchRows(sql));
        } else {
            final String unshared = unsharedSql(sql);
            assertShared(reads, sql, batchRows(unshared));
        }
    }

    private void assertShared(int reads, String sql, String expected, String... statements) throws Exception {
        for (String statement : statements) {
            execute(statement);
        }
        assertReads(reads, sql);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink actual = new StringSink();
            // two executions, and each cursor reads its rows twice
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(sql, expected, actual);
                    actual.clear();
                    cursor.toTop();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(sql, expected, actual);
                    actual.clear();
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Sales of six shops, one of them NULL, over two days, with NULLs in every column that has one, and shops, one of
     * which sells nothing.
     */
    private void createTables() throws SqlException {
        execute("CREATE TABLE sales AS (SELECT x::INT id, CASE WHEN x % 7 = 6 THEN NULL ELSE (x % 7)::INT END shop,"
                + " CASE WHEN x % 11 = 3 THEN NULL ELSE 'i' || (x % 5) END::SYMBOL item, CASE WHEN x % 13 = 5 THEN NULL ELSE x * 37 % 101 END amount,"
                + " CASE WHEN x % 17 = 2 THEN NULL ELSE (x * 7 % 31) / 4.0 END price, CASE WHEN x % 19 = 1 THEN NULL ELSE x * 13 % 57 END::DECIMAL(18, 2) cost,"
                + " CASE WHEN x % 23 = 9 THEN NULL ELSE (x % 10)::INT END qty, x % 3 = 0 sold, (x * 3 % 8)::FLOAT ratio,"
                + " timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE sales2 AS (SELECT * FROM sales) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE shops (shop INT, name VARCHAR, region INT, area LONG)");
        execute("INSERT INTO shops VALUES (0, 'a', 1, 700), (1, 'b', 2, 1_900), (2, 'c', 1, 2_100), (3, 'd', 1, 5), (4, 'e', NULL, NULL), (9, 'z', 1, 2_200), (NULL, 'n', 1, 40)");
    }
}
