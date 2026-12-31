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

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The plans of the TPC-H queries that a plan hint or a shared plan improves: the batch engine joins, groups and reads
 * the tables as each query asks, and returns the exact same rows as without the hint (and matches independently
 * derived expected results).
 */
public class TpchPlanTest extends AbstractBatchPlanTest {
    // q11, whose groups and their threshold read the same join
    private static final String GERMAN_STOCK = """
                SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value
            FROM partsupp, supplier, nation
            WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
            GROUP BY ps_partkey
            HAVING sum(ps_supplycost * ps_availqty) > (SELECT sum(ps_supplycost * ps_availqty) * 0.0001000000
                FROM partsupp, supplier, nation WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY')
            ORDER BY value DESC""";
    // q15, whose groups wait for their maximum
    private static final String TOP_SUPPLIERS = """
                WITH revenue AS (SELECT l_suppkey AS supplier_no, sum(l_extendedprice * (1 - l_discount)) AS total_revenue
                FROM lineitem WHERE l_shipdate >= '1996-01-01'::DATE AND l_shipdate < '1996-04-01'::DATE GROUP BY supplier_no)
            SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
            FROM supplier, revenue
            WHERE s_suppkey = supplier_no AND total_revenue = (SELECT max(total_revenue) FROM revenue)
            ORDER BY s_suppkey""";

    @Test
    public void testDeliveryOfSharedPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            engine.getBatchTestHooks().setPlannedDrivers(5);
            try {
                // the drivers of the join find the groups and the threshold together, as neither waits for the other
                TestUtils.assertEquals("""
                        QUERY PLAN
                        -----------------------------------------------------------------------
                        |  Id | Seg | Operation                          | Table    | Workers |
                        -----------------------------------------------------------------------
                        |   0 | S0  | Ordered Gather                     |          |       1 |
                        -----------------------------------------------------------------------
                        |   1 | S1  | └─Sort                             |          |       4 |
                        -----------------------------------------------------------------------
                        |   2 | S2  |   └─Partial Sort                   |          |       4 |
                        |   3 | S2  |     └─Projection                   |          |       4 |
                        |*  4 | S2  |       └─Filter                     |          |       4 |
                        |   5 | S2  |         └─Cross Join               |          |       4 |
                        |   6 | S2  |           ├─Group By               |          |       4 |
                        -----------------------------------------------------------------------
                        |   7 | S3  |           │ └─Partial Group By     |          |       4 |
                        |   8 | S3  |           │   └─Shared Result #1   |          |       4 |
                        |*  9 | S3  |           │     └─Hash Join        |          |       4 |
                        |* 10 | S3  |           │       ├─Hash Join      |          |       4 |
                        |  11 | S3  |           │       │ ├─Table Scan   | partsupp |       4 |
                        -----------------------------------------------------------------------
                        |  12 | S4  |           │       │ └─Hash Build   |          |       4 |
                        |  13 | S4  |           │       │   └─Table Scan | supplier |       4 |
                        -----------------------------------------------------------------------
                        |  14 | S5  |           │       └─Hash Build     |          |       4 |
                        |* 15 | S5  |           │         └─Table Scan   | nation   |       4 |
                        -----------------------------------------------------------------------
                        |  16 | S6  |           └─Build                  |          |       4 |
                        |  17 | S6  |             └─Projection           |          |       4 |
                        -----------------------------------------------------------------------
                        |  18 | S7  |               └─Group By           |          |       1 |
                        -----------------------------------------------------------------------
                        |  19 | S8  |                 └─Partial Group By |          |       4 |
                        |  20 | S8  |                   └─Shared Read #1 |          |       4 |
                        -----------------------------------------------------------------------
                        
                           1 - keys: [value desc]
                           3 - columns: [ps_partkey, value]
                           4 - filter: value > scalar.column
                           6 - keys: [partsupp.ps_partkey]
                               values: [sum(partsupp.ps_supplycost * partsupp.ps_availqty::DECIMAL(10,0)) AS value]
                           8 - rows: handed out to 2 readers
                           9 - condition: supplier.s_nationkey = nation.n_nationkey
                          10 - condition: partsupp.ps_suppkey = supplier.s_suppkey
                          15 - filter: nation.n_name = 'GERMANY'
                          17 - columns: [sum * DECIMAL(4,4) constant AS column]
                          18 - values: [sum(ps_supplycost * ps_availqty::DECIMAL(10,0))]
                        
                        Note
                          - operation 0 restores sort order for the result
                          - operation 6 merges partial groups
                          - operation 18 merges partial groups
                        """, explain(QueryEngine.BATCH, GERMAN_STOCK));
                TestUtils.assertContains(explain(QueryEngine.BATCH, TOP_SUPPLIERS), " - rows: stored for 2 readers\n");
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testEarlyGrouping() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the groups of lineitem of q18 are those of its sub-query as well, so one plan computes both
            assertPlan("group(((customer group((orders lineitem))) nation))", """
                    SELECT /*+ place_group_by(orders lineitem) */ c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name,
                        c_address, c_phone, c_comment
                    FROM customer, orders, lineitem, nation
                    WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= '1993-10-01'::DATE AND o_orderdate < '1994-01-01'::DATE
                        AND l_returnflag = 'R' AND c_nationkey = n_nationkey
                    GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
                    ORDER BY revenue DESC
                    LIMIT 20""");
            final String q13 = """
                    SELECT /*+ place_group_by(orders) */ c_count, count(*) AS custdist
                    FROM (SELECT c_custkey, count(o_orderkey) FROM customer LEFT OUTER JOIN orders ON c_custkey = o_custkey
                        AND o_comment NOT LIKE '%special%requests%' GROUP BY c_custkey) AS c_orders (c_custkey, c_count)
                    GROUP BY c_count
                    ORDER BY custdist DESC, c_count DESC""";
            assertPlan("group(group((customer group(orders))))", q13);
            TestUtils.assertEquals("""
                    c_count\tcustdist
                    0\t90
                    33\t13
                    22\t8
                    34\t7
                    23\t2
                    """, batchRows(q13));
            assertPlan("group((((orders customer) group(lineitem)) shared(group(lineitem))))", """
                    SELECT /*+ place_group_by(lineitem) */ c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
                    FROM customer, orders, lineitem
                    WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > 300) AND c_custkey = o_custkey
                        AND o_orderkey = l_orderkey
                    GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
                    ORDER BY o_totalprice DESC, o_orderdate
                    LIMIT 100""");
        });
    }

    @Test
    public void testOuterBuilds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the hash tables hold the rows that a SEMI or ANTI join filters, which are fewer than those of its sub-query
            final String q4 = """
                    SELECT /*+ leading(lineitem@late orders) */ o_orderpriority, count(*) AS order_count
                    FROM orders
                    WHERE o_orderdate >= '1993-07-01'::DATE AND o_orderdate < '1993-10-01'::DATE
                        AND EXISTS (SELECT /*+ qb_name(late) */ * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
                    GROUP BY o_orderpriority
                    ORDER BY o_orderpriority""";
            assertPlan("group((lineitem orders))", q4);
            TestUtils.assertEquals("""
                    o_orderpriority\torder_count
                    1-PRIORITY\t6
                    2-PRIORITY\t5
                    3-PRIORITY\t5
                    4-PRIORITY\t5
                    5-PRIORITY\t4
                    """, batchRows(q4));
            assertPlan("group((lineitem (lineitem (orders (lineitem (supplier nation))))))", """
                    SELECT /*+ leading(l3@b (l2@a (orders (l1 (supplier nation))))) */ s_name, count(*) AS numwait
                    FROM supplier, lineitem l1, orders, nation
                    WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
                        AND EXISTS (SELECT /*+ qb_name(a) */ * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)
                        AND NOT EXISTS (SELECT /*+ qb_name(b) */ * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey
                        AND l3.l_receiptdate > l3.l_commitdate) AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA'
                    GROUP BY s_name
                    ORDER BY numwait DESC, s_name
                    LIMIT 100""");
            assertPlan("group((orders (customer group(shared(customer)))))", """
                    SELECT /*+ leading(orders@placed customer) */ cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal
                    FROM (SELECT substring(c_phone FROM 1 FOR 2) AS cntrycode, c_acctbal FROM customer
                        WHERE substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')
                        AND c_acctbal > (SELECT avg(c_acctbal) FROM customer WHERE c_acctbal > 0.00
                        AND substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17'))
                        AND NOT EXISTS (SELECT /*+ qb_name(placed) */ * FROM orders WHERE o_custkey = c_custkey)) AS custsale
                    GROUP BY cntrycode
                    ORDER BY cntrycode""");
        });
    }

    @Test
    public void testShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertPlan("group((lineitem (orders customer)))", """
                    SELECT /*+ leading(lineitem (orders customer)) */ l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate,
                        o_shippriority
                    FROM customer, orders, lineitem
                    WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < '1995-03-15'::DATE
                        AND l_shipdate > '1995-03-15'::DATE
                    GROUP BY l_orderkey, o_orderdate, o_shippriority
                    ORDER BY revenue DESC, o_orderdate
                    LIMIT 10""");
            assertPlan("group(((lineitem (orders customer)) (supplier (nation region))))", """
                    SELECT /*+ leading((lineitem (orders customer)) (supplier (nation region))) */ n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue
                    FROM customer, orders, lineitem, supplier, nation, region
                    WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey
                        AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA' AND o_orderdate >= '1994-01-01'::DATE
                        AND o_orderdate < '1995-01-01'::DATE
                    GROUP BY n_name
                    ORDER BY revenue DESC""");
            assertPlan("group(((lineitem (supplier nation)) (orders (customer nation))))", """
                    SELECT /*+ leading(lineitem (supplier n1) (orders (customer n2))) */ supp_nation, cust_nation, l_year, sum(volume) AS revenue
                    FROM (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation, extract(year
                        FROM l_shipdate) AS l_year, l_extendedprice * (1 - l_discount) AS volume
                        FROM supplier, lineitem, orders, customer, nation n1, nation n2 WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey
                        AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey AND ((n1.n_name = 'FRANCE'
                        AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) AND l_shipdate BETWEEN '1995-01-01'::DATE
                        AND '1996-12-31'::DATE) AS shipping
                    GROUP BY supp_nation, cust_nation, l_year
                    ORDER BY supp_nation, cust_nation, l_year""");
            assertPlan("group(((((customer (orders (lineitem part))) (nation region)) supplier) nation))", """
                    SELECT /*+ leading(customer (orders (lineitem part)) (n1 region) supplier n2) */ o_year,
                        sum(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / sum(volume) AS mkt_share
                    FROM (SELECT extract(year FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation
                        FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey
                        AND l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
                        AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN '1995-01-01'::DATE AND '1996-12-31'::DATE
                        AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations
                    GROUP BY o_year
                    ORDER BY o_year""");
            assertPlan("group(((((lineitem part) (supplier nation)) partsupp) orders))", """
                    SELECT /*+ leading(lineitem part (supplier nation) partsupp orders) */ nation, o_year, sum(amount) AS sum_profit
                    FROM (SELECT n_name AS nation, extract(year
                        FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
                        FROM part, supplier, lineitem, partsupp, orders, nation WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey
                        AND ps_partkey = l_partkey AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
                        AND p_name LIKE '%green%') AS profit
                    GROUP BY nation, o_year
                    ORDER BY nation, o_year DESC""");
        });
    }

    @Test
    public void testSharedPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertPlan("(group(((partsupp supplier) nation)) group(shared(((partsupp supplier) nation))))", GERMAN_STOCK);
            TestUtils.assertEquals("""
                    ps_partkey\tvalue
                    30\t7678533.25
                    42\t5140005.00
                    17\t4801561.25
                    56\t4262762.00
                    67\t4144698.75
                    68\t2495471.75
                    43\t1637853.00
                    80\t1183981.50
                    18\t1166861.50
                    5\t1115614.50
                    55\t544837.75
                    6\t194824.50
                    31\t179668.25
                    """, batchRows(GERMAN_STOCK));
            assertPlan("(supplier (group(lineitem) group(shared(group(lineitem)))))", TOP_SUPPLIERS);
            TestUtils.assertEquals("""
                    s_suppkey\ts_name\ts_address\ts_phone\ttotal_revenue
                    44\tSupplier#44\taddress 44\t27-44\t56567.8665
                    """, batchRows(TOP_SUPPLIERS));
        });
    }

    @Test
    public void testWindows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertPlan("window(((((partsupp part) supplier) nation) region))", """
                    SELECT /*+ use_window(@cheapest) */ s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
                    FROM part, supplier, partsupp, nation, region
                    WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND p_type LIKE '%BRASS' AND s_nationkey = n_nationkey
                        AND n_regionkey = r_regionkey AND r_name = 'EUROPE'
                        AND ps_supplycost = (SELECT /*+ qb_name(cheapest) */ min(ps_supplycost)
                        FROM partsupp, supplier, nation, region WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey
                        AND n_regionkey = r_regionkey AND r_name = 'EUROPE')
                    ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
                    LIMIT 100""");
            assertPlan("group(window((lineitem part)))", """
                    SELECT /*+ use_window(@average) */ sum(l_extendedprice) / 7.0 AS avg_yearly
                    FROM lineitem, part
                    WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
                        AND l_quantity < (SELECT /*+ qb_name(average) */ 0.2 * avg(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)""");
        });
    }

    /**
     * Asserts the shape of the plan of the query, see {@link #shape}, the notes about its hints, and its rows.
     */
    private void assertPlan(String shape, String sql, String... notes) throws Exception {
        assertShape(shape, sql);
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringBuilder expectedNotes = new StringBuilder();
        for (String note : notes) {
            expectedNotes.append("  - ").append(note).append('\n');
        }
        final StringBuilder actualNotes = new StringBuilder();
        plan.lines().filter(line -> line.matches("  - (leading|place_group_by|use_window)\\(.*")).forEach(line -> actualNotes.append(line).append('\n'));
        Assert.assertEquals(plan, expectedNotes.toString(), actualNotes.toString());
        final String plainSql = withoutHints(sql);
        final String expected = batchRows(plainSql);
        Assert.assertTrue(sql, expected.indexOf('\n') < expected.length() - 1);
        TestUtils.assertEquals(sql, expected, batchRows(sql));
    }

    /**
     * Creates the tables of TPC-H with a few rows, which each query selects some of.
     */
    private void createTables() throws SqlException {
        execute("CREATE TABLE region (r_regionkey INT, r_name VARCHAR)");
        execute("INSERT INTO region VALUES (0, 'AFRICA'), (1, 'AMERICA'), (2, 'ASIA'), (3, 'EUROPE'), (4, 'MIDDLE EAST')");
        execute("CREATE TABLE nation (n_nationkey INT, n_name VARCHAR, n_regionkey INT)");
        execute("""
                INSERT INTO nation VALUES (0, 'ALGERIA', 0), (1, 'ARGENTINA', 1), (2, 'BRAZIL', 1), (3, 'CANADA', 1), (4, 'EGYPT', 4),
                    (5, 'ETHIOPIA', 0), (6, 'FRANCE', 3), (7, 'GERMANY', 3), (8, 'INDIA', 2), (9, 'INDONESIA', 2), (10, 'IRAN', 4), (11, 'IRAQ', 4),
                    (12, 'JAPAN', 2), (13, 'JORDAN', 4), (14, 'KENYA', 0), (15, 'MOROCCO', 0), (16, 'MOZAMBIQUE', 0), (17, 'PERU', 1),
                    (18, 'CHINA', 2), (19, 'ROMANIA', 3), (20, 'SAUDI ARABIA', 4), (21, 'VIETNAM', 2), (22, 'RUSSIA', 3),
                    (23, 'UNITED KINGDOM', 3), (24, 'UNITED STATES', 1)""");
        execute("""
                CREATE TABLE supplier AS (
                    SELECT x::INT s_suppkey, ('Supplier#' || x)::VARCHAR s_name, ('address ' || x)::VARCHAR s_address, (x % 25)::INT s_nationkey,
                        ('27-' || x)::VARCHAR s_phone, (x * 731 % 9973 / 100.0)::DECIMAL(15, 2) s_acctbal, ('comment ' || x)::VARCHAR s_comment
                    FROM long_sequence(50))""");
        execute("""
                CREATE TABLE customer AS (
                    SELECT x::INT c_custkey, ('Customer#' || x)::VARCHAR c_name, ('address ' || x)::VARCHAR c_address, (x % 25)::INT c_nationkey,
                        (10 + x % 25 || '-' || x)::VARCHAR c_phone, (x * 617 % 9967 / 10.0)::DECIMAL(15, 2) c_acctbal,
                        CASE WHEN x % 3 = 0 THEN 'BUILDING' ELSE 'MACHINERY' END::VARCHAR c_mktsegment, ('comment ' || x)::VARCHAR c_comment
                    FROM long_sequence(120))""");
        execute("""
                CREATE TABLE part AS (
                    SELECT x::INT p_partkey, CASE WHEN x % 6 = 0 THEN 'dark green ' ELSE 'pale blue ' END || x p_name, ('Manufacturer#' || x % 5)::VARCHAR p_mfgr,
                        CASE WHEN x % 5 = 0 THEN 'Brand#23' ELSE 'Brand#11' END::VARCHAR p_brand,
                        CASE x % 3 WHEN 0 THEN 'ECONOMY ANODIZED STEEL' WHEN 1 THEN 'PROMO BURNISHED BRASS' ELSE 'SMALL PLATED COPPER' END::VARCHAR p_type,
                        CASE WHEN x % 4 = 0 THEN 15 ELSE (x % 50)::INT END p_size, CASE WHEN x % 2 = 0 THEN 'MED BOX' ELSE 'LG CASE' END::VARCHAR p_container
                    FROM long_sequence(80))""");
        // each part has four suppliers
        execute("""
                CREATE TABLE partsupp AS (
                    SELECT (1 + (x - 1) % 80)::INT ps_partkey, (1 + (1 + (x - 1) % 80 + (x - 1) / 80 * 13) % 50)::INT ps_suppkey, (x * 97 % 9999)::INT ps_availqty,
                        (x * 389 % 1000 + 0.75)::DECIMAL(15, 2) ps_supplycost
                    FROM long_sequence(320))""");
        // each fourth customer places no order
        execute("""
                CREATE TABLE orders AS (
                    SELECT x::INT o_orderkey, (1 + x * 7 % 30 * 4 + x % 3)::INT o_custkey, CASE x % 3 WHEN 0 THEN 'F' WHEN 1 THEN 'O' ELSE 'P' END::VARCHAR o_orderstatus,
                        (x * 7919 % 400_000 + 0.5)::DECIMAL(15, 2) o_totalprice, dateadd('d', (x * 29 % 2400)::INT, '1992-01-01'::DATE)::DATE o_orderdate,
                        (1 + x % 5 || '-PRIORITY')::VARCHAR o_orderpriority, 0 o_shippriority,
                        CASE WHEN x % 9 = 0 THEN 'the special packed requests' ELSE 'comment ' || x END::VARCHAR o_comment
                    FROM long_sequence(1000))""");
        // eight lines per order; those of a few orders are large
        execute("""
                CREATE TABLE lineitem AS (
                    SELECT l_orderkey, l_partkey, (1 + (l_partkey + n % 4 * 13) % 50)::INT l_suppkey, l_quantity, l_extendedprice, l_discount, l_returnflag, l_shipdate,
                        dateadd('d', (90 + n % 90)::INT, o_orderdate)::DATE l_commitdate, dateadd('d', (1 + n % 30)::INT, l_shipdate)::DATE l_receiptdate
                    FROM (
                        SELECT x n, (1 + (x - 1) % 1000)::INT l_orderkey, (1 + (x * 7 + x / 1000) % 80)::INT l_partkey,
                            CASE WHEN x % 50 = 7 THEN 40 + x % 11 ELSE 1 + x * 11 % 50 END::DECIMAL(15, 2) l_quantity,
                            (x * 3_717 % 900_000 / 100.0)::DECIMAL(15, 2) l_extendedprice, (x % 11 / 100.0)::DECIMAL(15, 2) l_discount,
                            CASE WHEN x % 4 = 0 THEN 'R' ELSE 'N' END::VARCHAR l_returnflag, o_orderdate,
                            dateadd('d', (1 + x * 13 % 121)::INT, o_orderdate)::DATE l_shipdate
                        FROM long_sequence(8000) JOIN orders ON o_orderkey = 1 + (x - 1) % 1000))""");
    }
}
