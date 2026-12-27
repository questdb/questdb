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

import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rosti;
import io.questdb.std.RostiAllocFacadeImpl;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class LateralSetOpScalarAggregateTest extends AbstractCairoTest {

    @Test
    public void testBranchOrderAndAllSetOperationsWithInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE trades (id INT, k INT, x INT)");
            execute("INSERT INTO trades VALUES (10, 1, 1), (11, 1, 99), (12, 2, 2), (0, 9, 3)");
            execute("CREATE TABLE refunds (k INT, v INT)");
            execute("INSERT INTO refunds VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE refunds_zero (k INT, v INT)");
            execute("INSERT INTO refunds_zero VALUES (1, 0), (2, 1), (3, 0)");

            // D1 exact trigger: JOIN LATERAL + UNION ALL + INNER JOIN branch
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);

            // LEFT JOIN LATERAL must also yield 0 (not NULL) for unmatched outer rows
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    LEFT JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);

            // LEFT JOIN LATERAL with non-trivial ON: failing ON yields NULL, passing ON yields 0
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    LEFT JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l ON oo.id <> 4
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\tnull
                            """);

            // Reversed branch order (INNER JOIN branch 1, scalar count branch 2)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                        UNION ALL
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);

            // ON-clause correlation on INNER JOIN branch
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k AND r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);

            // UNION (deduplicating): id=3 has {0} UNION {0} = {0}; id=2 has {1} UNION {1} = {1}
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            3\t0
                            4\t0
                            """);

            // EXCEPT (count first): id=1 {2}\{0}={2}, id=2 {1}\{1}={}, id=3 {0}\{0}={}, id=4 {0}\{}={0}
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        EXCEPT
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            4\t0
                            """);

            // EXCEPT (count second): id=1 {0}\{2}={0}, id=2 {1}\{1}={}, id=3 {0}\{0}={} (must not add 3:0)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        EXCEPT
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            """);

            // EXCEPT ALL (count second): QuestDB keeps duplicates from A not present in B and drops
            // all occurrences of values present in B (so both 1:0 survive while both 3:0 are removed)
            execute("INSERT INTO refunds_zero VALUES (1, 0), (3, 0)");
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        EXCEPT ALL
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t0
                            """);

            // INTERSECT (both orders): id=2 {1}n{1}={1}, id=3 {0}n{0}={0} (must not drop 3:0)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        INTERSECT
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            3\t0
                            """);

            // INTERSECT ALL: id=2 {1} n {1} = {1}, id=3 {0,0} n {0} = {0,0}
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        INTERSECT ALL
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            3\t0
                            3\t0
                            """);

            // Branch 2 LEFT JOIN with WHERE r.k = oo.k (Pass 1b reduced)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t LEFT JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);

            // Branch 1 count(*) over INNER JOIN
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t WHERE t.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t10
                            1\t11
                            2\t1
                            2\t12
                            3\t0
                            4\t0
                            """);
        });
    }

    @Test
    public void testCountExpressionsPlainAggregatesAndOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2), (3, 3), (4, NULL)");
            execute("CREATE TABLE trades (id INT, k INT, x INT)");
            execute("INSERT INTO trades VALUES (10, 1, 1), (11, 1, NULL), (12, 2, 2)");
            execute("CREATE TABLE refunds (k INT, v INT)");
            execute("INSERT INTO refunds VALUES (1, 1), (2, 2)");

            // sum() emits NULL row on empty input even under JOIN LATERAL
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT sum(t.id) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t10
                            1\t21
                            2\t12
                            2\t12
                            3\tnull
                            4\tnull
                            """);

            // coalesce(sum(), 0) and constant column alongside plain aggregate
            assertQuery("""
                    SELECT oo.id, l.tag, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT 42 tag, coalesce(sum(t.id), 0) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT 7 tag, t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ttag\tc
                            1\t7\t10
                            1\t42\t21
                            2\t7\t12
                            2\t42\t12
                            3\t42\t0
                            4\t42\t0
                            """);

            // count(*) + 1, count(t.x), count_distinct(t.x), count(*) + oo.k, and oo.k column in both branches
            assertQuery("""
                    SELECT oo.id, l.ok, l.c1, l.c2, l.c3, l.c4
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT oo.k ok, count(*) + 1 c1, count(t.x) c2, count_distinct(t.x) c3, count(*) + oo.id c4
                        FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT oo.k, t.id::LONG, 0L, 0L, 0L
                        FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tok\tc1\tc2\tc3\tc4
                            1\t1\t3\t1\t1\t3
                            1\t1\t10\t0\t0\t0
                            2\t2\t2\t1\t1\t3
                            2\t2\t12\t0\t0\t0
                            3\t3\t1\t0\t0\t3
                            4\tnull\t1\t0\t0\t4
                            """);

            // CASE over count(*)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT CASE WHEN count(*) = 0 THEN 999L ELSE count(*) END c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t999
                            4\t999
                            """);

            // Outer FULL JOIN after LATERAL set-op preserves NULL for unmatched right rows and 0 for matched empty-count rows
            execute("CREATE TABLE right_side (id INT, rv INT)");
            execute("INSERT INTO right_side VALUES (1, 100), (3, 300), (99, 9900)");
            assertQuery("""
                    SELECT oo.id, l.c, rs.rv
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT count(*) c FROM trades t WHERE t.k = oo.k
                        UNION ALL
                        SELECT t.id::LONG c FROM trades t JOIN refunds r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    FULL JOIN right_side rs ON oo.id = rs.id
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\trv
                            null\tnull\t9900
                            1\t2\t100
                            1\t10\t100
                            2\t1\tnull
                            2\t12\tnull
                            3\t0\t300
                            4\t0\tnull
                            """);
        });
    }

    @Test
    public void testJoinedCountSubqueryInSetOpBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, k INT)");
            execute("INSERT INTO orders VALUES (1, 1), (2, 2), (3, 3), (4, 4)");
            execute("CREATE TABLE trades (id INT, k INT, x INT)");
            execute("INSERT INTO trades VALUES (10, 1, 1), (11, 1, 99), (12, 2, 2)");
            execute("CREATE TABLE refunds_zero (k INT, v INT)");
            execute("INSERT INTO refunds_zero VALUES (1, 0), (2, 1), (3, 0)");
            execute("CREATE TABLE dummy (d INT)");
            execute("INSERT INTO dummy VALUES (1)");
            execute("CREATE TABLE empty_dummy (d INT)");
            execute("CREATE TABLE ts_a (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts)");
            execute("INSERT INTO ts_a VALUES ('2024-01-01T00:00:00Z', 1, 10), ('2024-01-01T00:01:00Z', 2, 20)");
            execute("CREATE TABLE ts_b (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts)");
            execute("INSERT INTO ts_b VALUES ('2024-01-01T00:00:00Z', 1, 0), ('2024-01-01T00:01:00Z', 2, 1), ('2024-01-01T00:02:00Z', 3, 0)");

            // Branch 1 joined count (previously broken by canPerSidePush ignoring unionModel) + RIGHT JOIN branch 2
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT s.c FROM dummy d JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s ON true
                        UNION ALL
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            2\t1
                            3\t0
                            3\t0
                            4\t0
                            """);

            // Branch 2 joined count (previously broken by compensateSetOp passing wrong localCountModel): EXCEPT & INTERSECT
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        EXCEPT
                        SELECT s.c FROM dummy d JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s ON true
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            """);

            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        INTERSECT
                        SELECT s.c FROM dummy d CROSS JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            3\t0
                            """);

            // FULL JOIN and SPLICE JOIN with joined count subquery in branch 2
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t FULL JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        EXCEPT
                        SELECT s.c FROM dummy d CROSS JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            """);

            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT b.v::LONG c FROM ts_a a SPLICE JOIN ts_b b WHERE b.k = oo.k
                        INTERSECT
                        SELECT s.c FROM dummy d CROSS JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            2\t1
                            3\t0
                            """);

            // Nested JOIN LATERAL count in branch 2 must emit 0 (not NULL)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        UNION ALL
                        SELECT s.c FROM dummy d JOIN LATERAL (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t2
                            2\t1
                            2\t1
                            3\t0
                            3\t0
                            4\t0
                            """);

            // Empty dummy table yields 0 rows from joined count branch (not spurious 0 rows)
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        UNION ALL
                        SELECT s.c FROM empty_dummy d CROSS JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            2\t1
                            3\t0
                            """);

            // Correlated base joined to count subquery
            assertQuery("""
                    SELECT oo.id, l.c
                    FROM orders oo
                    JOIN LATERAL (
                        SELECT r.v::LONG c FROM trades t RIGHT JOIN refunds_zero r ON t.x = r.k WHERE r.k = oo.k
                        EXCEPT
                        SELECT s.c FROM refunds_zero r2 JOIN (SELECT count(*) c FROM trades t WHERE t.k = oo.k) s ON true WHERE r2.k = oo.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            """);
        });
    }

    @Test
    public void testRightFullSpliceNestedSetOpAndUncorrelatedBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 99)");
            execute("CREATE TABLE t (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO t VALUES (10, 1, '2024-01-01T00:00:00Z'), (11, 1, '2024-01-01T00:01:00Z'), (12, 2, '2024-01-01T00:02:00Z')");
            execute("CREATE TABLE e (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE e2 (k INT)");
            execute("CREATE TABLE r_nonempty (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO r_nonempty VALUES (1, '2024-01-01T00:00:00Z'), (2, '2024-01-01T00:02:00Z'), (99, '2024-01-01T00:03:00Z')");
            execute("CREATE TABLE t_empty (id INT, x INT)");

            // Scalar count over RIGHT JOIN with empty right table + plain branch across UNION ALL / UNION / EXCEPT / INTERSECT
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o JOIN LATERAL (
                        SELECT count(*) c1, count(t.x) c2 FROM t RIGHT JOIN e r ON t.x = r.k AND r.k = o.k
                        UNION ALL
                        SELECT 7L, 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1\tc2
                            1\t0\t0
                            1\t7\t7
                            1\t7\t7
                            2\t0\t0
                            2\t7\t7
                            3\t0\t0
                            """);

            // Scalar count over RIGHT JOIN with non-empty right table (id=3 matches r_nonempty k=99 with NULL t -> count(*)=1, count(t.x)=0)
            assertQuery("""
                    SELECT o.id, l.c1, l.c2
                    FROM o JOIN LATERAL (
                        SELECT count(*) c1, count(t.x) c2 FROM t RIGHT JOIN r_nonempty r ON t.x = r.k AND r.k = o.k WHERE r.k = o.k
                        UNION ALL
                        SELECT 7L, 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1\tc2
                            1\t2\t2
                            1\t7\t7
                            1\t7\t7
                            2\t1\t1
                            2\t7\t7
                            3\t1\t0
                            """);

            // FULL JOIN and SPLICE JOIN with scalar count branch
            assertQuery("""
                    SELECT o.id, l.c1
                    FROM o JOIN LATERAL (
                        SELECT count(*) c1 FROM e FULL JOIN e2 r ON e.k = r.k AND r.k = o.k
                        UNION ALL
                        SELECT 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t0
                            1\t7
                            1\t7
                            2\t0
                            2\t7
                            3\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.c1
                    FROM o JOIN LATERAL (
                        SELECT count(*) c1 FROM t SPLICE JOIN e r WHERE t.x = o.k
                        UNION ALL
                        SELECT 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            // 3-way set operation: plain + scalar count + RIGHT JOIN
            assertQuery("""
                    SELECT o.id, l.c1
                    FROM o JOIN LATERAL (
                        SELECT 7L c1 FROM t WHERE t.x = o.k
                        UNION ALL
                        SELECT count(*) FROM t WHERE t.x = o.k
                        UNION ALL
                        SELECT r.k::LONG FROM t RIGHT JOIN e r ON t.x = r.k AND r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            // Wrapped SELECT * over set-op (wildcard must pass outer-ref key internally and exclude it externally)
            assertQuery("""
                    SELECT o.id, l.*
                    FROM o JOIN LATERAL (
                        SELECT * FROM (
                            SELECT count(*) c1 FROM t RIGHT JOIN e r ON t.x = r.k AND r.k = o.k
                            UNION ALL
                            SELECT 7L FROM t WHERE t.x = o.k
                        ) u
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t0
                            1\t7
                            1\t7
                            2\t0
                            2\t7
                            3\t0
                            """);

            // Derived-table SELECT * wrapping count(*) in branch 1
            assertQuery("""
                    SELECT o.id, l.c1
                    FROM o JOIN LATERAL (
                        SELECT * FROM (SELECT count(*) c1 FROM t WHERE t.x = o.k) s
                        UNION ALL
                        SELECT 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            // Nested set operation with tableless constant branch + scalar count in branch 2
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT r.k::LONG c FROM t RIGHT JOIN r_nonempty r ON t.x = r.k WHERE r.k = o.k
                        EXCEPT
                        SELECT * FROM (SELECT 99L c UNION ALL SELECT count(*) c FROM t WHERE t.x = o.k) u
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            2\t2
                            """);

            // Uncorrelated scalar count on empty table in branch 1 + correlated branch 2
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT count(*) c FROM t_empty
                        UNION ALL
                        SELECT t.id::LONG c FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t10
                            1\t11
                            2\t0
                            2\t12
                            3\t0
                            """);

            // Uncorrelated RIGHT JOIN in branch 2 + correlated scalar count in branch 1
            assertQuery("""
                    SELECT o.id, l.c1
                    FROM o JOIN LATERAL (
                        SELECT count(*) c1 FROM t WHERE t.x = o.k
                        UNION ALL
                        SELECT r.k::LONG FROM t RIGHT JOIN e r ON t.x = r.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            2\t1
                            3\t0
                            """);

            // Correlated projection over uncorrelated RIGHT JOIN
            assertQuery("""
                    SELECT o.id, l.k, l.c1
                    FROM o JOIN LATERAL (
                        SELECT o.k k, count(*) c1 FROM t RIGHT JOIN e r ON t.x = r.k
                        UNION ALL
                        SELECT o.k, 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tc1
                            1\t1\t0
                            1\t1\t7
                            1\t1\t7
                            2\t2\t0
                            2\t2\t7
                            3\t99\t0
                            """);
        });
    }

    @Test
    public void testDerivedWildcardsGroupBySampleByAndLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("CREATE TABLE t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t VALUES
                    (10, 1, 100, '2024-01-01T00:00:00Z'),
                    (11, 1, 200, '2024-01-01T00:30:00Z'),
                    (12, 2, 300, '2024-01-01T01:00:00Z')
                    """);
            execute("CREATE TABLE r (k INT, v INT)");
            execute("INSERT INTO r VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE dummy (d INT)");
            execute("INSERT INTO dummy VALUES (1)");

            // Bare NULL-on-empty sum projected through a derived table alongside unused count(*)
            assertQuery("""
                    SELECT o.id, l.s
                    FROM o JOIN LATERAL (
                        SELECT s FROM (SELECT count(*) c, sum(t.x) s FROM t WHERE t.k = o.k) sub
                        UNION ALL
                        SELECT 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\t7
                            1\t7
                            1\t300
                            2\t7
                            2\t300
                            3\tnull
                            """);

            // Nested wildcards over scalar count, bare sum, and compound coalesce(sum, 0)
            assertQuery("""
                    SELECT o.id, l.c, l.s, l.cs
                    FROM o JOIN LATERAL (
                        SELECT * FROM (
                            SELECT * FROM (
                                SELECT count(*) c, sum(t.x) s, coalesce(sum(t.x), 0L) cs FROM t WHERE t.k = o.k
                            ) inner_agg
                        ) mid
                        UNION ALL
                        SELECT 7L, 8L, 9L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2, 3, 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\ts\tcs
                            1\t2\t300\t300
                            1\t7\t8\t9
                            1\t7\t8\t9
                            2\t1\t300\t300
                            2\t7\t8\t9
                            3\t0\tnull\t0
                            """);

            // Wildcard over derived table projecting bare sum alias and count alias
            assertQuery("""
                    SELECT o.id, l.s, l.c
                    FROM o JOIN LATERAL (
                        SELECT * FROM (
                            SELECT s, c FROM (SELECT sum(t.x) s, count(*) c FROM t WHERE t.k = o.k) inner_agg
                        ) mid
                        UNION ALL
                        SELECT 8L, 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\tc
                            1\t8\t7
                            1\t8\t7
                            1\t300\t2
                            2\t8\t7
                            2\t300\t1
                            3\tnull\t0
                            """);

            // GROUP BY above scalar count (self-template-only path) keeps zero-count row for bare count
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT c FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub GROUP BY c
                        UNION ALL
                        SELECT 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            // SAMPLE BY (both calendar-aligned fillStride and ALIGN TO FIRST OBSERVATION sampleBy)
            // and LATEST ON inside set-op branches yield zero rows on empty input (not scalar)
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.k = o.k SAMPLE BY 1h
                        UNION ALL
                        SELECT 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            """);

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT ts, count(*) c FROM t WHERE t.k = o.k SAMPLE BY 1h ALIGN TO FIRST OBSERVATION
                        UNION ALL
                        SELECT ts, 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            """);

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT sum(x) c FROM (SELECT x, k, ts FROM t WHERE k = o.k LATEST ON ts PARTITION BY k)
                        UNION ALL
                        SELECT 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t7
                            1\t7
                            1\t200
                            2\t7
                            2\t300
                            3\tnull
                            """);

            assertQuery("""
                    SELECT o.id, l.x
                    FROM o JOIN LATERAL (
                        SELECT x::LONG x FROM t WHERE k = o.k LATEST ON ts PARTITION BY k
                        UNION ALL
                        SELECT count(*) FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t2
                            1\t200
                            2\t1
                            2\t300
                            3\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE k = o.k LATEST ON ts PARTITION BY k
                        UNION ALL
                        SELECT 7L FROM t WHERE t.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t1
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            // Nested set-op in branch 2
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT 7L c FROM t WHERE t.k = o.k
                        UNION ALL
                        SELECT u.c FROM (
                            SELECT count(*) c FROM t WHERE t.k = o.k
                            UNION ALL
                            SELECT 9L c FROM t WHERE t.k = o.k AND t.id = 12
                        ) u
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            2\t9
                            3\t0
                            """);

            // Single-branch non-set-op self-compensated wrapper (isSetOpBranch == false) and LIMIT in per-side push
            assertQuery("""
                    SELECT o.id, l.c, r.v
                    FROM o
                    JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.k = o.k
                    ) l
                    FULL JOIN r ON o.k = r.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tv
                            1\t2\t1
                            2\t1\t2
                            3\t0\tnull
                            """);

            assertQuery("""
                    SELECT o.id, l.v
                    FROM o
                    JOIN LATERAL (
                        SELECT s.v FROM dummy d CROSS JOIN (SELECT t.x v FROM t WHERE t.k = o.k ORDER BY t.id LIMIT 0, 1) s
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            1\t100
                            2\t300
                            """);

            // Non-strict template checks (single-branch LEFT JOIN LATERAL): window, constant, GROUP BY above count, wildcards
            assertQuery("""
                    SELECT o.id, l.s, l.c, l.c1, l.v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT sum(t.x) + 1 s, count(*) c, count(*) + 1 c1, 1L v FROM t WHERE t.k = o.k
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tc\tc1\tv
                            1\t301\t2\t3\t1
                            2\t301\t1\t2\t1
                            3\tnull\t0\t1\t1
                            """);

            assertQuery("""
                    SELECT o.id, l.c, l.rn
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT c, row_number() OVER () rn FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\trn
                            1\t2\t1
                            2\t1\t1
                            3\t0\t1
                            """);

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT * FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub GROUP BY c
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t1
                            3\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.c, l.v
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT c, 1L v FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub GROUP BY c
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tv
                            1\t2\t1
                            2\t1\t1
                            3\t0\t1
                            """);

            assertQuery("""
                    SELECT o.id, l.c, l.c1
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT *, * FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc\tc1
                            1\t2\t2
                            2\t1\t1
                            3\t0\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.w, l.c
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT * FROM (SELECT sum(c) OVER () w, c FROM (SELECT count(*) c FROM t WHERE t.k = o.k)) sub
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tw\tc
                            1\t2.0\t2
                            2\t1.0\t1
                            3\t0.0\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.s, l.c
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT * FROM (SELECT s, c FROM (SELECT sum(t.x) s, count(*) c FROM t WHERE t.k = o.k)) sub
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tc
                            1\t300\t2
                            2\t300\t1
                            3\tnull\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.x, l.c
                    FROM o
                    LEFT JOIN LATERAL (
                        SELECT * FROM (SELECT g.x, c FROM (SELECT count(*) c FROM t WHERE t.k = o.k) s CROSS JOIN long_sequence(1) g) sub
                    ) l ON true
                    ORDER BY 1
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tx\tc
                            1\t1\t2
                            2\t1\t1
                            3\t1\t0
                            """);

            // GROUP BY and window functions over the scalar count, and a branch that does not select it

            String groupByWildcardSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "SELECT * FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub GROUP BY c "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(groupByWildcardSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t0
                            """);

            String groupByConstSql = "SELECT o.id, l.c, l.v FROM o JOIN LATERAL ("
                    + "SELECT c, 1L v FROM (SELECT count(*) c FROM t WHERE t.k = o.k) sub GROUP BY c "
                    + "UNION ALL SELECT 7L, 1L FROM t WHERE t.k = o.k) l";
            assertQuery(groupByConstSql + " ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\tv
                            1\t2\t1
                            1\t7\t1
                            1\t7\t1
                            2\t1\t1
                            2\t7\t1
                            3\t0\t1
                            """);

            String wildcardWindowSql = "SELECT o.id, l.w FROM o JOIN LATERAL ("
                    + "SELECT * FROM (SELECT sum(c) OVER () w FROM (SELECT count(*) c FROM t WHERE t.k = o.k)) sub "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(wildcardWindowSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tw
                            1\t2.0
                            1\t7.0
                            1\t7.0
                            2\t1.0
                            2\t7.0
                            3\t0.0
                            """);

            String derivedWindowRefSql = "SELECT o.id, l.w FROM o JOIN LATERAL ("
                    + "SELECT w FROM (SELECT sum(c) OVER () w, c FROM (SELECT count(*) c FROM t WHERE t.k = o.k)) sub "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(derivedWindowRefSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tw
                            1\t2.0
                            1\t7.0
                            1\t7.0
                            2\t1.0
                            2\t7.0
                            3\t0.0
                            """);

            String derivedChildWindowRefSql = "SELECT o.id, l.w FROM o JOIN LATERAL ("
                    + "SELECT w FROM (SELECT (sum(c) OVER () + 1.0) w, c FROM (SELECT count(*) c FROM t WHERE t.k = o.k)) sub "
                    + "UNION ALL SELECT 7.0 FROM t WHERE t.k = o.k) l";
            assertQuery(derivedChildWindowRefSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tw
                            1\t3.0
                            1\t7.0
                            1\t7.0
                            2\t2.0
                            2\t7.0
                            3\t1.0
                            """);

            String nonCarrierLiteralSql = "SELECT o.id, l.x FROM o JOIN LATERAL ("
                    + "SELECT g.x FROM (SELECT count(*) c FROM t WHERE t.k = o.k) s CROSS JOIN long_sequence(1) g "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(nonCarrierLiteralSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t1
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t1
                            """);

            String nonCarrierWildcardSql = "SELECT o.id, l.x FROM o JOIN LATERAL ("
                    + "SELECT * FROM (SELECT g.x FROM (SELECT count(*) c FROM t WHERE t.k = o.k) s CROSS JOIN long_sequence(1) g) sub "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(nonCarrierWildcardSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tx
                            1\t1
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            3\t1
                            """);

            // A window function next to an aggregate: the same restriction as outside a LATERAL sub-query
            final String windowMsg = "Window function is not allowed in context of aggregation. Use sub-query.";
            String binOpPosSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "SELECT row_number() OVER () rn, 1L + count(*) c FROM t WHERE t.k = o.k "
                    + "UNION ALL SELECT 1L, 7L FROM t WHERE t.k = o.k) l";
            assertException(binOpPosSql, binOpPosSql.indexOf("row_number"), windowMsg);

            String childWinPosSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "SELECT (row_number() OVER () + 1L) rn, count(*) c FROM t WHERE t.k = o.k "
                    + "UNION ALL SELECT 1L, 7L FROM t WHERE t.k = o.k) l";
            assertException(childWinPosSql, childWinPosSql.indexOf("row_number"), windowMsg);

            String multiArgPosSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "SELECT row_number() OVER () rn, coalesce(abs(sum(t.x)), 0L, 1L) c FROM t WHERE t.k = o.k "
                    + "UNION ALL SELECT 1L, 7L FROM t WHERE t.k = o.k) l";
            assertException(multiArgPosSql, multiArgPosSql.indexOf("row_number"), windowMsg);
        });
    }

    @Test
    public void testFiltersLimitsNestedLateralCollidingOuterColsAndPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, lim INT)");
            execute("INSERT INTO o VALUES (1, 1, 1), (2, 2, 0), (3, 3, 1)");
            execute("CREATE TABLE o2 (id INT, k INT)");
            execute("INSERT INTO o2 VALUES (1, 1), (2, 2), (3, 99)");
            execute("CREATE TABLE t (id INT, k INT, x INT)");
            execute("INSERT INTO t VALUES (10, 1, 1), (11, 1, 99), (12, 2, 2)");
            execute("CREATE TABLE r (k INT)");
            execute("INSERT INTO r VALUES (1), (2)");

            // Filter above scalar count: WHERE c = 0 (keeps zero-count row) and WHERE c > 0 (drops zero-count row)
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT c FROM (SELECT count(*) c FROM t WHERE t.k = o.k) WHERE c = 0
                        UNION ALL
                        SELECT t.id::LONG c FROM t JOIN r ON t.x = r.k WHERE r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t10
                            2\t12
                            3\t0
                            """);

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.k = o.k
                        UNION ALL
                        SELECT c FROM (SELECT count(*) c FROM t WHERE t.k = o.k) WHERE c > 0
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t2
                            2\t1
                            2\t1
                            3\t0
                            """);

            // LIMIT 0 (provably drops scalar count row) and LIMIT 1 (provably keeps scalar count row)
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        (SELECT count(*) c FROM t WHERE t.k = o.k LIMIT 0)
                        UNION ALL
                        SELECT t.id::LONG c FROM t JOIN r ON t.x = r.k WHERE r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t10
                            2\t12
                            """);

            // Bind variable LIMIT re-executed with 1 then 0
            bindVariableService.setLong(0, 1L);
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        (SELECT count(*) c FROM t WHERE t.k = o.k LIMIT $1)
                        UNION ALL
                        SELECT t.id::LONG c FROM t JOIN r ON t.x = r.k WHERE r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t10
                            2\t1
                            2\t12
                            3\t0
                            """);

            bindVariableService.setLong(0, 0L);
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        (SELECT count(*) c FROM t WHERE t.k = o.k LIMIT $1)
                        UNION ALL
                        SELECT t.id::LONG c FROM t JOIN r ON t.x = r.k WHERE r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t10
                            2\t12
                            """);

            // Nested LATERAL (both depth 1 only and mixed depth 1 + depth 2)
            assertQuery("""
                    SELECT o.id, l1.c
                    FROM o JOIN LATERAL (
                        SELECT l2.c FROM o2 JOIN LATERAL (
                            SELECT count(*) c FROM t WHERE t.k = o.k AND t.x = o2.k
                            UNION ALL
                            SELECT t.id::LONG c FROM t WHERE t.k = o.k AND t.x = o2.k
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            1\t1
                            1\t1
                            1\t10
                            1\t11
                            2\t0
                            2\t0
                            2\t1
                            2\t12
                            3\t0
                            3\t0
                            3\t0
                            """);

            // Colliding outer column names across two outer tables (o.k and o2.k, no inner join)
            assertQuery("""
                    SELECT o.id, o2.id id2, l.c
                    FROM o JOIN o2 ON o.id = o2.id
                    JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.k = o.k AND t.x = o2.k
                        UNION ALL
                        SELECT t.id::LONG c FROM t WHERE t.k = o.k AND t.x = o2.k
                    ) l
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tid2\tc
                            1\t1\t1
                            1\t1\t10
                            2\t2\t1
                            2\t2\t12
                            3\t3\t0
                            """);

            // Plan check: outer DISTINCT subquery is shared (not re-scanned per branch)
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.k = o.k
                        UNION ALL
                        SELECT t.id::LONG c FROM t JOIN r ON t.x = r.k WHERE r.k = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .assertsPlanContaining("(Shared)");
        });
    }

    @Test
    public void testMixedDepthNestedLateralAndSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, k2 INT)");
            execute("INSERT INTO o VALUES (1, 1, 10), (2, 2, 20), (3, 99, 99)");
            execute("CREATE TABLE o_empty (id INT, k INT)");
            execute("CREATE TABLE o_single (id INT, k INT)");
            execute("INSERT INTO o_single VALUES (3, 99)");
            execute("CREATE TABLE o2 (k INT, k2 INT)");
            execute("INSERT INTO o2 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t (id INT, x INT, x2 INT)");
            execute("INSERT INTO t VALUES (10, 1, 10), (11, 1, 10), (12, 2, 20)");
            execute("CREATE TABLE e (k INT)");

            // Flipped mixed-depth nested LATERAL: branch 0 correlated at depth 2 only, branch 1 at depth 1 only.
            // Exercises transferring isOuterRefWildcardExcluded and restoreGeneratedColumnsInWildcard().
            assertQuery("""
                    SELECT o.id, l1.*
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.* FROM o2 JOIN LATERAL (
                            SELECT 7L c1 FROM t WHERE t.x = o2.k
                            UNION ALL
                            SELECT count(*) FROM t RIGHT JOIN e r ON t.x = r.k AND r.k = o.k
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t0
                            1\t0
                            1\t7
                            1\t7
                            1\t7
                            2\t0
                            2\t0
                            2\t7
                            2\t7
                            2\t7
                            3\t0
                            3\t0
                            3\t7
                            3\t7
                            3\t7
                            """);

            // Both the inner-depth outer source (d) and the inner set-op branch read depth 1 (single & two outer keys)
            assertQuery("""
                    SELECT o.id, l1.c1
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.c1
                        FROM (SELECT k FROM o2 WHERE o2.k = o.k) d
                        JOIN LATERAL (
                            SELECT count(*) c1 FROM t WHERE t.x = o.k
                            UNION ALL
                            SELECT 7L FROM t WHERE t.x = d.k
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            """);

            assertQuery("""
                    SELECT o.id, l1.c1
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.c1
                        FROM (SELECT k, k2 FROM o2 WHERE o2.k = o.k AND o2.k2 = o.k2) d
                        JOIN LATERAL (
                            SELECT count(*) c1 FROM t WHERE t.x = o.k AND t.x2 = o.k2
                            UNION ALL
                            SELECT 7L FROM t WHERE t.x = d.k AND t.x2 = d.k2
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            """);

            // Only the inner-depth outer source (d) reads depth 1 while innerBranch (SELECT 99L) is uncorrelated
            assertQuery("""
                    SELECT o.id, l1.c1
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.c1
                        FROM (SELECT k FROM o2 WHERE o2.k = o.k) d
                        JOIN LATERAL (
                            SELECT 99L c1
                            UNION ALL
                            SELECT count(*) FROM t WHERE t.x = d.k
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t99
                            2\t1
                            2\t99
                            """);

            // Scalar count joined to another table, with driver and branch both correlated at depth 1
            String corrDriverSql = """
                    SELECT o.id, l1.c1
                    FROM o
                    JOIN LATERAL (
                        SELECT l2.c1
                        FROM (SELECT k FROM o2 WHERE o2.k = o.k) d
                        JOIN LATERAL (
                            SELECT s.c1 FROM (SELECT count(*) c1 FROM t WHERE t.x = o.k) s CROSS JOIN e
                            UNION ALL
                            SELECT 7L FROM t WHERE t.x = d.k
                        ) l2
                    ) l1
                    ORDER BY 1, 2
                    """;
            assertQuery(corrDriverSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t7
                            1\t7
                            2\t7
                            """);
            execute("INSERT INTO e VALUES (5)");
            assertQuery(corrDriverSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t7
                            1\t7
                            2\t1
                            2\t7
                            """);

            // Empty outer table and single-row unmatched outer table
            assertQuery("""
                    SELECT o.id, l.c
                    FROM o_empty o
                    JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.x = o.k
                        UNION ALL
                        SELECT 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\tc\n");

            assertQuery("""
                    SELECT o.id, l.c
                    FROM o_single o
                    JOIN LATERAL (
                        SELECT count(*) c FROM t WHERE t.x = o.k
                        UNION ALL
                        SELECT 7L FROM t WHERE t.x = o.k
                    ) l
                    ORDER BY 1, 2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            3\t0
                            """);

            // SQL contexts: CTE, outer GROUP BY, WHERE, ORDER BY + negative LIMIT, and independent oracle comparison
            assertQuery("""
                    WITH cte AS (
                        SELECT o.id, l.c
                        FROM o
                        JOIN LATERAL (
                            SELECT count(*) c FROM t WHERE t.x = o.k
                            UNION ALL
                            SELECT t.id::LONG FROM t WHERE t.x = o.k
                        ) l
                    )
                    SELECT id, count(*) rows_out, sum(c) total_c
                    FROM cte
                    GROUP BY id
                    ORDER BY id
                    LIMIT -2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\trows_out\ttotal_c
                            2\t2\t13
                            3\t1\t0
                            """);

            assertSqlCursors(
                    """
                            SELECT o.id, coalesce(agg.c, 0L) c
                            FROM o
                            LEFT JOIN (SELECT x, count(*) c FROM t GROUP BY x) agg ON agg.x = o.k
                            UNION ALL
                            SELECT o.id, t.id::LONG c
                            FROM o
                            JOIN t ON t.x = o.k
                            ORDER BY 1, 2
                            """,
                    """
                            SELECT o.id, l.c
                            FROM o
                            JOIN LATERAL (
                                SELECT count(*) c FROM t WHERE t.x = o.k
                                UNION ALL
                                SELECT t.id::LONG c FROM t WHERE t.x = o.k
                            ) l
                            ORDER BY 1, 2
                            """
            );
        });
    }

    @Test
    public void testBindLimitZeroOverScalarSumHoldsNoRostiMemory() throws Exception {
        final LongList tables = new LongList();
        configOverrideRostiAllocFacade(new RostiAllocFacadeImpl() {
            @Override
            public long alloc(ColumnTypes types, long capacity) {
                final long pRosti = super.alloc(types, capacity);
                tables.add(pRosti);
                return pRosti;
            }
        });
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE t (id INT, k INT, x INT)");
            execute("INSERT INTO t VALUES (1, 1, 1), (2, 1, 3)");
            final String sql = "SELECT o.id, l.s FROM o JOIN LATERAL ("
                    + "(SELECT sum(t.x) s FROM t WHERE t.k = o.k LIMIT $1) "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l ORDER BY 1, 2";
            bindVariableService.setLong(0, 0L);
            printSql("EXPLAIN " + sql);
            TestUtils.assertContains(sink, "vectorized: true");
            tables.clear();

            final long rostiBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(0, tables.size());
                Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(
                                """
                                        id\ts
                                        1\t7
                                        1\t7
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true,
                                sink
                        );
                    }
                    long tableMemory = 0;
                    for (int j = 0, n = tables.size(); j < n; j++) {
                        final long pRosti = tables.getQuick(j);
                        Assert.assertEquals(Numbers.ceilPow2(GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE) - 1, Rosti.getCapacity(pRosti));
                        tableMemory += Rosti.getAllocMemory(pRosti);
                    }
                    // Each vectorized GROUP BY also holds the map of its NULL key, at the minimized capacity.
                    tableMemory += nullKeyMapMemory(factory);
                    Assert.assertEquals(rostiBefore + tableMemory, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                }
            }
            Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
        });
    }

    @Test
    public void testScalarAggregateUnderOtherClausesInSetOp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, k INT, lim INT)");
            execute("INSERT INTO o VALUES (1, 1, 1), (2, 2, 0)");
            execute("CREATE TABLE t (id INT, k INT, x INT)");
            execute("INSERT INTO t VALUES (1, 1, 1), (2, 1, 3)");
            execute("CREATE TABLE e (k INT)");
            execute("INSERT INTO e VALUES (1), (5)");
            execute("CREATE TABLE e2 (k INT)");
            execute("INSERT INTO e2 VALUES (8), (9)");

            // Filter above scalar aggregate (projects both c and s)
            String multiColFilterSql = "SELECT o.id, l.c, l.s FROM o JOIN LATERAL ("
                    + "SELECT c, s FROM (SELECT count(*) c, sum(t.x) s FROM t WHERE t.k = o.k) WHERE c = 0 "
                    + "UNION ALL SELECT 7L, 8L FROM t WHERE t.k = o.k) l";
            assertQuery(multiColFilterSql + " ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc\ts
                            1\t7\t8
                            1\t7\t8
                            2\t0\tnull
                            """);

            // Correlated scalar-aggregate FROM subquery joined to a table
            String fromAggJoinSql = "SELECT o.id, l.c1 FROM o JOIN LATERAL ("
                    + "SELECT s.c1 FROM (SELECT count(*) c1 FROM t RIGHT JOIN e r ON t.x = r.k AND r.k = o.k) s CROSS JOIN e2 "
                    + "UNION ALL SELECT 7L FROM t WHERE t.x = o.k) l";
            assertQuery(fromAggJoinSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc1
                            1\t2
                            1\t2
                            1\t7
                            2\t2
                            2\t2
                            """);

            // Window function alongside scalar aggregate: the same restriction as outside a LATERAL sub-query
            String windowBesideCountSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "SELECT count(*) c, row_number() OVER () rn FROM t WHERE t.k = o.k "
                    + "UNION ALL SELECT 7L, 1L FROM t WHERE t.k = o.k) l";
            assertException(windowBesideCountSql, windowBesideCountSql.indexOf("row_number"), "Window function is not allowed in context of aggregation. Use sub-query.");

            // Unqualified bare outer column in SELECT alongside scalar aggregate
            String bareOuterColSql = "SELECT o.id, l.lim, l.c FROM o JOIN LATERAL ("
                    + "SELECT lim, count(*) c FROM t WHERE t.k = o.k "
                    + "UNION ALL SELECT 1, 7L FROM t WHERE t.k = o.k) l";
            assertQuery(bareOuterColSql + " ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlim\tc
                            1\t1\t2
                            1\t1\t7
                            1\t1\t7
                            2\t0\t0
                            """);

            // Bind variable LIMIT over a scalar sum
            bindVariableService.setLong(0, 1L);
            String bindSumLimitSql = "SELECT o.id, l.s FROM o JOIN LATERAL ("
                    + "(SELECT sum(t.x) s FROM t WHERE t.k = o.k LIMIT $1) "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(bindSumLimitSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\t4
                            1\t7
                            1\t7
                            2\tnull
                            """);
            bindVariableService.setLong(0, 0L);
            assertQuery(bindSumLimitSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts
                            1\t7
                            1\t7
                            """);

            // LIMIT that names an outer column, over a scalar count
            String corrLimitSql = "SELECT o.id, l.c FROM o JOIN LATERAL ("
                    + "(SELECT count(*) c FROM t WHERE t.k = o.k LIMIT o.lim) "
                    + "UNION ALL SELECT 7L FROM t WHERE t.k = o.k) l";
            assertQuery(corrLimitSql + " ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t2
                            1\t7
                            1\t7
                            """);
        });
    }

    // The memory of the maps of the NULL key that the vectorized GROUP BYs of the query hold, each counted
    // once, as the plan names them, also as the build side of a join.
    private static long nullKeyMapMemory(RecordCursorFactory factory) {
        final ObjList<GroupByRecordCursorFactory> groupBys = new ObjList<>();
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                collect(p);
                return super.child(p);
            }

            @Override
            public PlanSink child(CharSequence outer, Plannable inner) {
                collect(inner);
                return super.child(outer, inner);
            }

            private void collect(Plannable p) {
                if (p instanceof GroupByRecordCursorFactory groupBy && groupBys.indexOf(groupBy) < 0) {
                    groupBys.add(groupBy);
                }
            }
        };
        sink.of(factory, sqlExecutionContext);
        Assert.assertTrue(groupBys.size() > 0);
        // A GROUP BY whose cursor never opened holds no map.
        long memory = 0;
        for (int i = 0, n = groupBys.size(); i < n; i++) {
            memory += groupBys.getQuick(i).getNullKeyMapMemory();
        }
        return memory;
    }
}
