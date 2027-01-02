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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.OuterCrossJoinRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class JoinPlanningTest extends AbstractCairoTest {
    private static final String LEADING_CROSS_PLAN = """
            Cross Join
                PageFrame
                    Row forward scan
                    Frame forward scan on: lp_cross_a
                Materialize
                    Hash Join Light
                      condition: c.k=b.k
                        PageFrame
                            Row forward scan
                            Frame forward scan on: lp_cross_b
                        Hash
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_cross_c
            """;
    private static final String TRAILING_CROSS_PLAN = """
            Cross Join
                Hash Join Light
                  condition: c.k=b.k
                    PageFrame
                        Row forward scan
                        Frame forward scan on: lp_cross_b
                    Hash
                        PageFrame
                            Row forward scan
                            Frame forward scan on: lp_cross_c
                PageFrame
                    Row forward scan
                    Frame forward scan on: lp_cross_a
            """;

    @Test
    public void testConnectedTimestampLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m JOIN q ON m.id=q.id");
    }

    @Test
    public void testCorrelatedLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m CROSS JOIN LATERAL (SELECT q.id FROM q WHERE q.id=m.id) l");
    }

    @Test
    public void testFixedLeadingCrossMaterializesIndependentComponents() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts, ARRAY[1.0,2.0] arr FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE q AS (SELECT 1 id FROM long_sequence(1))");
            execute("CREATE TABLE b AS (SELECT 1 k, x v FROM long_sequence(3))");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(1))");
            assertQuery("SELECT count(),sum(b.v) FROM m CROSS JOIN UNNEST(m.arr) u CROSS JOIN b JOIN c ON b.k=c.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("└─Cross Join", "└─Build", "└─Hash Join")
                    .returns("count\tsum\n18\t36\n");
            assertQuery("SELECT count(),sum(b.v) FROM m CROSS JOIN LATERAL (SELECT * FROM q) l CROSS JOIN b JOIN c ON b.k=c.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("├─Cross Join", "│ └─Hash Join")
                    .returns("count\tsum\n9\t18\n");
            assertQuery("SELECT count(),sum(b.v) FROM m CROSS JOIN b CROSS JOIN LATERAL (SELECT * FROM q WHERE q.id=b.k) l JOIN c ON b.k=c.k")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("└─Cross Join", "└─Hash Join", "├─Hash Join")
                    .returns("count\tsum\n9\t18\n");
            assertQuery("SELECT twap(m.id,m.ts),sum(b.v) FROM m CROSS JOIN b JOIN c ON b.k=c.k LEFT JOIN q ON true")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("├─Cross Join", "│ └─Build", "│   └─Hash Join")
                    .returns("twap\tsum\n1.5\t18\n");
        });
    }

    @Test
    public void testLeftFalseLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m LEFT JOIN q ON false");
    }

    @Test
    public void testLeftResidualLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m LEFT JOIN q ON m.id<q.id AND q.id-m.id=1");
    }

    @Test
    public void testLeftTrueLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m LEFT JOIN (SELECT * FROM q LIMIT 1) q ON true");
    }

    @Test
    public void testCompileTimeWhereConjunctsKeepTheirOwnBooleanValidation() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final ObjList<String> joins = new ObjList<>(
                    "JOIN lp_join_r r ON l.k=r.k", "CROSS JOIN lp_join_r r",
                    "LEFT JOIN lp_join_r r ON l.k=r.k", "RIGHT JOIN lp_join_r r ON l.k=r.k",
                    "FULL JOIN lp_join_r r ON l.k=r.k");
            {
                final int i = 0;
                final String prefix = "SELECT l.id FROM lp_join_l l " + joins.getQuick(i) + " WHERE ";
                assertQuery(prefix + "l.id>0 AND null").noLeakCheck().fails(74, "boolean expression expected");
                assertQuery(prefix + "null AND l.id>0").noLeakCheck().fails(63, "boolean expression expected");
                assertQuery(prefix + "true AND null").noLeakCheck().fails(72, "boolean expression expected");
                assertRows(prefix + "null AND true ORDER BY l.id", false, "id\n");
            }
            {
                final int i = 1;
                final String prefix = "SELECT l.id FROM lp_join_l l " + joins.getQuick(i) + " WHERE ";
                assertQuery(prefix + "l.id>0 AND null").noLeakCheck().fails(69, "boolean expression expected");
                assertQuery(prefix + "null AND l.id>0").noLeakCheck().fails(58, "boolean expression expected");
                assertQuery(prefix + "true AND null").noLeakCheck().fails(67, "boolean expression expected");
                assertRows(prefix + "null AND true ORDER BY l.id", false, "id\n");
            }
            {
                final int i = 2;
                final String prefix = "SELECT l.id FROM lp_join_l l " + joins.getQuick(i) + " WHERE ";
                assertQuery(prefix + "l.id>0 AND null").noLeakCheck().fails(79, "boolean expression expected");
                assertQuery(prefix + "null AND l.id>0").noLeakCheck().fails(68, "boolean expression expected");
                assertQuery(prefix + "true AND null").noLeakCheck().fails(77, "boolean expression expected");
                assertRows(prefix + "null AND true ORDER BY l.id", false, "id\n");
            }
            {
                final int i = 3;
                final String prefix = "SELECT l.id FROM lp_join_l l " + joins.getQuick(i) + " WHERE ";
                assertQuery(prefix + "l.id>0 AND null").noLeakCheck().fails(80, "boolean expression expected");
                assertQuery(prefix + "null AND l.id>0").noLeakCheck().fails(69, "boolean expression expected");
                assertQuery(prefix + "true AND null").noLeakCheck().fails(78, "boolean expression expected");
                assertRows(prefix + "null AND true ORDER BY l.id", false, "id\n");
            }
            {
                final int i = 4;
                final String prefix = "SELECT l.id FROM lp_join_l l " + joins.getQuick(i) + " WHERE ";
                assertQuery(prefix + "l.id>0 AND null").noLeakCheck().fails(79, "boolean expression expected");
                assertQuery(prefix + "null AND l.id>0").noLeakCheck().fails(68, "boolean expression expected");
                assertQuery(prefix + "true AND null").noLeakCheck().fails(77, "boolean expression expected");
                assertRows(prefix + "null AND true ORDER BY l.id", false, "id\n");
            }
            // Failed constant-group validation also releases the already bound
            // native IN preparation. The following compilation must still work.
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k "
                    + "WHERE l.id IN (1,2,3) AND null").noLeakCheck().fails(83, "boolean expression expected");
            assertRows("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k "
                            + "WHERE l.id IN (1,2,3) ORDER BY l.id", false,
                    """
                            id
                            1
                            1
                            2
                            3
                            """);
        });
    }

    @Test
    public void testCrossBeforeKeyedJoinFreesItsCursorWhenNullingJoinFailsToOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_ocf_a (k INT, x INT)");
            execute("CREATE TABLE lp_ocf_b (k INT)");
            execute("CREATE TABLE lp_ocf_c (y INT)");
            execute("CREATE TABLE lp_ocf_d (k INT)");
            execute("INSERT INTO lp_ocf_a VALUES (1, 1), (2, 2)");
            execute("INSERT INTO lp_ocf_b VALUES (1), (2)");
            execute("INSERT INTO lp_ocf_c VALUES (10), (20)");
            execute("INSERT INTO lp_ocf_d VALUES (2), (5)");
            final String sql = "SELECT a.k, c.y, d.k dk FROM lp_ocf_a a CROSS JOIN lp_ocf_c c "
                    + "JOIN lp_ocf_b b ON a.k = b.k RIGHT JOIN lp_ocf_d d ON a.x = d.k";
            final String expected = """
                    k	y	dk
                    2	10	2
                    2	20	2
                    null	null	5
                    """;
            if (isBatchEngine()) {
                // Legacy wrapMasterFactory() open-failure injection hook exists only on OuterCrossJoinRecordCursorFactory.
                assertQuery(sql).noLeakCheck().noRandomAccess().withBatchPlanContaining("Outer Cross Join").returns(expected);
                return;
            }
            try (RecordCursorFactory factory = select(sql)) {
                RecordCursorFactory base = factory;
                while (!(base instanceof OuterCrossJoinRecordCursorFactory)) {
                    base = base.getBaseFactory();
                }
                final OuterCrossJoinRecordCursorFactory join = (OuterCrossJoinRecordCursorFactory) base;
                final FailingOpenFactory master = (FailingOpenFactory) join.wrapMasterFactory(FailingOpenFactory::new);
                final CairoException failure = Assert.assertThrows(CairoException.class, () -> factory.getCursor(sqlExecutionContext));
                TestUtils.assertContains(failure.getFlyweightMessage(), "outer join failed to open");
                master.isFailing = false;
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().returns(expected);
            }
        });
    }

    @Test
    public void testCrossBeforeKeyedJoinJoinsAfterEquiNullingJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_ocj_a (k INT, x INT)");
            execute("CREATE TABLE lp_ocj_b (k INT)");
            execute("CREATE TABLE lp_ocj_c (y INT)");
            execute("CREATE TABLE lp_ocj_e (y INT)");
            execute("CREATE TABLE lp_ocj_d (k INT)");
            execute("INSERT INTO lp_ocj_a VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO lp_ocj_b VALUES (1), (1), (2), (3)");
            execute("INSERT INTO lp_ocj_c VALUES (10), (20)");
            execute("INSERT INTO lp_ocj_d VALUES (2), (5)");
            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                for (String cross : new String[]{"lp_ocj_c", "lp_ocj_e"}) {
                    assertQuery("SELECT a.k ak, c.y, b.k bk, d.k dk FROM lp_ocj_a a CROSS JOIN " + cross + " c JOIN lp_ocj_b b ON a.k = b.k "
                            + joinType + " JOIN lp_ocj_d d ON a.x = d.k ORDER BY dk, ak, y")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -----------------------------------------------------
                                    |  Id | Operation              | Table    | Workers |
                                    -----------------------------------------------------
                                    |   0 | Sort                   |          |       1 |
                                    |   1 | └─Projection           |          |       1 |
                                    |   2 |   └─Outer Cross Join   |          |       1 |
                                    |*  3 |     ├─%-16s |          |       1 |
                                    |*  4 |     │ ├─Hash Join      |          |       1 |
                                    |   5 |     │ │ ├─Table Scan   | lp_ocj_b |       1 |
                                    |   6 |     │ │ └─Hash Build   |          |       1 |
                                    |   7 |     │ │   └─Table Scan | lp_ocj_a |       1 |
                                    |   8 |     │ └─Hash Build     |          |       1 |
                                    |   9 |     │   └─Table Scan   | lp_ocj_d |       1 |
                                    |  10 |     └─Build            |          |       1 |
                                    |  11 |       └─Table Scan     | %s |       1 |
                                    -----------------------------------------------------
                                    
                                       0 - keys: [dk, ak, y]
                                       1 - columns: [a.k AS ak, c.y, b.k AS bk, d.k AS dk]
                                       3 - condition: a.x = d.k
                                       4 - condition: a.k = b.k
                                    """.formatted(joinType.equals("RIGHT") ? "Hash Right Join" : "Hash Full Join", cross))
                            .withPlan("""
                                    Encode sort
                                      keys: [dk, ak, y]
                                        SelectedRecord
                                            Outer Cross Join
                                                Hash %s Outer Join Light
                                                  condition: d.k=a.x
                                                    Filter filter: exists(c)
                                                        Hash Join Light
                                                          condition: b.k=a.k
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: lp_ocj_b
                                                            Hash
                                                                PageFrame
                                                                    Row forward scan
                                                                    Frame forward scan on: lp_ocj_a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_ocj_d
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: %s
                                    """.formatted(joinType.equals("RIGHT") ? "Right" : "Full", cross))
                            .returns(cross.equals("lp_ocj_e")
                                    ? """
                                    ak	y	bk	dk
                                    null	null	null	2
                                    null	null	null	5
                                    """
                                    : joinType.equals("RIGHT")
                                      ? """
                                    ak	y	bk	dk
                                    2	10	2	2
                                    2	20	2	2
                                    null	null	null	5
                                    """
                                      : """
                                    ak	y	bk	dk
                                    1	10	1	null
                                    1	10	1	null
                                    1	20	1	null
                                    1	20	1	null
                                    3	10	3	null
                                    3	20	3	null
                                    2	10	2	2
                                    2	20	2	2
                                    null	null	null	5
                                    """);
                }
                assertQuery("SELECT count(*), sum(c.y), sum(d.k) FROM lp_ocj_a a CROSS JOIN lp_ocj_c c JOIN lp_ocj_b b ON a.k = b.k "
                        + joinType + " JOIN lp_ocj_d d ON a.x = d.k")
                        .noLeakCheck()
                        .fullFatJoins()
                        .noRandomAccess()
                        .expectSize()
                        .returns(joinType.equals("RIGHT")
                                ? """
                                count	sum	sum1
                                3	30	9
                                """
                                : """
                                count	sum	sum1
                                9	120	9
                                """);
            }
            assertQuery("SELECT a.k ak, c.y, d.k dk FROM lp_ocj_a a CROSS JOIN lp_ocj_c c JOIN lp_ocj_b b ON a.k = b.k "
                    + "RIGHT JOIN lp_ocj_d d ON a.x = d.k WHERE coalesce(a.x, 0) < d.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            |  Id | Operation              | Table    | Workers |
                            -----------------------------------------------------
                            |   0 | Projection             |          |       1 |
                            |   1 | └─Outer Cross Join     |          |       1 |
                            |*  2 |   ├─Filter             |          |       1 |
                            |*  3 |   │ └─Hash Right Join  |          |       1 |
                            |*  4 |   │   ├─Hash Join      |          |       1 |
                            |   5 |   │   │ ├─Table Scan   | lp_ocj_b |       1 |
                            |   6 |   │   │ └─Hash Build   |          |       1 |
                            |   7 |   │   │   └─Table Scan | lp_ocj_a |       1 |
                            |   8 |   │   └─Hash Build     |          |       1 |
                            |   9 |   │     └─Table Scan   | lp_ocj_d |       1 |
                            |  10 |   └─Build              |          |       1 |
                            |  11 |     └─Table Scan       | lp_ocj_c |       1 |
                            -----------------------------------------------------
                            
                               0 - columns: [a.k AS ak, c.y, d.k AS dk]
                               2 - filter: coalesce(a.x, 0) < d.k
                               3 - condition: a.x = d.k
                               4 - condition: a.k = b.k
                            """)
                    .withPlan("""
                            SelectedRecord
                                Outer Cross Join
                                    Filter filter: coalesce(a.x,0)<d.k
                                        Hash Right Outer Join Light
                                          condition: d.k=a.x
                                            Filter filter: exists(c)
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_ocj_b
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_ocj_a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_ocj_d
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_ocj_c
                            """)
                    .returns("""
                            ak	y	dk
                            null	null	5
                            """);
            assertQuery("SELECT a.k ak, c.y, d.k dk FROM lp_ocj_a a CROSS JOIN lp_ocj_c c JOIN lp_ocj_b b ON a.k = b.k "
                    + "RIGHT JOIN lp_ocj_d d ON a.x = d.k WHERE d.k > 2 OR c.y > 10 ORDER BY dk")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            |  Id | Operation                | Table    | Workers |
                            -------------------------------------------------------
                            |   0 | Sort                     |          |       1 |
                            |   1 | └─Projection             |          |       1 |
                            |*  2 |   └─Filter               |          |       1 |
                            |   3 |     └─Outer Cross Join   |          |       1 |
                            |*  4 |       ├─Hash Right Join  |          |       1 |
                            |*  5 |       │ ├─Hash Join      |          |       1 |
                            |   6 |       │ │ ├─Table Scan   | lp_ocj_b |       1 |
                            |   7 |       │ │ └─Hash Build   |          |       1 |
                            |   8 |       │ │   └─Table Scan | lp_ocj_a |       1 |
                            |   9 |       │ └─Hash Build     |          |       1 |
                            |  10 |       │   └─Table Scan   | lp_ocj_d |       1 |
                            |  11 |       └─Build            |          |       1 |
                            |  12 |         └─Table Scan     | lp_ocj_c |       1 |
                            -------------------------------------------------------
                            
                               0 - keys: [dk]
                               1 - columns: [a.k AS ak, c.y, d.k AS dk]
                               2 - filter: d.k > 2 OR c.y > 10
                               4 - condition: a.x = d.k
                               5 - condition: a.k = b.k
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [dk]
                                SelectedRecord
                                    Filter filter: (2<d.k or 10<c.y)
                                        Outer Cross Join
                                            Hash Right Outer Join Light
                                              condition: d.k=a.x
                                                Filter filter: exists(c)
                                                    Hash Join Light
                                                      condition: b.k=a.k
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_ocj_b
                                                        Hash
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: lp_ocj_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_ocj_d
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_ocj_c
                            """)
                    .returns("""
                            ak	y	dk
                            2	20	2
                            null	null	5
                            """);
        });
    }

    @Test
    public void testCrossBeforeKeyedJoinJoinsAfterNonEquiNullingJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (k INT, x INT)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (y INT)");
            execute("CREATE TABLE lp_cross_d (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO lp_cross_b VALUES (1), (2)");
            execute("INSERT INTO lp_cross_c VALUES (10), (20)");
            execute("INSERT INTO lp_cross_d VALUES (2)");
            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                final String nullingJoin = joinType.equals("RIGHT") ? "Right" : "Full";
                assertQuery("SELECT a.k, c.y, d.k dk FROM lp_cross_a a CROSS JOIN lp_cross_c c JOIN lp_cross_b b ON a.k = b.k "
                        + joinType + " JOIN lp_cross_d d ON a.x >= d.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlan(joinType.equals("RIGHT")
                                ? """
                                -----------------------------------------------------------
                                |  Id | Operation                  | Table      | Workers |
                                -----------------------------------------------------------
                                |   0 | Projection                 |            |       1 |
                                |   1 | └─Outer Cross Join         |            |       1 |
                                |*  2 |   ├─Nested Loop Right Join |            |       1 |
                                |*  3 |   │ ├─Hash Join            |            |       1 |
                                |   4 |   │ │ ├─Table Scan         | lp_cross_a |       1 |
                                |   5 |   │ │ └─Hash Build         |            |       1 |
                                |   6 |   │ │   └─Table Scan       | lp_cross_b |       1 |
                                |   7 |   │ └─Build                |            |       1 |
                                |   8 |   │   └─Table Scan         | lp_cross_d |       1 |
                                |   9 |   └─Build                  |            |       1 |
                                |  10 |     └─Table Scan           | lp_cross_c |       1 |
                                -----------------------------------------------------------
                                
                                   0 - columns: [a.k, c.y, d.k AS dk]
                                   2 - filter: a.x >= d.k
                                   3 - condition: a.k = b.k
                                """
                                : """
                                ----------------------------------------------------------
                                |  Id | Operation                 | Table      | Workers |
                                ----------------------------------------------------------
                                |   0 | Projection                |            |       1 |
                                |   1 | └─Outer Cross Join        |            |       1 |
                                |*  2 |   ├─Nested Loop Full Join |            |       1 |
                                |*  3 |   │ ├─Hash Join           |            |       1 |
                                |   4 |   │ │ ├─Table Scan        | lp_cross_a |       1 |
                                |   5 |   │ │ └─Hash Build        |            |       1 |
                                |   6 |   │ │   └─Table Scan      | lp_cross_b |       1 |
                                |   7 |   │ └─Build               |            |       1 |
                                |   8 |   │   └─Table Scan        | lp_cross_d |       1 |
                                |   9 |   └─Build                 |            |       1 |
                                |  10 |     └─Table Scan          | lp_cross_c |       1 |
                                ----------------------------------------------------------
                                
                                   0 - columns: [a.k, c.y, d.k AS dk]
                                   2 - filter: a.x >= d.k
                                   3 - condition: a.k = b.k
                                """)
                        .withPlan("""
                                SelectedRecord
                                    Outer Cross Join
                                        Nested Loop %s Join
                                          filter: a.x>=d.k
                                            Filter filter: exists(c)
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_cross_a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_cross_b
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_d
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cross_c
                                """.formatted(nullingJoin))
                        .returns(joinType.equals("RIGHT")
                                ? """
                                k	y	dk
                                2	10	2
                                2	20	2
                                """
                                : """
                                k	y	dk
                                1	10	null
                                1	20	null
                                2	10	2
                                2	20	2
                                """);
                assertQuery("SELECT a.k, c.y, d.k dk, b2.k bk FROM lp_cross_a a CROSS JOIN lp_cross_c c JOIN lp_cross_b b ON a.k = b.k "
                        + joinType + " JOIN lp_cross_d d ON a.x >= d.k JOIN lp_cross_b b2 ON b2.k = d.k")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withBatchPlan(joinType.equals("RIGHT")
                                ? """
                                -------------------------------------------------------------
                                |  Id | Operation                    | Table      | Workers |
                                -------------------------------------------------------------
                                |   0 | Projection                   |            |       1 |
                                |*  1 | └─Hash Join                  |            |       1 |
                                |   2 |   ├─Outer Cross Join         |            |       1 |
                                |*  3 |   │ ├─Nested Loop Right Join |            |       1 |
                                |*  4 |   │ │ ├─Hash Join            |            |       1 |
                                |   5 |   │ │ │ ├─Table Scan         | lp_cross_a |       1 |
                                |   6 |   │ │ │ └─Hash Build         |            |       1 |
                                |   7 |   │ │ │   └─Table Scan       | lp_cross_b |       1 |
                                |   8 |   │ │ └─Build                |            |       1 |
                                |   9 |   │ │   └─Table Scan         | lp_cross_d |       1 |
                                |  10 |   │ └─Build                  |            |       1 |
                                |  11 |   │   └─Table Scan           | lp_cross_c |       1 |
                                |  12 |   └─Hash Build               |            |       1 |
                                |  13 |     └─Table Scan             | lp_cross_b |       1 |
                                -------------------------------------------------------------
                                
                                   0 - columns: [a.k, c.y, d.k AS dk, b2.k AS bk]
                                   1 - condition: d.k = b2.k
                                   3 - filter: a.x >= d.k
                                   4 - condition: a.k = b.k
                                """
                                : """
                                ------------------------------------------------------------
                                |  Id | Operation                   | Table      | Workers |
                                ------------------------------------------------------------
                                |   0 | Projection                  |            |       1 |
                                |*  1 | └─Hash Join                 |            |       1 |
                                |   2 |   ├─Outer Cross Join        |            |       1 |
                                |*  3 |   │ ├─Nested Loop Full Join |            |       1 |
                                |*  4 |   │ │ ├─Hash Join           |            |       1 |
                                |   5 |   │ │ │ ├─Table Scan        | lp_cross_a |       1 |
                                |   6 |   │ │ │ └─Hash Build        |            |       1 |
                                |   7 |   │ │ │   └─Table Scan      | lp_cross_b |       1 |
                                |   8 |   │ │ └─Build               |            |       1 |
                                |   9 |   │ │   └─Table Scan        | lp_cross_d |       1 |
                                |  10 |   │ └─Build                 |            |       1 |
                                |  11 |   │   └─Table Scan          | lp_cross_c |       1 |
                                |  12 |   └─Hash Build              |            |       1 |
                                |  13 |     └─Table Scan            | lp_cross_b |       1 |
                                ------------------------------------------------------------
                                
                                   0 - columns: [a.k, c.y, d.k AS dk, b2.k AS bk]
                                   1 - condition: d.k = b2.k
                                   3 - filter: a.x >= d.k
                                   4 - condition: a.k = b.k
                                """)
                        .withPlan("""
                                SelectedRecord
                                    Hash Join Light
                                      condition: b2.k=d.k
                                        Outer Cross Join
                                            Nested Loop %s Join
                                              filter: a.x>=d.k
                                                Filter filter: exists(c)
                                                    Hash Join Light
                                                      condition: b.k=a.k
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_cross_a
                                                        Hash
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: lp_cross_b
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_cross_d
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_b
                                """.formatted(nullingJoin))
                        .returns("""
                                k	y	dk	bk
                                2	10	2	2
                                2	20	2	2
                                """);
            }
        });
    }

    @Test
    public void testCrossBeforeKeyedJoinReadByNullingJoinJoinsAfterIt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_ocy_x (k INT, v SYMBOL)");
            execute("CREATE TABLE lp_ocy_y (k INT)");
            execute("CREATE TABLE lp_ocy_c (s SYMBOL)");
            execute("CREATE TABLE lp_ocy_d (k INT)");
            execute("INSERT INTO lp_ocy_x VALUES (1, 'p'), (2, 'q'), (3, 'r')");
            execute("INSERT INTO lp_ocy_y VALUES (1), (1), (2), (4)");
            execute("INSERT INTO lp_ocy_c VALUES ('m'), ('n')");
            execute("INSERT INTO lp_ocy_d VALUES (1), (3), (5)");
            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                assertQuery("SELECT x.v, c.s, y.k yk, d.k dk FROM lp_ocy_x x CROSS JOIN lp_ocy_c c JOIN lp_ocy_y y ON x.k = y.k "
                        + joinType + " JOIN lp_ocy_d d ON y.k = d.k ORDER BY dk, v, s")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------------
                                |  Id | Operation              | Table    | Workers |
                                -----------------------------------------------------
                                |   0 | Sort                   |          |       1 |
                                |   1 | └─Projection           |          |       1 |
                                |   2 |   └─Outer Cross Join   |          |       1 |
                                |*  3 |     ├─%-16s |          |       1 |
                                |*  4 |     │ ├─Hash Join      |          |       1 |
                                |   5 |     │ │ ├─Table Scan   | lp_ocy_y |       1 |
                                |   6 |     │ │ └─Hash Build   |          |       1 |
                                |   7 |     │ │   └─Table Scan | lp_ocy_x |       1 |
                                |   8 |     │ └─Hash Build     |          |       1 |
                                |   9 |     │   └─Table Scan   | lp_ocy_d |       1 |
                                |  10 |     └─Build            |          |       1 |
                                |  11 |       └─Table Scan     | lp_ocy_c |       1 |
                                -----------------------------------------------------
                                
                                   0 - keys: [dk, v, s]
                                   1 - columns: [x.v, c.s, y.k AS yk, d.k AS dk]
                                   3 - condition: y.k = d.k
                                   4 - condition: x.k = y.k
                                """.formatted(joinType.equals("RIGHT") ? "Hash Right Join" : "Hash Full Join"))
                        .withPlan("""
                                Encode sort
                                  keys: [dk, v, s]
                                    SelectedRecord
                                        Outer Cross Join
                                            Hash %s Outer Join Light
                                              condition: d.k=y.k
                                                Filter filter: exists(c)
                                                    Hash Join Light
                                                      condition: y.k=x.k
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_ocy_y
                                                        Hash
                                                            PageFrame
                                                                Row forward scan
                                                                Frame forward scan on: lp_ocy_x
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_ocy_d
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_ocy_c
                                """.formatted(joinType.equals("RIGHT") ? "Right" : "Full"))
                        .returns(joinType.equals("RIGHT")
                                ? """
                                v	s	yk	dk
                                p	m	1	1
                                p	m	1	1
                                p	n	1	1
                                p	n	1	1
                                		null	3
                                		null	5
                                """
                                : """
                                v	s	yk	dk
                                q	m	2	null
                                q	n	2	null
                                p	m	1	1
                                p	m	1	1
                                p	n	1	1
                                p	n	1	1
                                		null	3
                                		null	5
                                """);
            }
            assertQuery("SELECT count(*) FROM lp_ocy_x x CROSS JOIN lp_ocy_c c JOIN lp_ocy_y y ON x.k = y.k RIGHT JOIN lp_ocy_d d ON y.k = d.k "
                    + "CROSS JOIN long_sequence(3)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Count\n    Cross Join\n        Outer Cross Join\n")
                    .withBatchPlanContaining("Group By", "└─Cross Join", "├─Outer Cross Join", "│ ├─Hash Right Join")
                    .returns("""
                            count
                            18
                            """);
        });
    }

    @Test
    public void testCrossBeforeKeyedJoinStaysBeforeNullingJoinThatReadsIt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_ocr_a (k INT, x INT)");
            execute("CREATE TABLE lp_ocr_b (k INT)");
            execute("CREATE TABLE lp_ocr_c (y INT)");
            execute("CREATE TABLE lp_ocr_d (k INT)");
            execute("INSERT INTO lp_ocr_a VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO lp_ocr_b VALUES (1), (1), (2), (3)");
            execute("INSERT INTO lp_ocr_c VALUES (10), (20)");
            execute("INSERT INTO lp_ocr_d VALUES (2), (5)");
            assertQuery("SELECT a.k ak, c.y, d.k dk FROM lp_ocr_a a CROSS JOIN lp_ocr_c c JOIN lp_ocr_b b ON a.k = b.k AND b.k * 10 < c.y "
                    + "RIGHT JOIN lp_ocr_d d ON a.x = d.k ORDER BY dk")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            |  Id | Operation                | Table    | Workers |
                            -------------------------------------------------------
                            |   0 | Sort                     |          |       1 |
                            |   1 | └─Projection             |          |       1 |
                            |*  2 |   └─Hash Right Join      |          |       1 |
                            |*  3 |     ├─Filter             |          |       1 |
                            |   4 |     │ └─Cross Join       |          |       1 |
                            |*  5 |     │   ├─Hash Join      |          |       1 |
                            |   6 |     │   │ ├─Table Scan   | lp_ocr_b |       1 |
                            |   7 |     │   │ └─Hash Build   |          |       1 |
                            |   8 |     │   │   └─Table Scan | lp_ocr_a |       1 |
                            |   9 |     │   └─Build          |          |       1 |
                            |  10 |     │     └─Table Scan   | lp_ocr_c |       1 |
                            |  11 |     └─Hash Build         |          |       1 |
                            |  12 |       └─Table Scan       | lp_ocr_d |       1 |
                            -------------------------------------------------------
                            
                               0 - keys: [dk]
                               1 - columns: [a.k AS ak, c.y, d.k AS dk]
                               2 - condition: a.x = d.k
                               3 - filter: b.k * 10 < c.y
                               5 - condition: a.k = b.k
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [dk]
                                SelectedRecord
                                    Hash Right Outer Join Light
                                      condition: d.k=a.x
                                        Filter filter: b.k*10<c.y
                                            Cross Join
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_ocr_b
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_ocr_a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_ocr_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_ocr_d
                            """)
                    .returns("""
                            ak	y	dk
                            null	null	2
                            null	null	5
                            """);
            assertQuery("SELECT a.k ak, c.y, d.k dk FROM lp_ocr_a a CROSS JOIN lp_ocr_c c JOIN lp_ocr_b b ON a.k = b.k "
                    + "RIGHT JOIN lp_ocr_d d ON a.x = d.k AND c.y > 10 ORDER BY dk")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            |  Id | Operation              | Table    | Workers |
                            -----------------------------------------------------
                            |   0 | Sort                   |          |       1 |
                            |   1 | └─Projection           |          |       1 |
                            |*  2 |   └─Hash Right Join    |          |       1 |
                            |   3 |     ├─Cross Join       |          |       1 |
                            |*  4 |     │ ├─Hash Join      |          |       1 |
                            |   5 |     │ │ ├─Table Scan   | lp_ocr_b |       1 |
                            |   6 |     │ │ └─Hash Build   |          |       1 |
                            |   7 |     │ │   └─Table Scan | lp_ocr_a |       1 |
                            |   8 |     │ └─Build          |          |       1 |
                            |*  9 |     │   └─Table Scan   | lp_ocr_c |       1 |
                            |  10 |     └─Hash Build       |          |       1 |
                            |  11 |       └─Table Scan     | lp_ocr_d |       1 |
                            -----------------------------------------------------
                            
                               0 - keys: [dk]
                               1 - columns: [a.k AS ak, c.y, d.k AS dk]
                               2 - condition: a.x = d.k
                               4 - condition: a.k = b.k
                               9 - filter: c.y > 10
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [dk]
                                SelectedRecord
                                    Hash Right Outer Join Light
                                      condition: d.k=a.x
                                      filter: 10<c.y
                                        Cross Join
                                            Hash Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_ocr_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_ocr_a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_ocr_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_ocr_d
                            """)
                    .returns("""
                            ak	y	dk
                            2	20	2
                            null	null	5
                            """);
        });
    }

    @Test
    public void testCrossInnerExplicitShorthandAndCompositeKeys() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (boolean fullFat : new boolean[]{false, true}) {
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l CROSS JOIN lp_join_r r ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                1	11
                                1	12
                                1	13
                                2	10
                                2	11
                                2	12
                                2	13
                                3	10
                                3	11
                                3	12
                                3	13
                                4	10
                                4	11
                                4	12
                                4	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l CROSS JOIN lp_join_r r WHERE l.k=r.k ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                1	11
                                2	12
                                3	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                1	11
                                2	12
                                3	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON(k) ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                1	11
                                2	12
                                3	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND r.b=l.b ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	12
                                3	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON(k,b) ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	12
                                3	13
                                """);
            }
        });
    }

    @Test
    public void testIndependentConjunctBindingPreservesBooleanNullAndParameterTypes() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String from = " FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k WHERE ";
            assertRows("SELECT l.id" + from + "null AND true ORDER BY l.id", false, "id\n");
            assertRows("SELECT l.id" + from + "false AND null ORDER BY l.id", false, "id\n");
            // LEFT ON keeps these terms in one matching predicate.
            assertRows("SELECT l.id FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k "
                            + "AND l.id IN (1,2,3) AND null ORDER BY l.id", false,
                    """
                            id
                            1
                            2
                            3
                            4
                            """);
            assertRows("SELECT l.id FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k "
                            + "AND null AND l.id IN (1,2,3) ORDER BY l.id", false,
                    """
                            id
                            1
                            2
                            3
                            4
                            """);
            assertRows("SELECT l.id" + from + "l.id<r.id AND true ORDER BY l.id", false,
                    """
                            id
                            1
                            1
                            2
                            3
                            """);
            assertQuery("SELECT l.id" + from + "l.id<r.id AND 1").noLeakCheck().fails(77, "boolean expression expected");
            assertQuery("SELECT l.id" + from + "null AND 1").noLeakCheck().fails(63, "expression type mismatch, expected: BOOLEAN, actual: NULL");
            assertQuery("SELECT l.id" + from + "1 AND null").noLeakCheck().fails(63, "expression type mismatch, expected: BOOLEAN, actual: INT");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String expected = """
                        id
                        1
                        1
                        2
                        3
                        """;
                try (RecordCursorFactory factory = compiler.compile("SELECT l.id" + from
                        + "l.id<r.id ORDER BY l.id", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, expected);
                }
                bindVariableService.clear();
                try (RecordCursorFactory factory = compiler.compile("SELECT l.id" + from
                        + "$1 AND l.id<r.id ORDER BY l.id", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(ColumnType.BOOLEAN, bindVariableService.getFunction(0).getType());
                    bindVariableService.setBoolean(0, true);
                    assertRowsOnly(factory, expected);
                    bindVariableService.setBoolean(0, false);
                    assertRowsOnly(factory, "id\n");
                }
            }
        });
    }

    @Test
    public void testDisconnectedComponentAfterKeyedComponentStreams() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_comp_a AS (SELECT x id FROM long_sequence(100))");
            execute("CREATE TABLE lp_comp_d AS (SELECT x id FROM long_sequence(50))");
            execute("CREATE TABLE lp_comp_b AS (SELECT x k FROM long_sequence(1_000))");
            execute("CREATE TABLE lp_comp_c AS (SELECT x * 10 k FROM long_sequence(3))");
            final String sql = "SELECT count(), sum(a.id), sum(c.k) FROM lp_comp_a a JOIN lp_comp_d d ON a.id = d.id "
                    + "CROSS JOIN lp_comp_b b JOIN lp_comp_c c ON b.k = c.k";
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            |  Id | Operation            | Table     | Workers |
                            ----------------------------------------------------
                            |   0 | Group By             |           |       1 |
                            |*  1 | └─Hash Join          |           |       1 |
                            |   2 |   ├─Cross Join       |           |       1 |
                            |*  3 |   │ ├─Hash Join      |           |       1 |
                            |   4 |   │ │ ├─Table Scan   | lp_comp_a |       1 |
                            |   5 |   │ │ └─Hash Build   |           |       1 |
                            |   6 |   │ │   └─Table Scan | lp_comp_d |       1 |
                            |   7 |   │ └─Build          |           |       1 |
                            |   8 |   │   └─Table Scan   | lp_comp_b |       1 |
                            |   9 |   └─Hash Build       |           |       1 |
                            |  10 |     └─Table Scan     | lp_comp_c |       1 |
                            ----------------------------------------------------
                            
                               0 - values: [count(), sum(a.id), sum(c.k) AS sum1]
                               1 - condition: b.k = c.k
                               3 - condition: a.id = d.id
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(a.id),sum(c.k)]
                                Hash Join Light
                                  condition: c.k=b.k
                                    Cross Join
                                        Hash Join Light
                                          condition: d.id=a.id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_comp_a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_comp_d
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_comp_b
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_comp_c
                            """).returns("count\tsum\tsum1\n150\t3825\t3000\n");
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().returns("count\tsum\tsum1\n150\t3825\t3000\n");
        });
    }

    @Test
    public void testDisconnectedComponentStreamsBeyondMaterializationBudget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_comp_a AS (SELECT 1 id FROM long_sequence(1))");
            execute("CREATE TABLE lp_comp_d AS (SELECT 1 id FROM long_sequence(1))");
            execute("CREATE TABLE lp_comp_b AS (SELECT 1 k, x v FROM long_sequence(100_000))");
            execute("CREATE TABLE lp_comp_c AS (SELECT 1 k FROM long_sequence(1))");
            final String sql = "SELECT count(), sum(b.v) FROM lp_comp_a a JOIN lp_comp_d d ON a.id = d.id "
                    + "CROSS JOIN lp_comp_b b JOIN lp_comp_c c ON b.k = c.k";
            for (int i = 0; i < 2; i++) {
                if (i == 1) {
                    setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 65_536L);
                    setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 4);
                    setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 131_072L);
                }
                assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                        .withPlanNotContaining("Materialize")
                        .withBatchPlanContaining("└─Hash Join", "├─Cross Join")
                        .withBatchPlanNotContaining("└─Build            |\n|* ")
                        .returns("count\tsum\n100000\t5000050000\n");
                assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize()
                        .returns("count\tsum\n100000\t5000050000\n");
                // A binder-created nested join of tables yields the same rows on every rewind, so the join caches it.
                final String commaSql = "SELECT count(), sum(b.v) FROM lp_comp_a a, lp_comp_b b FULL JOIN lp_comp_c c ON b.k = c.k";
                assertQuery(commaSql).noLeakCheck().noRandomAccess().expectSize()
                        .withPlanContaining("Materialize")
                        .withBatchPlanContaining("└─Cross Join", "└─Hash Full Join")
                        .returns("count\tsum\n100000\t5000050000\n");
                assertQuery(commaSql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize()
                        .returns("count\tsum\n100000\t5000050000\n");
            }
        });
    }

    @Test
    public void testDisconnectedLeadingCrossPreservesColumnsAndCompilerReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("CREATE TABLE lp_cross_d (d INT)");
            execute("CREATE TABLE lp_cross_ts (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO lp_cross_a VALUES (1), (2)");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (null)");
            execute("INSERT INTO lp_cross_c VALUES (1), (null)");
            execute("INSERT INTO lp_cross_d VALUES (10), (20)");
            execute("INSERT INTO lp_cross_ts VALUES (1, '2020-01-01'), (2, '2020-01-02')");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT * FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k ORDER BY a.id,b.k",
                            sqlExecutionContext
                    ).getRecordCursorFactory()) {
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("""
                                id\tk\tk1
                                1\tnull\tnull
                                1\t1\t1
                                2\tnull\tnull
                                2\t1\t1
                                """);
                    }
                    assertQuery("SELECT sum(a.id*d.d) FROM lp_cross_a a CROSS JOIN lp_cross_d d CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize().returns("sum\n180\n");
                    assertQuery("SELECT count() FROM lp_cross_a a CROSS JOIN lp_cross_b b CROSS JOIN lp_cross_c c")
                            .withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize().returns("count\n12\n");
                    assertQuery("SELECT sum(a.id) FROM lp_cross_a a JOIN lp_cross_b b ON a.id=b.k JOIN lp_cross_c c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize().returns("sum\n1\n");
                    assertQuery("SELECT a.id FROM (SELECT rnd_int() id FROM long_sequence(2)) a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("└─Cross Join", "├─Projection", "└─Build", "└─Hash Join")
                            .assertsPlanContaining("Cross Join\n        VirtualRecord");
                    for (String clause : new String[]{" WHERE ", " AND "}) {
                        assertQuery("SELECT count() FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k"
                                + clause + "b.k-c.k<rnd_int(0,1,0)")
                                .withCompiler(compiler).noLeakCheck()
                                .withBatchPlanContaining("└─Hash Join", "├─Cross Join", "condition: b.k = c.k")
                                .assertsPlanContaining("condition: c.k=b.k\n            Cross Join");
                    }
                    assertQuery("SELECT a.ts,a.id FROM lp_cross_ts a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize(isFullFat).returns("""
                                    ts\tid
                                    2020-01-01T00:00:00.000000Z\t1
                                    2020-01-02T00:00:00.000000Z\t2
                                    2020-01-01T00:00:00.000000Z\t1
                                    2020-01-02T00:00:00.000000Z\t2
                                    """);
                    assertQuery("SELECT sum(a.id) FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("└─Cross Join", "├─Hash Join", "└─Build")
                            .assertsPlanContaining("Cross Join\n        Hash Join");
                }
            }
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeyedJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a AS (SELECT x id FROM long_sequence(1000))");
            execute("CREATE TABLE lp_cross_b AS (SELECT x k FROM long_sequence(10_000))");
            execute("CREATE TABLE lp_cross_c AS (SELECT x k FROM long_sequence(1))");
            final String sql = "SELECT sum(a.id) FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k";
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [sum(a.id)]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(a.id)]
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("sum\n500500\n");
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().returns("sum\n500500\n");
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeyedJoinOverSerialGroupByWindowInput() throws Exception {
        // A serial GROUP BY emits its groups in the same order on every evaluation, so a window over it is stable and
        // the leading CROSS input trails the keyed join, which a parallel GROUP BY prevents.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE lp_cross_a (id INT)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1), (2)");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2), (3)");
            assertQuery("SELECT sum(a.id) FROM lp_cross_a a CROSS JOIN (SELECT k, row_number() OVER () rn FROM (SELECT k, count() n FROM lp_cross_b)) b "
                    + "JOIN lp_cross_c c ON b.k=c.k WHERE b.rn > 0").noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlanContaining("└─Cross Join", "├─Hash Join", "condition: b.k = c.k", "└─Build")
                    .withPlanContaining("""
                            GroupBy vectorized: false
                              values: [sum(a.id)]
                                Cross Join
                                    Hash Join Light
                                      condition: c.k=b.k
                            """).returns("sum\n6\n");
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeyedJoinOverWindowInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a AS (SELECT x id FROM long_sequence(1000))");
            execute("CREATE TABLE lp_cross_b AS (SELECT x k FROM long_sequence(10_000))");
            execute("CREATE TABLE lp_cross_c AS (SELECT x + 9_999 k FROM long_sequence(1))");
            final String join = "lp_cross_a a CROSS JOIN (SELECT k, row_number() OVER () rn FROM lp_cross_b) b JOIN lp_cross_c c ON b.k=c.k";
            assertQuery("SELECT sum(a.id) FROM " + join).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [sum(a.id)]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(a.id)]
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("sum\n500500\n");
            assertQuery("SELECT sum(a.id), sum(b.rn) FROM " + join).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Group By             |            |       1 |
                            |  1 | └─Cross Join         |            |       1 |
                            |* 2 |   ├─Hash Join        |            |       1 |
                            |  3 |   │ ├─Projection     |            |       1 |
                            |  4 |   │ │ └─Window       |            |       1 |
                            |  5 |   │ │   └─Table Scan | lp_cross_b |       1 |
                            |  6 |   │ └─Hash Build     |            |       1 |
                            |  7 |   │   └─Table Scan   | lp_cross_c |       1 |
                            |  8 |   └─Build            |            |       1 |
                            |  9 |     └─Table Scan     | lp_cross_a |       1 |
                            ----------------------------------------------------
                            
                              0 - values: [sum(a.id), sum(b.rn) AS sum1]
                              2 - condition: b.k = c.k
                              3 - columns: [k, rn]
                              4 - functions: [row_number() AS rn]
                                  frame: range between unbounded preceding and current row
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(a.id),sum(b.rn)]
                                Cross Join
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Window
                                          functions: [row_number()]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_c
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_cross_a
                            """).returns("sum\tsum1\n500500\t10000000\n");
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeyedJoinUnlessReadWindowInputIsUnordered() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1), (2)");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2), (3)");
            final String join = "lp_cross_a a CROSS JOIN (SELECT k, row_number() OVER () rn FROM (SELECT k, count() n FROM lp_cross_b)) b "
                    + "JOIN lp_cross_c c ON b.k=c.k";
            assertQuery("SELECT sum(a.id) FROM " + join).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Group By     |            |       1 |
                            |  4 |   │ │ └─Table Scan | lp_cross_b |       1 |
                            |  5 |   │ └─Hash Build   |            |       1 |
                            |  6 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  7 |   └─Build          |            |       1 |
                            |  8 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [sum(a.id)]
                              2 - condition: b.k = c.k
                              3 - keys: [k]
                                  values: []
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(a.id)]
                                Cross Join
                                    Hash Join Light
                                      condition: c.k=b.k
                                        GroupBy vectorized: true workers: 1
                                          keys: [k]
                                          values: [count(*)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_cross_c
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_cross_a
                            """).returns("sum\n6\n");
            assertQuery("SELECT sum(a.id) FROM " + join + " WHERE b.rn > 0").noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------------------
                            |  Id | Operation                | Table      | Workers |
                            ---------------------------------------------------------
                            |   0 | Group By                 |            |       1 |
                            |*  1 | └─Hash Join              |            |       1 |
                            |   2 |   ├─Cross Join           |            |       1 |
                            |   3 |   │ ├─Table Scan         | lp_cross_a |       1 |
                            |   4 |   │ └─Projection         |            |       1 |
                            |*  5 |   │   └─Filter           |            |       1 |
                            |   6 |   │     └─Window         |            |       1 |
                            |   7 |   │       └─Group By     |            |       1 |
                            |   8 |   │         └─Table Scan | lp_cross_b |       1 |
                            |   9 |   └─Hash Build           |            |       1 |
                            |  10 |     └─Table Scan         | lp_cross_c |       1 |
                            ---------------------------------------------------------
                            
                               0 - values: [sum(a.id)]
                               1 - condition: b.k = c.k
                               4 - columns: [k]
                               5 - filter: rn > 0
                               6 - functions: [row_number() AS rn]
                                   frame: range between unbounded preceding and current row
                               7 - keys: [k]
                                   values: []
                            
                            Note
                              - operation 2 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(a.id)]
                                Hash Join Light
                                  condition: c.k=b.k
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cross_a
                                        SelectedRecord
                                            Filter filter: 0<rn
                                                Window
                                                  functions: [row_number()]
                                                    GroupBy vectorized: true workers: 1
                                                      keys: [k]
                                                      values: [count(*)]
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_cross_b
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cross_c
                            """).returns("sum\n6\n");
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeyedOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_outer_a AS (SELECT x id FROM long_sequence(1000))");
            execute("CREATE TABLE lp_outer_b AS (SELECT x id FROM long_sequence(10_000))");
            execute("CREATE TABLE lp_outer_c AS (SELECT x id FROM long_sequence(2))");
            execute("CREATE TABLE lp_outer_d AS (SELECT x id FROM long_sequence(1))");
            final String keyed = """
                    Hash Join Light
                      condition: c.id=b.id
                        PageFrame
                            Row forward scan
                            Frame forward scan on: lp_outer_b
                        Hash
                            PageFrame
                                Row forward scan
                                Frame forward scan on: lp_outer_c
                    """;
            final String scanA = """
                    PageFrame
                        Row forward scan
                        Frame forward scan on: lp_outer_a
                    """;
            final String scanD = """
                    PageFrame
                        Row forward scan
                        Frame forward scan on: lp_outer_d
                    """;
            final String join = "lp_outer_a a CROSS JOIN lp_outer_b b JOIN lp_outer_c c ON b.id = c.id ";
            final String leftSql = "SELECT count() FROM " + join + "LEFT JOIN lp_outer_d d ON c.id = d.id";
            assertQuery(leftSql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            |  Id | Operation            | Table      | Workers |
                            -----------------------------------------------------
                            |   0 | Group By             |            |       1 |
                            |   1 | └─Cross Join         |            |       1 |
                            |*  2 |   ├─Hash Left Join   |            |       1 |
                            |*  3 |   │ ├─Hash Join      |            |       1 |
                            |   4 |   │ │ ├─Table Scan   | lp_outer_b |       1 |
                            |   5 |   │ │ └─Hash Build   |            |       1 |
                            |   6 |   │ │   └─Table Scan | lp_outer_c |       1 |
                            |   7 |   │ └─Hash Build     |            |       1 |
                            |   8 |   │   └─Table Scan   | lp_outer_d |       1 |
                            |   9 |   └─Build            |            |       1 |
                            |  10 |     └─Table Scan     | lp_outer_a |       1 |
                            -----------------------------------------------------
                            
                               0 - values: [count()]
                               2 - condition: c.id = d.id
                               3 - condition: b.id = c.id
                            """)
                    .withPlan("""
                            Count
                                Cross Join
                                    Hash Left Outer Join Light
                                      condition: d.id=c.id
                            """ + keyed.indent(12) + "            Hash\n" + scanD.indent(16) + scanA.indent(8)).returns("count\n2000\n");
            assertQuery(leftSql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().returns("count\n2000\n");
            assertQuery("SELECT count(), sum(a.id), sum(d.id) FROM " + join + "LEFT JOIN lp_outer_d d ON c.id > d.id")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ----------------------------------------------------------
                            |  Id | Operation                 | Table      | Workers |
                            ----------------------------------------------------------
                            |   0 | Group By                  |            |       1 |
                            |   1 | └─Cross Join              |            |       1 |
                            |*  2 |   ├─Nested Loop Left Join |            |       1 |
                            |*  3 |   │ ├─Hash Join           |            |       1 |
                            |   4 |   │ │ ├─Table Scan        | lp_outer_b |       1 |
                            |   5 |   │ │ └─Hash Build        |            |       1 |
                            |   6 |   │ │   └─Table Scan      | lp_outer_c |       1 |
                            |   7 |   │ └─Build               |            |       1 |
                            |   8 |   │   └─Table Scan        | lp_outer_d |       1 |
                            |   9 |   └─Build                 |            |       1 |
                            |  10 |     └─Table Scan          | lp_outer_a |       1 |
                            ----------------------------------------------------------
                            
                               0 - values: [count(), sum(a.id), sum(d.id) AS sum1]
                               2 - filter: c.id > d.id
                               3 - condition: b.id = c.id
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(a.id),sum(d.id)]
                                Cross Join
                                    Nested Loop Left Join
                                      filter: d.id<c.id
                                      memoKeys: [c.id]
                            """ + keyed.indent(12) + scanD.indent(12) + scanA.indent(8))
                    .returns("count\tsum\tsum1\n2000\t1001000\t1000\n");
            assertQuery("SELECT count(), sum(a.id), sum(c.id), sum(d.id) FROM " + join + "RIGHT JOIN lp_outer_d d ON c.id = d.id")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            |  Id | Operation            | Table      | Workers |
                            -----------------------------------------------------
                            |   0 | Group By             |            |       1 |
                            |   1 | └─Outer Cross Join   |            |       1 |
                            |*  2 |   ├─Hash Right Join  |            |       1 |
                            |*  3 |   │ ├─Hash Join      |            |       1 |
                            |   4 |   │ │ ├─Table Scan   | lp_outer_b |       1 |
                            |   5 |   │ │ └─Hash Build   |            |       1 |
                            |   6 |   │ │   └─Table Scan | lp_outer_c |       1 |
                            |   7 |   │ └─Hash Build     |            |       1 |
                            |   8 |   │   └─Table Scan   | lp_outer_d |       1 |
                            |   9 |   └─Build            |            |       1 |
                            |  10 |     └─Table Scan     | lp_outer_a |       1 |
                            -----------------------------------------------------
                            
                               0 - values: [count(), sum(a.id), sum(c.id) AS sum1, sum(d.id) AS sum2]
                               2 - condition: c.id = d.id
                               3 - condition: b.id = c.id
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(a.id),sum(c.id),sum(d.id)]
                                Outer Cross Join
                                    Hash Right Outer Join Light
                                      condition: d.id=c.id
                                        Filter filter: exists(a)
                            """ + keyed.indent(16) + "            Hash\n" + scanD.indent(16) + scanA.indent(8))
                    .returns("count\tsum\tsum1\tsum2\n1000\t500500\t1000\t1000\n");
        });
    }

    @Test
    public void testDisconnectedLeadingCrossTrailsKeylessOuterJoinReadByLaterKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_keyless_a AS (SELECT x id FROM long_sequence(1000))");
            execute("CREATE TABLE lp_keyless_b AS (SELECT x id FROM long_sequence(10_000))");
            execute("CREATE TABLE lp_keyless_c AS (SELECT x id FROM long_sequence(2))");
            execute("CREATE TABLE lp_keyless_d AS (SELECT x id FROM long_sequence(1))");
            execute("CREATE TABLE lp_keyless_e AS (SELECT x id FROM long_sequence(3))");
            final String join = "lp_keyless_a a CROSS JOIN lp_keyless_b b JOIN lp_keyless_c c ON b.id = c.id LEFT JOIN lp_keyless_d d ON true ";
            final String sql = "SELECT count(), sum(a.id), sum(c.id), sum(e.id) FROM " + join + "JOIN lp_keyless_e e ON e.id = d.id";
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------------------
                            |  Id | Operation                   | Table        | Workers |
                            --------------------------------------------------------------
                            |   0 | Group By                    |              |       1 |
                            |   1 | └─Cross Join                |              |       1 |
                            |*  2 |   ├─Hash Join               |              |       1 |
                            |*  3 |   │ ├─Nested Loop Left Join |              |       1 |
                            |*  4 |   │ │ ├─Hash Join           |              |       1 |
                            |   5 |   │ │ │ ├─Table Scan        | lp_keyless_b |       1 |
                            |   6 |   │ │ │ └─Hash Build        |              |       1 |
                            |   7 |   │ │ │   └─Table Scan      | lp_keyless_c |       1 |
                            |   8 |   │ │ └─Build               |              |       1 |
                            |   9 |   │ │   └─Table Scan        | lp_keyless_d |       1 |
                            |  10 |   │ └─Hash Build            |              |       1 |
                            |  11 |   │   └─Table Scan          | lp_keyless_e |       1 |
                            |  12 |   └─Build                   |              |       1 |
                            |  13 |     └─Table Scan            | lp_keyless_a |       1 |
                            --------------------------------------------------------------
                            
                               0 - values: [count(), sum(a.id), sum(c.id) AS sum1, sum(e.id) AS sum2]
                               2 - condition: d.id = e.id
                               3 - filter: true
                               4 - condition: b.id = c.id
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(a.id),sum(c.id),sum(e.id)]
                                Cross Join
                                    Hash Join Light
                                      condition: e.id=d.id
                                        Nested Loop Left Join
                                          filter: true
                                            Hash Join Light
                                              condition: c.id=b.id
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_keyless_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_keyless_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_keyless_d
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_keyless_e
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_keyless_a
                            """).returns("count\tsum\tsum1\tsum2\n2000\t1001000\t3000\t2000\n");
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize()
                    .returns("count\tsum\tsum1\tsum2\n2000\t1001000\t3000\t2000\n");
            assertQuery("SELECT count(), sum(a.id), sum(e.id) FROM " + join + "LEFT JOIN lp_keyless_d d2 ON true JOIN lp_keyless_e e ON e.id = d2.id")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\tsum1\n2000\t1001000\t2000\n");
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossCopiesComponentColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_copy_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_copy_b (k INT, s SYMBOL, v VARCHAR, str STRING, arr DOUBLE[])");
            execute("CREATE TABLE lp_copy_c (k INT, d DOUBLE)");
            execute("INSERT INTO lp_copy_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("""
                    INSERT INTO lp_copy_b VALUES
                        (1, 'x', 'vx', 'sx', ARRAY[1.0, 2.0]),
                        (2, 'y', 'vy', 'sy', ARRAY[3.0]),
                        (3, null, null, null, null)
                    """);
            execute("INSERT INTO lp_copy_c VALUES (1, 0.5), (3, 1.5)");
            final String sql = "SELECT * FROM (SELECT a.id, a.ts, b.s, b.v, b.str, b.arr, c.d FROM lp_copy_a a "
                    + "CROSS JOIN lp_copy_b b JOIN lp_copy_c c ON b.k = c.k) TIMESTAMP(ts)";
            final String rows = """
                    id\tts\ts\tv\tstr\tarr\td
                    1\t2020-01-01T00:00:00.000000Z\tx\tvx\tsx\t[1.0,2.0]\t0.5
                    1\t2020-01-01T00:00:00.000000Z\t\t\t\tnull\t1.5
                    2\t2020-01-01T00:00:01.000000Z\tx\tvx\tsx\t[1.0,2.0]\t0.5
                    2\t2020-01-01T00:00:01.000000Z\t\t\t\tnull\t1.5
                    3\t2020-01-01T00:00:02.000000Z\tx\tvx\tsx\t[1.0,2.0]\t0.5
                    3\t2020-01-01T00:00:02.000000Z\t\t\t\tnull\t1.5
                    """;
            assertQuery(sql).noLeakCheck().noRandomAccess().timestamp("ts")
                    .withBatchPlanContaining("└─Cross Join", "├─Table Scan       | lp_copy_a", "└─Build", "└─Hash Join")
                    .withPlanContaining("""
                            SelectedRecord
                                Cross Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_copy_a
                                    Materialize
                                        Hash Join Light
                            """).returns(rows);
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().timestamp("ts").returns(rows);
            assertQuery(sql + " LIMIT 1, 4").noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts").returns("""
                    id\tts\ts\tv\tstr\tarr\td
                    1\t2020-01-01T00:00:00.000000Z\t\t\t\tnull\t1.5
                    2\t2020-01-01T00:00:01.000000Z\tx\tvx\tsx\t[1.0,2.0]\t0.5
                    2\t2020-01-01T00:00:01.000000Z\t\t\t\tnull\t1.5
                    """);
            assertQuery("SELECT a.ts, count_distinct(b.s) n, first(b.v) v, last(c.d) d FROM lp_copy_a a CROSS JOIN lp_copy_b b "
                    + "JOIN lp_copy_c c ON b.k = c.k SAMPLE BY 1s ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts").returns("""
                            ts\tn\tv\td
                            2020-01-01T00:00:00.000000Z\t1\tvx\t1.5
                            2020-01-01T00:00:01.000000Z\t1\tvx\t1.5
                            2020-01-01T00:00:02.000000Z\t1\tvx\t1.5
                            """);
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossKeepsUnstableComponentLeftDeep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("INSERT INTO lp_cross_c VALUES (1)");
            assertQuery("SELECT twap(a.id, a.ts) FROM lp_cross_a a CROSS JOIN (SELECT rnd_int(1, 2, 0) * 0 + 1 k FROM long_sequence(2)) b "
                    + "JOIN lp_cross_c c ON b.k = c.k").noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ----------------------------------------------------------
                            | Id | Operation               | Table         | Workers |
                            ----------------------------------------------------------
                            |  0 | Group By                |               |       1 |
                            |* 1 | └─Hash Join             |               |       1 |
                            |  2 |   ├─Cross Join          |               |       1 |
                            |  3 |   │ ├─Table Scan        | lp_cross_a    |       1 |
                            |  4 |   │ └─Build             |               |       1 |
                            |  5 |   │   └─Projection      |               |       1 |
                            |  6 |   │     └─Function Scan | long_sequence |       1 |
                            |  7 |   └─Hash Build          |               |       1 |
                            |  8 |     └─Table Scan        | lp_cross_c    |       1 |
                            ----------------------------------------------------------
                            
                              0 - values: [twap(a.id, a.ts)]
                              1 - condition: b.k = c.k
                              5 - columns: [rnd_int(1, 2, 0) * 0 + 1 AS k]
                              6 - count: 2
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [twap(a.id,a.ts)]
                                Hash Join Light
                                  condition: c.k=b.k
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cross_a
                                        VirtualRecord
                                          functions: [rnd_int(1,2,0)*0+1]
                                            long_sequence count: 2
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_cross_c
                            """).returns("twap\n1.5\n");
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossReplaysLargeComponent() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_large_a AS (SELECT x::INT id, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_large_b AS (SELECT (x % 100)::INT k, x v FROM long_sequence(100_000))");
            execute("CREATE TABLE lp_large_c AS (SELECT x::INT k FROM long_sequence(10))");
            final String sql = "SELECT count() n, sum(b.v) s, twap(a.id, a.ts) t FROM lp_large_a a CROSS JOIN lp_large_b b "
                    + "JOIN lp_large_c c ON b.k = c.k";
            final String result = "n\ts\tt\n30000\t1498665000\t1.5\n";
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlanContaining("└─Cross Join", "├─Table Scan       | lp_large_a", "└─Build", "└─Hash Join")
                    .withPlanContaining("""
                                Cross Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_large_a
                                    Materialize
                            """).returns(result);
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().returns(result);
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossTrailsUnderOrderDependentReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2), (3)");
            final String join = "lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k";
            assertQuery("SELECT first(a.id), last(a.id), count() FROM " + join).noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [first(a.id), last(a.id), count()]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [first(a.id),last(a.id),count(*)]
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("first\tlast\tcount\n1\t3\t6\n");
            assertQuery("SELECT string_agg(a.id::VARCHAR, ',') s FROM " + join).noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [string_agg(a.id::VARCHAR, ',') AS s]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [string_agg(a.id::varchar,,)]
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("s\n1,2,3,1,2,3\n");
            assertQuery("SELECT a.id, row_number() OVER () rn FROM " + join).noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |  1 | └─Window               |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [a.id, rn]
                              1 - functions: [row_number() AS rn]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Window
                              functions: [row_number()]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("""
                            id\trn
                            1\t1
                            2\t2
                            3\t3
                            1\t4
                            2\t5
                            3\t6
                            """);
            assertQuery("SELECT sum(rn) FROM (SELECT a.id, row_number() OVER (ORDER BY a.id) rn FROM " + join + ")")
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Group By               |            |       1 |
                            |  1 | └─Cached Window        |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - values: [sum(rn)]
                              1 - functions: [row_number() AS rn]
                                  order by: [a.id]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(rn)]
                                CachedWindow
                                  orderedFunctions: [[id] => [row_number()]]
                                    SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(12)).returns("sum\n21\n");
            assertQuery("SELECT a.id, b.k, avg(a.id, 'alpha', 0.5) OVER (ORDER BY a.ts, b.k) e FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |  1 | └─Cached Window        |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [a.id, b.k, e]
                              1 - functions: [avg(a.id, 'alpha', 0.5) AS e]
                                  order by: [a.ts, b.k]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id, a.ts, b.k]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            CachedWindow
                              orderedFunctions: [[ts, k] => [avg(id, 'alpha', 0.5) over (rows between unbounded preceding and current row)]]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("""
                            id\tk\te
                            1\t2\t1.0
                            2\t2\t1.5
                            3\t2\t2.375
                            1\t3\t1.0
                            2\t3\t1.75
                            3\t3\t2.6875
                            """);
            assertQuery("SELECT a.id, b.k, avg(a.id, 'alpha', 0.5, a.id) OVER (ORDER BY a.ts, b.k) e FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |  1 | └─Cached Window        |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [a.id, b.k, e]
                              1 - functions: [avg(a.id, 'alpha', 0.5, a.id) AS e]
                                  order by: [a.ts, b.k]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id, a.ts, b.k]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            CachedWindow
                              orderedFunctions: [[ts, k] => [avg(id, 'alpha', 0.5, id) over (rows between unbounded preceding and current row)]]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("""
                            id\tk\te
                            1\t2\t1.0
                            2\t2\t1.6666666666666667
                            3\t2\t2.5789473684210527
                            1\t3\t1.0
                            2\t3\t1.8571428571428572
                            3\t3\t2.813953488372093
                            """);
            assertQuery("SELECT a.id, b.k, sum(a.id) OVER (ORDER BY a.ts, b.k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |  1 | └─Cached Window        |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [a.id, b.k, s]
                              1 - functions: [sum(a.id) AS s]
                                  order by: [a.ts, b.k]
                                  frame: rows between 1 preceding and current row
                              2 - columns: [a.id, a.ts, b.k]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            CachedWindow
                              orderedFunctions: [[ts, k] => [sum(id) over ( rows between 1 preceding and current row)]]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("""
                            id\tk\ts
                            1\t2\t1.0
                            2\t2\t3.0
                            3\t2\t5.0
                            1\t3\t2.0
                            2\t3\t4.0
                            3\t3\t6.0
                            """);
            assertQuery("SELECT a.id, b.k, lag(a.id) OVER (ORDER BY a.ts, b.k) p FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Projection             |            |       1 |
                            |  1 | └─Cached Window        |            |       1 |
                            |  2 |   └─Projection         |            |       1 |
                            |  3 |     └─Cross Join       |            |       1 |
                            |* 4 |       ├─Hash Join      |            |       1 |
                            |  5 |       │ ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       │ └─Hash Build   |            |       1 |
                            |  7 |       │   └─Table Scan | lp_cross_c |       1 |
                            |  8 |       └─Build          |            |       1 |
                            |  9 |         └─Table Scan   | lp_cross_a |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [a.id, b.k, p]
                              1 - functions: [lag(a.id) AS p]
                                  order by: [a.ts, b.k]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id, a.ts, b.k]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            CachedWindow
                              orderedFunctions: [[ts, k] => [lag(id, 1, NULL) over ()]]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("""
                            id\tk\tp
                            1\t2\tnull
                            2\t2\t1
                            3\t2\t2
                            1\t3\t1
                            2\t3\t2
                            3\t3\t3
                            """);
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossTrailsUnderUnreadOrderedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2)");
            final String join = "lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k";
            assertQuery("SELECT count() FROM (SELECT a.id, row_number() OVER (ORDER BY a.id) rn FROM " + join + ")")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [count()]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Count
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("count\n3\n");
            assertQuery("SELECT count() FROM (SELECT a.id + 1 x, sum(a.id) OVER (ORDER BY a.ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) s FROM " + join + ")")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [count()]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Count
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("count\n3\n");
            assertQuery("SELECT count() FROM (SELECT b.k, first(a.id) f FROM " + join + ")")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [count()]
                                  keys: [b.k]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Count
                                GroupBy vectorized: false
                                  keys: [k]
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("count\n1\n");
            assertQuery("SELECT sum(id) FROM (SELECT a.id, rn FROM (SELECT a.id, row_number() OVER (ORDER BY a.ts) rn FROM " + join + ") a)")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - values: [sum(a.id)]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(id)]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("sum\n6\n");
            assertQuery("SELECT sum(s) FROM (SELECT a.id, sum(a.id) OVER (ORDER BY a.ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) s FROM " + join + ")")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Group By                 |            |       1 |
                            |  1 | └─Window                 |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - values: [sum(s)]
                              1 - functions: [sum(a.id) AS s]
                                  order by: [a.ts]
                                  frame: range between 1s preceding and current row
                              2 - columns: [a.id, a.ts]
                              6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [sum(s)]
                                Window
                                  functions: [sum(id) over (range between 1000000 preceding and current row)]
                                    SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(12)).returns("sum\n9.0\n");
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossTrailsUnlessTimestampIsRequired() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("CREATE TABLE lp_cross_q (v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO lp_cross_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2)");
            execute("INSERT INTO lp_cross_q VALUES (10, '2020-01-01T00:00:00Z'), (20, '2020-01-01T00:00:01.500000Z')");
            final String join = "lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k";
            final String rows = """
                    id\tts
                    1\t2020-01-01T00:00:00.000000Z
                    2\t2020-01-01T00:00:01.000000Z
                    3\t2020-01-01T00:00:02.000000Z
                    """;
            assertQuery("SELECT * FROM " + join).noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Projection         |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - columns: [a.id, a.ts, b.k, c.k AS k1]
                              2 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(4)).returns("""
                            id\tts\tk\tk1
                            1\t2020-01-01T00:00:00.000000Z\t2\t2
                            2\t2020-01-01T00:00:01.000000Z\t2\t2
                            3\t2020-01-01T00:00:02.000000Z\t2\t2
                            """);
            assertQuery("SELECT a.ts, a.id FROM " + join + " ORDER BY a.ts LIMIT 1")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Top K                |            |       1 |
                            |  1 | └─Projection         |            |       1 |
                            |  2 |   └─Cross Join       |            |       1 |
                            |* 3 |     ├─Hash Join      |            |       1 |
                            |  4 |     │ ├─Table Scan   | lp_cross_b |       1 |
                            |  5 |     │ └─Hash Build   |            |       1 |
                            |  6 |     │   └─Table Scan | lp_cross_c |       1 |
                            |  7 |     └─Build          |            |       1 |
                            |  8 |       └─Table Scan   | lp_cross_a |       1 |
                            ----------------------------------------------------
                            
                              0 - keys: [ts]
                                  limit: 1
                              1 - columns: [a.ts, a.id]
                              3 - condition: b.k = c.k
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            Encode sort lo: 1
                              keys: [ts]
                                SelectedRecord
                            """ + TRAILING_CROSS_PLAN.indent(8)).returns("ts\tid\n2020-01-01T00:00:00.000000Z\t1\n");
            assertQuery("SELECT DISTINCT a.id FROM " + join).noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation          | Table      | Workers |
                            --------------------------------------------------
                            |  0 | Group By           |            |       1 |
                            |  1 | └─Cross Join       |            |       1 |
                            |* 2 |   ├─Hash Join      |            |       1 |
                            |  3 |   │ ├─Table Scan   | lp_cross_b |       1 |
                            |  4 |   │ └─Hash Build   |            |       1 |
                            |  5 |   │   └─Table Scan | lp_cross_c |       1 |
                            |  6 |   └─Build          |            |       1 |
                            |  7 |     └─Table Scan   | lp_cross_a |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [a.id]
                                  values: []
                              2 - condition: b.k = c.k
                            """)
                    .assertsPlan("""
                            GroupBy vectorized: false
                              keys: [id]
                            """ + TRAILING_CROSS_PLAN.indent(4));
            assertQuery("SELECT x.id, q.v FROM (SELECT a.id, a.ts FROM " + join + ") x ASOF JOIN lp_cross_q q")
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ---------------------------------------------------------
                            |  Id | Operation                | Table      | Workers |
                            ---------------------------------------------------------
                            |   0 | Projection               |            |       1 |
                            |   1 | └─Asof Join Frame Lookup |            |       1 |
                            |   2 |   ├─Projection           |            |       1 |
                            |   3 |   │ └─Cross Join         |            |       1 |
                            |   4 |   │   ├─Table Scan       | lp_cross_a |       1 |
                            |   5 |   │   └─Build            |            |       1 |
                            |*  6 |   │     └─Hash Join      |            |       1 |
                            |   7 |   │       ├─Table Scan   | lp_cross_b |       1 |
                            |   8 |   │       └─Hash Build   |            |       1 |
                            |   9 |   │         └─Table Scan | lp_cross_c |       1 |
                            |  10 |   └─Table Scan           | lp_cross_q |       1 |
                            ---------------------------------------------------------
                            
                               0 - columns: [x.id, q.v]
                               2 - columns: [a.id, a.ts]
                               6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            SelectedRecord
                                AsOf Join Fast
                                    SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(12) + """
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_cross_q
                            """).returns("id\tv\n1\t10\n2\t10\n3\t20\n");
            assertQuery("SELECT a.ts, count() FROM " + join + " SAMPLE BY 1s ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation              | Table      | Workers |
                            ------------------------------------------------------
                            |  0 | Sample By              |            |       1 |
                            |  1 | └─Projection           |            |       1 |
                            |  2 |   └─Cross Join         |            |       1 |
                            |  3 |     ├─Table Scan       | lp_cross_a |       1 |
                            |  4 |     └─Build            |            |       1 |
                            |* 5 |       └─Hash Join      |            |       1 |
                            |  6 |         ├─Table Scan   | lp_cross_b |       1 |
                            |  7 |         └─Hash Build   |            |       1 |
                            |  8 |           └─Table Scan | lp_cross_c |       1 |
                            ------------------------------------------------------
                            
                              0 - stride: 1s
                                  keys: [a.ts]
                                  values: [count()]
                                  align: first observation
                              1 - columns: [a.ts]
                              5 - condition: b.k = c.k
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            Sample By
                              fill: none
                              values: [count(*)]
                                SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(8)).returns("""
                            ts\tcount
                            2020-01-01T00:00:00.000000Z\t1
                            2020-01-01T00:00:01.000000Z\t1
                            2020-01-01T00:00:02.000000Z\t1
                            """);
            assertQuery("SELECT twap(a.id, a.ts) FROM " + join).noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Group By             |            |       1 |
                            |  1 | └─Cross Join         |            |       1 |
                            |  2 |   ├─Table Scan       | lp_cross_a |       1 |
                            |  3 |   └─Build            |            |       1 |
                            |* 4 |     └─Hash Join      |            |       1 |
                            |  5 |       ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       └─Hash Build   |            |       1 |
                            |  7 |         └─Table Scan | lp_cross_c |       1 |
                            ----------------------------------------------------
                            
                              0 - values: [twap(a.id, a.ts)]
                              4 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [twap(a.id,a.ts)]
                            """ + LEADING_CROSS_PLAN.indent(4)).returns("twap\n1.5\n");
            assertQuery("SELECT id, ts FROM (SELECT a.id, a.ts, b.k FROM " + join + ") LATEST ON ts PARTITION BY k")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Projection               |            |       1 |
                            |  1 | └─Latest By              |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - columns: [id, ts]
                              1 - keys: [k]
                                  timestamp: ts
                              2 - columns: [a.id, a.ts, b.k]
                              6 - condition: b.k = c.k
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                LatestBy
                                    SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(12)).returns("id\tts\n3\t2020-01-01T00:00:02.000000Z\n");
            assertQuery("SELECT id, sum(id) OVER (ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) s FROM (SELECT a.id, a.ts FROM " + join + ")")
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Projection               |            |       1 |
                            |  1 | └─Window                 |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - columns: [id, s]
                              1 - functions: [sum(id) AS s]
                                  order by: [ts]
                                  frame: range between 1s preceding and current row
                              2 - columns: [a.id, a.ts]
                              6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Window
                              functions: [sum(id) over (range between 1000000 preceding and current row)]
                                SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(8)).returns("id\ts\n1\t1.0\n2\t3.0\n3\t5.0\n");
            assertQuery("SELECT avg(a.id, 'second', 1) OVER (ORDER BY a.ts) e FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Projection               |            |       1 |
                            |  1 | └─Window                 |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - columns: [e]
                              1 - functions: [avg(a.id, 'second', 1) AS e]
                                  order by: [a.ts]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id, a.ts]
                              6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Window
                              functions: [avg(id, 'second', 1.0) over (rows between unbounded preceding and current row)]
                                SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(8)).returns("e\n1.0\n1.6321205588285577\n2.496785275591945\n");
            assertQuery("SELECT avg(a.id, 'second', 1, a.id) OVER (ORDER BY a.ts) e FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Projection               |            |       1 |
                            |  1 | └─Window                 |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - columns: [e]
                              1 - functions: [avg(a.id, 'second', 1, a.id) AS e]
                                  order by: [a.ts]
                                  frame: range between unbounded preceding and current row
                              2 - columns: [a.id, a.ts]
                              6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Window
                              functions: [avg(id, 'second', 1.0, id) over (rows between unbounded preceding and current row)]
                                SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(8)).returns("e\n1.0\n1.7746003264394359\n2.7053175178756814\n");
            assertQuery("SELECT sum(a.id) OVER (ORDER BY a.ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) s FROM " + join)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlan("""
                            --------------------------------------------------------
                            | Id | Operation                | Table      | Workers |
                            --------------------------------------------------------
                            |  0 | Projection               |            |       1 |
                            |  1 | └─Window                 |            |       1 |
                            |  2 |   └─Projection           |            |       1 |
                            |  3 |     └─Cross Join         |            |       1 |
                            |  4 |       ├─Table Scan       | lp_cross_a |       1 |
                            |  5 |       └─Build            |            |       1 |
                            |* 6 |         └─Hash Join      |            |       1 |
                            |  7 |           ├─Table Scan   | lp_cross_b |       1 |
                            |  8 |           └─Hash Build   |            |       1 |
                            |  9 |             └─Table Scan | lp_cross_c |       1 |
                            --------------------------------------------------------
                            
                              0 - columns: [s]
                              1 - functions: [sum(a.id) AS s]
                                  order by: [a.ts]
                                  frame: range between unbounded preceding and current row exclude current row
                              2 - columns: [a.id, a.ts]
                              6 - condition: b.k = c.k
                            """)
                    .withPlan("""
                            Window
                              functions: [sum(id) over (range between unbounded preceding and 1 preceding)]
                                SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(8)).returns("s\nnull\n1.0\n3.0\n");
            assertQuery("SELECT a.id, a.ts FROM " + join + " SUBSAMPLE uniform(2)").noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlan("""
                            -----------------------------------------------------------
                            |  Id | Operation                  | Table      | Workers |
                            -----------------------------------------------------------
                            |   0 | Projection                 |            |       1 |
                            |*  1 | └─Filter                   |            |       1 |
                            |   2 |   └─Cached Window          |            |       1 |
                            |   3 |     └─Projection           |            |       1 |
                            |   4 |       └─Cross Join         |            |       1 |
                            |   5 |         ├─Table Scan       | lp_cross_a |       1 |
                            |   6 |         └─Build            |            |       1 |
                            |*  7 |           └─Hash Join      |            |       1 |
                            |   8 |             ├─Table Scan   | lp_cross_b |       1 |
                            |   9 |             └─Hash Build   |            |       1 |
                            |  10 |               └─Table Scan | lp_cross_c |       1 |
                            -----------------------------------------------------------
                            
                               0 - columns: [id, ts]
                               1 - filter: __keep_subsample
                               2 - functions: [uniform(2) AS __keep_subsample]
                                   order by: [ts]
                                   frame: range between unbounded preceding and current row
                               3 - columns: [a.id, a.ts]
                               7 - condition: b.k = c.k
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: __keep_subsample
                                    CachedWindow
                                      unorderedFunctions: [uniform(2) over (order by [ts])]
                                        SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(16)).returns("""
                            id\tts
                            1\t2020-01-01T00:00:00.000000Z
                            3\t2020-01-01T00:00:02.000000Z
                            """);
            assertQuery("SELECT * FROM (SELECT a.id, a.ts FROM " + join + ") TIMESTAMP(ts)")
                    .noLeakCheck().inferRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation            | Table      | Workers |
                            ----------------------------------------------------
                            |  0 | Projection           |            |       1 |
                            |  1 | └─Cross Join         |            |       1 |
                            |  2 |   ├─Table Scan       | lp_cross_a |       1 |
                            |  3 |   └─Build            |            |       1 |
                            |* 4 |     └─Hash Join      |            |       1 |
                            |  5 |       ├─Table Scan   | lp_cross_b |       1 |
                            |  6 |       └─Hash Build   |            |       1 |
                            |  7 |         └─Table Scan | lp_cross_c |       1 |
                            ----------------------------------------------------
                            
                              0 - columns: [a.id, a.ts]
                              4 - condition: b.k = c.k
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                            """ + LEADING_CROSS_PLAN.indent(4)).returns(rows);
            execute("CREATE TABLE lp_cross_copy AS (SELECT a.id, a.ts FROM " + join + ")");
            assertQuery("SELECT * FROM lp_cross_copy").noLeakCheck().timestamp("ts").expectSize().returns(rows);
        });
    }

    @Test
    public void testDisconnectedTimestampedLeadingCrossUnderLateralRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_cross_a (id INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_cross_b (k INT)");
            execute("CREATE TABLE lp_cross_c (k INT)");
            execute("INSERT INTO lp_cross_a VALUES (1, '2020-01-01T00:00:00Z'), (2, '2020-01-01T00:00:01Z'), (3, '2020-01-01T00:00:02Z')");
            execute("INSERT INTO lp_cross_b VALUES (1), (2), (3)");
            execute("INSERT INTO lp_cross_c VALUES (2), (3)");
            assertQuery("""
                    SELECT x.id, l.v
                    FROM (SELECT a.id, sum(a.id) OVER (ORDER BY a.ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) s
                          FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k) x
                    JOIN LATERAL (SELECT x.s v FROM long_sequence(1)) l ON true
                    """)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlanContaining("└─Cross Join", "├─Table Scan       | lp_cross_a", "└─Build", "└─Hash Join")
                    .withPlanContaining(LEADING_CROSS_PLAN.indent(20)).returns("""
                            id\tv
                            1\t1.0
                            1\t2.0
                            2\t4.0
                            2\t6.0
                            3\t7.0
                            3\t10.0
                            """);
            assertQuery("""
                    SELECT x.id, l.v
                    FROM (SELECT a.id, row_number() OVER () rn FROM lp_cross_a a CROSS JOIN lp_cross_b b JOIN lp_cross_c c ON b.k=c.k) x
                    JOIN LATERAL (SELECT x.rn v FROM long_sequence(1)) l ON true
                    """)
                    .noLeakCheck().inferRandomAccess().sizeMayVary()
                    .withBatchPlanContaining("└─Cross Join", "├─Hash Join", "└─Build", "└─Table Scan   | lp_cross_a")
                    .withPlanContaining(TRAILING_CROSS_PLAN.indent(20)).returns("""
                            id\tv
                            1\t1
                            2\t2
                            3\t3
                            1\t4
                            2\t5
                            3\t6
                            """);
        });
    }

    @Test
    public void testInnerConstantTermsCombineAcrossOriginsButOuterOnStaysSeparate() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND null WHERE true").noLeakCheck().fails(61, "boolean expression expected");
            assertRows("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND null WHERE false", false, "id\n");
            assertRows("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND null "
                            + "JOIN lp_join_l x ON r.k=x.k AND true ORDER BY l.id", false,
                    "id\n");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND true "
                    + "JOIN lp_join_l x ON r.k=x.k AND null").noLeakCheck().fails(98, "boolean expression expected");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k AND null "
                    + "JOIN lp_join_l x ON r.k=x.k WHERE l.id>0").noLeakCheck().fails(61, "boolean expression expected");
            assertRows("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k "
                            + "JOIN lp_join_l x ON r.k=x.k WHERE null AND true ORDER BY l.id", false,
                    "id\n");
            assertRows("SELECT l.id FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k "
                    + "AND null AND l.id IN (1,2,3) ORDER BY l.id", false, """
                    id
                    1
                    2
                    3
                    4
                    """);
            assertRows("SELECT l.id FROM lp_join_l l RIGHT JOIN lp_join_r r ON l.k=r.k "
                    + "AND null AND l.id IN (1,2,3) ORDER BY l.id", false, """
                    id
                    null
                    null
                    null
                    null
                    """);
            assertRows("SELECT l.id FROM lp_join_l l FULL JOIN lp_join_r r ON l.k=r.k "
                    + "AND null AND l.id IN (1,2,3) ORDER BY l.id", false, """
                    id
                    null
                    null
                    null
                    null
                    1
                    2
                    3
                    4
                    """);
            assertQuery("SELECT l.id FROM lp_join_l l CROSS JOIN lp_join_r r ON l.k=r.k AND null").noLeakCheck().fails(52, "Cross joins cannot have join clauses");
        });
    }

    @Test
    public void testInnerOnConjunctReadingLeftJoinFiltersAfterIt() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND pb.k + 0 = pc.k";
            assertQuery(sql).noLeakCheck().noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Left Join   |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |  3 |   │ ├─Table Scan   | pa    |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | pc    |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |  7 |     └─Projection   |       |       1 |
                            |* 8 |       └─Table Scan | pb    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [pa.w, pb.k, pc.k AS k1]
                              1 - condition: pc.k = pb.k + 0
                                  filter: true
                              2 - condition: pa.w = pc.k
                              7 - columns: [pb.k, pb.k + 0 AS key]
                              8 - filter: pb.x > 1
                            """)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: pb.k+0=pc.k
                                    Nested Loop Left Join
                                      filter: 1<pb.x
                                        Hash Join Light
                                          condition: pc.k=pa.w
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pa
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: pc
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """).returns("""
                            w\tk\tk1
                            1\t1\t1
                            3\t3\t3
                            null\tnull\tnull
                            """);
            assertSqlCursors(
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k WHERE pb.k + 0 = pc.k",
                    sql
            );
            assertSqlCursors(
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k WHERE pb.k + 0 = pc.k OR pb.k IS NULL",
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND (pb.k + 0 = pc.k OR pb.k IS NULL)"
            );
            final String nullExtended = "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > pa.w JOIN pc ON pa.w = pc.k AND pb.k + 0 = pc.k";
            assertQuery(nullExtended).noLeakCheck().noRandomAccess()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Left Join   |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |  3 |   │ ├─Table Scan   | pa    |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | pc    |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |  7 |     └─Projection   |       |       1 |
                            |  8 |       └─Table Scan | pb    |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [pa.w, pb.k, pc.k AS k1]
                              1 - condition: pc.k = pb.k + 0
                                  filter: pb.x > pa.w
                              2 - condition: pa.w = pc.k
                              7 - columns: [pb.x, pb.k, pb.k + 0 AS key]
                            """)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: pb.k+0=pc.k
                                    Nested Loop Left Join
                                      filter: pa.w<pb.x
                                      memoKeys: [pa.w]
                                        Hash Join Light
                                          condition: pc.k=pa.w
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pa
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: pc
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """).returns("""
                            w\tk\tk1
                            1\t1\t1
                            3\t3\t3
                            null\tnull\tnull
                            """);
            assertQuery(nullExtended + " ORDER BY pa.w")
                    .noLeakCheck().returns("""
                            w\tk\tk1
                            null\tnull\tnull
                            1\t1\t1
                            3\t3\t3
                            """);
            assertSqlCursors(
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > pa.w JOIN pc ON pa.w = pc.k WHERE pb.k + 0 = pc.k",
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > pa.w JOIN pc ON pa.w = pc.k AND pb.k + 0 = pc.k"
            );
        });
    }

    @Test
    public void testInnerOnConjunctReadingLeftJoinFiltersBeforeLaterFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = """
                    SELECT pa.w, pb.k, pc.k, pd.v
                    FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND pb.k + 0 = pc.k FULL JOIN pd ON pd.v = pc.k
                    """;
            assertQuery(sql).noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            |  Id | Operation            | Table | Workers |
                            ------------------------------------------------
                            |   0 | Projection           |       |       1 |
                            |*  1 | └─Hash Full Join     |       |       1 |
                            |*  2 |   ├─Hash Left Join   |       |       1 |
                            |*  3 |   │ ├─Hash Join      |       |       1 |
                            |   4 |   │ │ ├─Table Scan   | pa    |       1 |
                            |   5 |   │ │ └─Hash Build   |       |       1 |
                            |   6 |   │ │   └─Table Scan | pc    |       1 |
                            |   7 |   │ └─Hash Build     |       |       1 |
                            |   8 |   │   └─Projection   |       |       1 |
                            |*  9 |   │     └─Table Scan | pb    |       1 |
                            |  10 |   └─Hash Build       |       |       1 |
                            |  11 |     └─Table Scan     | pd    |       1 |
                            ------------------------------------------------
                            
                               0 - columns: [pa.w, pb.k, pc.k AS k1, pd.v]
                               1 - condition: pc.k = pd.v
                               2 - condition: pc.k = pb.k + 0
                                   filter: true
                               3 - condition: pa.w = pc.k
                               8 - columns: [pb.k, pb.k + 0 AS key]
                               9 - filter: pb.x > 1
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Full Outer Join Light
                                  condition: pd.v=pc.k
                                    Filter filter: pb.k+0=pc.k
                                        Nested Loop Left Join
                                          filter: 1<pb.x
                                            Hash Join Light
                                              condition: pc.k=pa.w
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: pa
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: pc
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pb
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pd
                            """);
            assertQuery(sql + " ORDER BY pd.v, pa.w").noLeakCheck().returns("""
                    w\tk\tk1\tv
                    null\tnull\tnull\tnull
                    3\t3\t3\tnull
                    1\t1\t1\t1
                    null\tnull\tnull\t2
                    null\tnull\tnull\t7
                    """);
            assertSqlCursors("""
                    SELECT p.w, p.bk k, p.ck k1, pd.v
                    FROM (SELECT pa.w, pb.k bk, pc.k ck FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k WHERE pb.k + 0 = pc.k) p
                    FULL JOIN pd ON pd.v = p.ck
                    """, sql);
        });
    }

    @Test
    public void testInnerOnConjunctReadingLeftJoinFiltersBeforeLaterRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = """
                    SELECT pa.w, pb.k, pc.k, pd.v
                    FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND pb.k + 0 = pc.k RIGHT JOIN pd ON pd.v = pc.k
                    """;
            assertQuery(sql).noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            |  Id | Operation            | Table | Workers |
                            ------------------------------------------------
                            |   0 | Projection           |       |       1 |
                            |*  1 | └─Hash Right Join    |       |       1 |
                            |*  2 |   ├─Hash Left Join   |       |       1 |
                            |*  3 |   │ ├─Hash Join      |       |       1 |
                            |   4 |   │ │ ├─Table Scan   | pa    |       1 |
                            |   5 |   │ │ └─Hash Build   |       |       1 |
                            |   6 |   │ │   └─Table Scan | pc    |       1 |
                            |   7 |   │ └─Hash Build     |       |       1 |
                            |   8 |   │   └─Projection   |       |       1 |
                            |*  9 |   │     └─Table Scan | pb    |       1 |
                            |  10 |   └─Hash Build       |       |       1 |
                            |  11 |     └─Table Scan     | pd    |       1 |
                            ------------------------------------------------
                            
                               0 - columns: [pa.w, pb.k, pc.k AS k1, pd.v]
                               1 - condition: pc.k = pd.v
                               2 - condition: pc.k = pb.k + 0
                                   filter: true
                               3 - condition: pa.w = pc.k
                               8 - columns: [pb.k, pb.k + 0 AS key]
                               9 - filter: pb.x > 1
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Right Outer Join Light
                                  condition: pd.v=pc.k
                                    Filter filter: pb.k+0=pc.k
                                        Nested Loop Left Join
                                          filter: 1<pb.x
                                            Hash Join Light
                                              condition: pc.k=pa.w
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: pa
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: pc
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pb
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pd
                            """);
            assertQuery(sql + " ORDER BY pd.v").noLeakCheck().returns("""
                    w\tk\tk1\tv
                    1\t1\t1\t1
                    null\tnull\tnull\t2
                    null\tnull\tnull\t7
                    """);
            assertSqlCursors("""
                    SELECT p.w, p.bk k, p.ck k1, pd.v
                    FROM (SELECT pa.w, pb.k bk, pc.k ck FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k WHERE pb.k + 0 = pc.k) p
                    RIGHT JOIN pd ON pd.v = p.ck
                    """, sql);
        });
    }

    @Test
    public void testInnerOnConjunctReadingOnlyInnerInputsAfterLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND pa.w + pc.k > 2";
            assertQuery(sql + " ORDER BY pa.w, pb.k").noLeakCheck().returns("""
                    w\tk\tk1
                    2\tnull\t2
                    2\t1\t2
                    2\t3\t2
                    3\tnull\t3
                    3\t1\t3
                    3\t3\t3
                    5\tnull\t5
                    5\t1\t5
                    5\t3\t5
                    """);
            assertSqlCursors(
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k WHERE pa.w + pc.k > 2",
                    sql
            );
        });
    }

    @Test
    public void testInnerOnConstantConjunctAfterLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            assertQuery("SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND 1 = 0")
                    .noLeakCheck().returns("w\tk\tk1\n");
            assertQuery("SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND 1 = 1 ORDER BY pa.w, pb.k")
                    .noLeakCheck().returns("""
                            w\tk\tk1
                            null\tnull\tnull
                            null\t1\tnull
                            null\t3\tnull
                            1\tnull\t1
                            1\t1\t1
                            1\t3\t1
                            2\tnull\t2
                            2\t1\t2
                            2\t3\t2
                            3\tnull\t3
                            3\t1\t3
                            3\t3\t3
                            5\tnull\t5
                            5\t1\t5
                            5\t3\t5
                            """);
            assertSqlCursors(
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k",
                    "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 JOIN pc ON pa.w = pc.k AND 1 = 1"
            );
        });
    }

    @Test
    public void testInnerOnConjunctReadingAsOfJoinStaysAfterIt() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = "SELECT ta.w, tb.k, pc.k FROM ta ASOF JOIN tb JOIN pc ON ta.w = pc.k AND tb.k + 0 = pc.k";
            assertQuery(sql).noLeakCheck().noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation                    | Table | Workers |
                            -------------------------------------------------------
                            |  0 | Projection                   |       |       1 |
                            |* 1 | └─Hash Join                  |       |       1 |
                            |  2 |   ├─Projection               |       |       1 |
                            |  3 |   │ └─Asof Join Frame Lookup |       |       1 |
                            |  4 |   │   ├─Table Scan           | ta    |       1 |
                            |  5 |   │   └─Table Scan           | tb    |       1 |
                            |  6 |   └─Table Scan               | pc    |       1 |
                            -------------------------------------------------------
                            
                              0 - columns: [ta.w, tb.k, pc.k AS k1]
                              1 - condition: ta.w = pc.k AND tb.k + 0 = pc.k
                              2 - columns: [ta.w, tb.k, tb.k + 0 AS key]
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            SelectedRecord
                                Filter filter: tb.k+0=pc.k
                                    Hash Join Light
                                      condition: pc.k=ta.w
                                        AsOf Join Fast
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: ta
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tb
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: pc
                            """).returns("""
                            w\tk\tk1
                            1\t1\t1
                            3\t3\t3
                            """);
            assertSqlCursors(
                    "SELECT ta.w, tb.k, pc.k FROM ta ASOF JOIN tb JOIN pc ON ta.w = pc.k WHERE tb.k + 0 = pc.k",
                    sql
            );
        });
    }

    @Test
    public void testLeftOnConjunctStaysInLeftJoinBeforeInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnTables();
            final String sql = "SELECT pa.w, pb.k, pc.k FROM pa LEFT JOIN pb ON pb.x > 1 AND pb.k + 0 = pa.w JOIN pc ON pa.w = pc.k";
            assertQuery(sql + " ORDER BY pa.w").noLeakCheck().returns("""
                    w\tk\tk1
                    null\tnull\tnull
                    1\t1\t1
                    2\tnull\t2
                    3\t3\t3
                    5\tnull\t5
                    """);
            assertSqlCursors("""
                    SELECT p.w, p.k, pc.k FROM (
                        SELECT pa.w, b.k FROM pa LEFT JOIN (SELECT * FROM pb WHERE x > 1) b ON b.k + 0 = pa.w
                    ) p JOIN pc ON p.w = pc.k
                    """, sql);
        });
    }

    @Test
    public void testInnerThenLeftJoinUsesAllThreeSources() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (boolean isFullFat : new boolean[]{false, true}) {
                assertRows("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k "
                                + "LEFT JOIN lp_join_r x ON l.k=x.k ORDER BY l.id", isFullFat,
                        """
                                id
                                1
                                1
                                1
                                1
                                2
                                3
                                """);
            }
        });
    }

    @Test
    public void testJoinFactoriesAndExplainSurviveCompilerReuseAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            RecordCursorFactory retained = null;
            RecordCursorFactory explain = null;
            final String expected = """
                    lid	rid
                    1	10
                    2	null
                    3	13
                    4	null
                    """;
            String expectedPlan;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String sql = "SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k AND r.v IN (11,31) ORDER BY lid,rid";
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, expected);
                }
                try {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    Assert.assertNotNull(compiler.getPlanForTesting());
                    explain = compiler.compile("EXPLAIN " + sql, sqlExecutionContext).getRecordCursorFactory();
                    expectedPlan = printFactory(explain);
                    assertFailure(compiler, "SELECT lp_missing_fn(l.id) FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k", "unknown function name");
                    try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM lp_join_l", sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals("count\n4\n", printFactory(factory));
                    }
                } catch (Throwable th) {
                    if (retained != null) {
                        retained.close();
                    }
                    if (explain != null) {
                        explain.close();
                    }
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained; RecordCursorFactory plan = explain) {
                assertRowsOnly(factory, expected);
                TestUtils.assertEquals(expectedPlan, printFactory(plan));
            }
        });
    }

    @Test
    public void testJoinPruningRetainsSurvivingTimestampAliasDesignation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_join_ts_l(id INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_join_ts_r(id INT)");
            execute("INSERT INTO lp_join_ts_l VALUES (1,'2020-01-01'),(2,'2020-01-02')");
            execute("INSERT INTO lp_join_ts_r VALUES (1),(2)");
            final String sql = "SELECT q.b FROM (SELECT ts a,ts b,id FROM lp_join_ts_l) q JOIN lp_join_ts_r r ON q.id=r.id";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (boolean fullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(fullFat);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(fullFat ? 0 : -1, factory.getMetadata().getTimestampIndex());
                        assertRowsOnly(factory, "b\n2020-01-01T00:00:00.000000Z\n2020-01-02T00:00:00.000000Z\n");
                    }
                    try (RecordCursorFactory factory = compiler.compile(sql + " ORDER BY q.b", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(0, factory.getMetadata().getTimestampIndex());
                        assertRowsOnly(factory, "b\n2020-01-01T00:00:00.000000Z\n2020-01-02T00:00:00.000000Z\n");
                    }
                }
            }
        });
    }

    @Test
    public void testJoinValidationAndMissingTimestampRecover() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertQuery("SELECT id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k").noLeakCheck().fails(7, "Ambiguous column [name=id]");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON k=r.k").noLeakCheck().fails(49, "Ambiguous column [name=k]");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=missing.k").noLeakCheck().fails(53, "Invalid table name or alias");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.missing=r.k").noLeakCheck().fails(49, "Invalid column: l.missing");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r l ON l.k=l.k").noLeakCheck().fails(44, "Duplicate table or alias: l");
            assertQuery("SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.ts").noLeakCheck().fails(53, "join column type mismatch");
            assertQuery("SELECT l.id FROM lp_join_l l SPLICE JOIN lp_join_r r ON l.k=r.k JOIN lp_join_r x ON l.k=x.k").noLeakCheck().fails(29, "left side of time series join has no timestamp");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertFailure(compiler, "SELECT l.id FROM lp_join_l l SPLICE JOIN lp_join_r r ON l.k=r.k JOIN lp_join_r x ON l.k=x.k", "left side of time series join has no timestamp");
                try (RecordCursorFactory factory = compiler.compile("SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k ORDER BY lid,rid", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNotNull(compiler.getPlanForTesting());
                    assertRowsOnly(factory, "lid\trid\n1\t10\n1\t11\n2\t12\n3\t13\n");
                }
            }
        });
    }

    @Test
    public void testKeylessLeftJoinsAfterNullingJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTablesForKeylessLeftJoin();
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.k = d.k", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Right Outer Join%s
                              condition: d.k=a.k
                                Hash Join%s
                                  condition: b.k=a.k
                        """.formatted(light, light), new String[]{"└─Outer Left Join", "├─Hash Right Join", "│ ├─Hash Join", "filter: a.x >= c.y", "condition: a.k = d.k", "condition: a.k = b.k"}, """
                        k	x	id	s	dk	v
                        null	null	null		null	3
                        null	null	null		5	2
                        2	5	1	p	2	0
                        2	5	1	p	2	1
                        2	20	1	p	2	0
                        2	20	1	p	2	1
                        2	20	2	q	2	0
                        2	20	2	q	2	1
                        """);
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.k = d.k AND a.x > d.v + 5", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Right Outer Join%s
                              condition: d.k=a.k
                              filter: d.v+5<a.x
                        """.formatted(light), new String[]{"└─Outer Left Join", "├─Hash Right Join", "filter: a.x >= c.y", "condition: a.k = d.k", "filter: a.x > d.v + 5"}, """
                        k	x	id	s	dk	v
                        null	null	null		null	3
                        null	null	null		5	2
                        2	20	1	p	2	0
                        2	20	1	p	2	1
                        2	20	2	q	2	0
                        2	20	2	q	2	1
                        """);
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.x < d.v * 10", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Nested Loop Right Join
                              filter: a.x<d.v*10
                        """, new String[]{"└─Outer Left Join", "├─Nested Loop Right Join", "filter: a.x >= c.y", "filter: a.x < d.v * 10"}, """
                        k	x	id	s	dk	v
                        null	null	null		2	0
                        1	10	1	p	null	3
                        1	10	1	p	5	2
                        2	5	1	p	null	3
                        2	5	1	p	2	1
                        2	5	1	p	5	2
                        2	20	1	p	null	3
                        2	20	2	q	null	3
                        """);
                // the LEFT JOIN also runs after a keyed INNER join after the outer join, reading the outer join's record
                // through it; the INNER join on d.v keeps the rows the outer join NULL-extends for d.v 2 and 3
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.k = d.k JOIN lp_kl_b b2 ON b2.k = d.v", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Join%s
                              condition: b2.k=d.v
                                Hash Right Outer Join%s
                                  condition: d.k=a.k
                        """.formatted(light, light), new String[]{"└─Outer Left Join", "├─Hash Join", "│ ├─Hash Right Join", "condition: d.v = b2.k", "condition: a.k = d.k"}, """
                        k	x	id	s	dk	v
                        null	null	null		null	3
                        null	null	null		5	2
                        2	5	1	p	2	1
                        2	20	1	p	2	1
                        2	20	2	q	2	1
                        """);
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.k = d.k AND a.x > d.v + 5 JOIN lp_kl_b b2 ON b2.k = d.v", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Join%s
                              condition: b2.k=d.v
                                Hash Right Outer Join%s
                                  condition: d.k=a.k
                                  filter: d.v+5<a.x
                        """.formatted(light, light), new String[]{"└─Outer Left Join", "├─Hash Join", "│ ├─Hash Right Join", "condition: d.v = b2.k", "condition: a.k = d.k", "filter: a.x > d.v + 5"}, """
                        k	x	id	s	dk	v
                        null	null	null		null	3
                        null	null	null		5	2
                        2	20	1	p	2	1
                        2	20	2	q	2	1
                        """);
                // the INNER join on d.k keeps the row the outer join NULL-extends for d.k 2
                assertKeylessLeftJoin("RIGHT JOIN lp_kl_d d ON a.x < d.v * 10 JOIN lp_kl_b b2 ON b2.k = d.k", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Join%s
                              condition: b2.k=d.k
                                Nested Loop Right Join
                                  filter: a.x<d.v*10
                        """.formatted(light), new String[]{"└─Outer Left Join", "├─Hash Join", "│ ├─Nested Loop Right Join", "condition: d.k = b2.k", "filter: a.x < d.v * 10"}, """
                        k	x	id	s	dk	v
                        null	null	null		2	0
                        2	5	1	p	2	1
                        """);
                assertKeylessLeftJoin("FULL JOIN lp_kl_d d ON a.x < d.v * 10 JOIN lp_kl_b b2 ON b2.k = d.k", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Join%s
                              condition: b2.k=d.k
                                Nested Loop Full Join
                                  filter: a.x<d.v*10
                        """.formatted(light), new String[]{"└─Outer Left Join", "├─Hash Join", "│ ├─Nested Loop Full Join", "condition: d.k = b2.k", "filter: a.x < d.v * 10"}, """
                        k	x	id	s	dk	v
                        null	null	null		2	0
                        2	5	1	p	2	1
                        """);
                assertKeylessLeftJoin("FULL JOIN lp_kl_d d ON a.x < d.v * 10", isFullFat, """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Nested Loop Full Join
                              filter: a.x<d.v*10
                        """, new String[]{"└─Outer Left Join", "├─Nested Loop Full Join", "filter: a.x >= c.y", "filter: a.x < d.v * 10"}, """
                        k	x	id	s	dk	v
                        null	null	null		2	0
                        1	10	1	p	null	3
                        1	10	1	p	5	2
                        2	5	1	p	null	3
                        2	5	1	p	2	1
                        2	5	1	p	5	2
                        2	20	1	p	null	3
                        2	20	2	q	null	3
                        3	30	1	p	null	null
                        3	30	2	q	null	null
                        """);
            }
        });
    }

    @Test
    public void testKeylessLeftJoinsAfterNullingJoinReturnsRowsAsWritten() throws Exception {
        // the inner LIMIT of the reference keeps its LEFT JOIN before the outer join, the other one the WHERE after it;
        // a keyed INNER join after the outer join, which the LEFT JOIN runs after, keeps some of the rows the outer join
        // NULL-extends
        final String[] leftConditions = {"a.x >= c.y", "a.x IS NULL OR a.x > c.y", "true", "false", "c.id > 1", "a.x > 10", "c.s != 'p' AND a.x IS NOT NULL"};
        final String[] outerConditions = {"a.k = d.k", "a.k = d.k AND a.x > d.v + 5", "a.x < d.v * 10", "d.v > 1", "false"};
        final String[] filters = {"true", "c.id > 1", "c.id IS NULL", "c.s = 'q'", "a.k > 1", "a.k IS NULL", "d.k > 2", "d.v IS NULL", "a.k + c.id > 3", "coalesce(c.id, d.v) > 1", "a.k = d.v"};
        final String[] tails = {"", " JOIN lp_kl_b b2 ON b2.k = d.v"};
        assertMemoryLeak(() -> {
            createTablesForKeylessLeftJoin();
            int liftedCount = 0;
            int liftedPastInnerCount = 0;
            int queryCount = 0;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String table : new String[]{"lp_kl_c", "lp_kl_e"}) {
                    for (String leftCondition : leftConditions) {
                        final String left = " FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k LEFT JOIN " + table + " c ON " + leftCondition;
                        for (String outerCondition : outerConditions) {
                            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                                for (String tail : tails) {
                                    final String outer = " " + joinType + " JOIN lp_kl_d d ON " + outerCondition + tail;
                                    for (String filter : filters) {
                                        final String actual = "SELECT a.k, a.x, c.id, c.y, c.s, d.k dk, d.v" + left + outer
                                                + " WHERE " + filter + " ORDER BY k, x, id, dk, v";
                                        final String reference = "SELECT * FROM (SELECT q.*, d.k dk, d.v FROM (SELECT a.k, a.x, c.id, c.y, c.s" + left + " LIMIT 1_000) q"
                                                + outer.replace("a.", "q.") + " LIMIT 1_000) WHERE "
                                                + filter.replace("a.", "").replace("c.", "").replace("d.k", "dk").replace("d.v", "v") + " ORDER BY k, x, id, dk, v";
                                        compiler.setFullFatJoins((queryCount++ & 1) == 1);
                                        TestUtils.assertSqlCursors(compiler, sqlExecutionContext, reference, actual, LOG);
                                        final String plan = getPlanSink(actual).getSink().toString();
                                        final int check = plan.indexOf(isBatchEngine() ? "Outer Left Join" : "outerJoinCheck: true");
                                        if (check >= 0) {
                                            liftedCount++;
                                            final int innerJoin = isBatchEngine()
                                                    ? Math.max(plan.indexOf("condition: d.v = b2.k"), plan.indexOf("condition: b2.k = d.v"))
                                                    : plan.indexOf("condition: b2.k=d.v");
                                            if (!tail.isEmpty() && check < innerJoin) {
                                                liftedPastInnerCount++;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Assert.assertTrue(liftedCount + " of " + queryCount, liftedCount * 4 > queryCount);
            // half of the queries have the INNER join
            Assert.assertTrue(liftedPastInnerCount + " of " + queryCount, liftedPastInnerCount * 8 > queryCount);
        });
    }

    @Test
    public void testKeylessLeftJoinRunsAfterInnerJoinsAfterNullingJoin() throws Exception {
        // the LEFT JOIN runs after the RIGHT JOIN and the keyed INNER joins after it that do not read its input, and
        // before any other join; the reference keeps it before the RIGHT JOIN behind the LIMIT
        final String[][] cases = {
                // two keyed INNER joins
                {" JOIN lp_kl_b b2 ON b2.k = d.v JOIN lp_kl_b b3 ON b3.k = d.k", """
                        Nested Loop Left Join
                          filter: a.x>=c.y
                          memoKeys: [a.x]
                          outerJoinCheck: true
                            Hash Join%s
                              condition: b3.k=d.k
                                Hash Join%s
                                  condition: b2.k=d.v
                                    Hash Right Outer Join%s
                        """,
                        "└─Outer Left Join", "├─Hash Join", "│ ├─Hash Join", "│ │ ├─Hash Right Join", "condition: d.k = b3.k", "condition: d.v = b2.k"},
                // the key of the INNER join reads the input of the LEFT JOIN, on either side
                {" JOIN lp_kl_b b2 ON b2.k = c.id", """
                        Hash Join%s
                          condition: b2.k=c.id
                            Nested Loop Left Join
                              filter: a.x>=c.y
                              memoKeys: [a.x]
                              outerJoinCheck: true
                                Hash Right Outer Join%s
                        """,
                        "└─Hash Join", "├─Outer Left Join", "│ ├─Hash Right Join", "condition: c.id = b2.k"},
                {" JOIN lp_kl_b b2 ON c.id = b2.k", """
                        Hash Join%s
                          condition: b2.k=c.id
                            Nested Loop Left Join
                              filter: a.x>=c.y
                              memoKeys: [a.x]
                              outerJoinCheck: true
                                Hash Right Outer Join%s
                        """,
                        "└─Hash Join", "├─Outer Left Join", "│ ├─Hash Right Join", "condition: c.id = b2.k"},
                // a key-less CROSS join
                {" CROSS JOIN lp_kl_b b2", """
                        Cross Join
                            Nested Loop Left Join
                              filter: a.x>=c.y
                              memoKeys: [a.x]
                              outerJoinCheck: true
                                Hash Right Outer Join%s
                        """,
                        "└─Cross Join", "├─Outer Left Join", "│ ├─Hash Right Join"},
                // a later outer join
                {" JOIN lp_kl_b b2 ON b2.k = d.v LEFT JOIN lp_kl_b b3 ON b3.k = d.k", """
                        Hash Left Outer Join%s
                          condition: b3.k=d.k
                            Nested Loop Left Join
                              filter: a.x>=c.y
                              memoKeys: [a.x]
                              outerJoinCheck: true
                                Hash Join%s
                                  condition: b2.k=d.v
                                    Hash Right Outer Join%s
                        """,
                        "└─Hash Left Join", "├─Outer Left Join", "│ ├─Hash Join", "│ │ ├─Hash Right Join", "condition: d.k = b3.k", "condition: d.v = b2.k"}
        };
        assertMemoryLeak(() -> {
            createTablesForKeylessLeftJoin();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String[] testCase : cases) {
                    final String tail = testCase[0];
                    final String actual = "SELECT a.k, a.x, c.id, d.k dk, d.v, b2.k b2k FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k"
                            + " LEFT JOIN lp_kl_c c ON a.x >= c.y RIGHT JOIN lp_kl_d d ON a.k = d.k" + tail + " ORDER BY k, x, id, dk, v, b2k";
                    final String reference = "SELECT q.k, q.x, q.id, d.k dk, d.v, b2.k b2k FROM (SELECT a.k, a.x, c.id, c.y FROM lp_kl_a a"
                            + " JOIN lp_kl_b b ON a.k = b.k LEFT JOIN lp_kl_c c ON a.x >= c.y LIMIT 1_000) q RIGHT JOIN lp_kl_d d ON q.k = d.k"
                            + tail.replace("c.id", "q.id") + " ORDER BY k, x, id, dk, v, b2k";
                    final String[] batchExpected = java.util.Arrays.copyOfRange(testCase, 2, testCase.length);
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        final String light = isFullFat ? "" : " Light";
                        compiler.setFullFatJoins(isFullFat);
                        TestUtils.assertSqlCursors(compiler, sqlExecutionContext, reference, actual, LOG);
                        assertQuery(actual)
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withBatchPlanContaining(batchExpected)
                                .assertsPlanContaining(testCase[1].formatted(light, light, light).indent(8));
                    }
                }
            }
        });
    }

    @Test
    public void testKeylessLeftJoinStaysBeforeNullingJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTablesForKeylessLeftJoin();
            final String columns = "SELECT a.k, c.id, d.k dk FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k ";
            final String rightJoin = " RIGHT JOIN lp_kl_d d ON a.k = d.k";
            final String[] queries = {
                    // the ON clause or the input yields other rows on another evaluation
                    columns + "LEFT JOIN lp_kl_c c ON a.x >= c.y + rnd_int(0, 1, 0)" + rightJoin,
                    columns + "LEFT JOIN (SELECT id + rnd_int(0, 1, 0) id, y FROM lp_kl_c) c ON a.x >= c.y" + rightJoin,
                    // the outer join reads the input
                    columns + "LEFT JOIN lp_kl_c c ON a.x >= c.y" + rightJoin + " AND c.id > 1",
                    // a keyed FULL join keeps each row of its left side
                    columns + "LEFT JOIN lp_kl_c c ON a.x >= c.y FULL JOIN lp_kl_d d ON a.k = d.k",
                    // a key
                    columns + "LEFT JOIN lp_kl_c c ON a.x = c.y" + rightJoin,
                    // a join between the two reads the input
                    columns + "LEFT JOIN lp_kl_c c ON a.x >= c.y JOIN lp_kl_c c2 ON c2.id = c.id" + rightJoin
            };
            for (String query : queries) {
                assertQuery(query).noLeakCheck()
                        .withBatchPlanNotContaining("Outer Left Join")
                        .assertsPlanNotContaining("outerJoinCheck");
            }
        });
    }

    @Test
    public void testKeylessLeftJoinReducesWithNullingJoinItJoinsAfter() throws Exception {
        assertMemoryLeak(() -> {
            createTablesForKeylessLeftJoin();
            final String query = "SELECT a.k, c.id, d.k dk FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k LEFT JOIN lp_kl_c c ON a.x >= c.y "
                    + "RIGHT JOIN lp_kl_d d ON a.k = d.k WHERE ";
            // the WHERE drops the rows that the RIGHT JOIN NULL-extends, and keeps those that the LEFT JOIN does
            assertQuery(query + "a.k > 0")
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Outer Left Join", "Hash Right Join", "Hash Full Join")
                    .assertsPlanNotContaining("outerJoinCheck", "Outer Join");
            // also when the LEFT JOIN runs after a keyed INNER join after the RIGHT JOIN
            assertQuery(query.replace("WHERE", "JOIN lp_kl_b b2 ON b2.k = d.v WHERE") + "a.k > 0")
                    .noLeakCheck()
                    .withBatchPlanNotContaining("Outer Left Join", "Hash Right Join", "Hash Full Join")
                    .assertsPlanNotContaining("outerJoinCheck", "Outer Join");
            // the WHERE drops the rows that either of them NULL-extends
            assertQuery(query + "c.id > 1 ORDER BY k, id, dk")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            |  Id | Operation                | Table   | Workers |
                            ------------------------------------------------------
                            |   0 | Sort                     |         |       1 |
                            |   1 | └─Projection             |         |       1 |
                            |*  2 |   └─Filter               |         |       1 |
                            |   3 |     └─Cross Join         |         |       1 |
                            |*  4 |       ├─Hash Join        |         |       1 |
                            |*  5 |       │ ├─Hash Join      |         |       1 |
                            |   6 |       │ │ ├─Table Scan   | lp_kl_a |       1 |
                            |   7 |       │ │ └─Hash Build   |         |       1 |
                            |   8 |       │ │   └─Table Scan | lp_kl_b |       1 |
                            |   9 |       │ └─Hash Build     |         |       1 |
                            |  10 |       │   └─Table Scan   | lp_kl_d |       1 |
                            |  11 |       └─Build            |         |       1 |
                            |* 12 |         └─Table Scan     | lp_kl_c |       1 |
                            ------------------------------------------------------
                            
                               0 - keys: [k, id, dk]
                               1 - columns: [a.k, c.id, d.k AS dk]
                               2 - filter: a.x >= c.y
                               4 - condition: a.k = d.k
                               5 - condition: a.k = b.k
                              12 - filter: c.id > 1
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [k, id, dk]
                                SelectedRecord
                                    Filter filter: a.x>=c.y
                                        Cross Join
                                            Hash Join Light
                                              condition: d.k=a.k
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_kl_a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_kl_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_kl_d
                                            Materialize
                                                Async JIT Filter workers: 1
                                                  filter: 1<id
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_kl_c
                            """)
                    .returns("""
                            k	id	dk
                            2	2	2
                            2	2	2
                            """);
            // a WHERE over a sub-query reaches its join after join ordering ran the LEFT JOIN after the keyed INNER join
            // after the RIGHT JOIN: it drops the rows that the RIGHT JOIN NULL-extends, and those that the LEFT JOIN does
            // unless it keeps a row with the columns of c alone NULL
            final String left = "FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k LEFT JOIN lp_kl_c c ON a.x >= c.y";
            final String tail = " RIGHT JOIN lp_kl_d d ON a.k = d.k JOIN lp_kl_b b2 ON b2.k = d.v";
            final String[][] filters = {
                    {"p.id > 1", "Cross Join", """
                            k	id	dk	b2k	ek
                            2	2	2	1	2
                            """},
                    {"p.k + p.id > 2", "Cross Join", """
                            k	id	dk	b2k	ek
                            2	1	2	1	2
                            2	1	2	1	2
                            2	2	2	1	2
                            """},
                    {"coalesce(p.id, p.k) > 1", "Nested Loop Left Join", """
                            k	id	dk	b2k	ek
                            2	2	2	1	2
                            """}
            };
            for (String[] filter : filters) {
                final String actual = "SELECT p.k, p.id, p.dk, p.b2k, e.k ek FROM (SELECT a.k, c.id, d.k dk, b2.k b2k " + left + tail
                        + ") p RIGHT JOIN lp_kl_b e ON p.k = e.k WHERE " + filter[0] + " ORDER BY id";
                final String reference = "SELECT p.k, p.id, p.dk, p.b2k, e.k ek FROM (SELECT a.k, a.id, d.k dk, b2.k b2k FROM (SELECT a.k, c.id "
                        + left + " LIMIT 1_000) a" + tail + " LIMIT 1_000) p RIGHT JOIN lp_kl_b e ON p.k = e.k WHERE " + filter[0] + " ORDER BY id";
                assertSqlCursors(reference, actual);
                assertQuery(actual)
                        .noLeakCheck()
                        .withPlanContaining(filter[1])
                        .withBatchPlanContaining(filter[1])
                        .returns(filter[2]);
                assertQuery(actual).noLeakCheck()
                        .withBatchPlanNotContaining("Outer Left Join", "Hash Right Join", "Hash Full Join")
                        .assertsPlanNotContaining("outerJoinCheck", "Outer Join");
            }
        });
    }

    @Test
    public void testLeftJoinJoinsBeforeCrossInputItsOnDoesNotRead() throws Exception {
        assertMemoryLeak(() -> {
            createLeftJoinAnchorTables();
            final String join = "lp_anchor_a a CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b ON b.id = a.id";
            final String sql = "SELECT count(), sum(c.k), sum(b.w) FROM " + join;
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation          | Table       | Workers |
                            ---------------------------------------------------
                            |  0 | Group By           |             |       1 |
                            |  1 | └─Cross Join       |             |       1 |
                            |* 2 |   ├─Hash Left Join |             |       1 |
                            |  3 |   │ ├─Table Scan   | lp_anchor_a |       1 |
                            |  4 |   │ └─Hash Build   |             |       1 |
                            |  5 |   │   └─Table Scan | lp_anchor_b |       1 |
                            |  6 |   └─Build          |             |       1 |
                            |  7 |     └─Table Scan   | lp_anchor_c |       1 |
                            ---------------------------------------------------
                            
                              0 - values: [count(), sum(c.k), sum(b.w) AS sum1]
                              2 - condition: a.id = b.id
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(c.k),sum(b.w)]
                                Cross Join
                                    Hash Left Outer Join Light
                                      condition: b.id=a.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_anchor_a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_b
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_anchor_c
                            """).returns("count\tsum\tsum1\n8\t120\t1002\n");
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize().returns("count\tsum\tsum1\n8\t120\t1002\n");
            assertQuery("SELECT a.id, c.k, b.w FROM " + join + " ORDER BY a.id, c.k, b.w").noLeakCheck().returns("""
                    id\tk\tw
                    1\t10\t100
                    1\t10\t101
                    1\t20\t100
                    1\t20\t101
                    2\t10\tnull
                    2\t20\tnull
                    3\t10\t300
                    3\t20\t300
                    """);
        });
    }

    @Test
    public void testLeftJoinStaysAfterKeyedInput() throws Exception {
        assertMemoryLeak(() -> {
            createLeftJoinAnchorTables();
            assertQuery("""
                    SELECT count(), sum(c.k), sum(b.w)
                    FROM lp_anchor_a a CROSS JOIN lp_anchor_c c JOIN lp_anchor_c c2 ON c2.k = c.k LEFT JOIN lp_anchor_b b ON b.id = a.id
                    """).noLeakCheck().noRandomAccess().expectSize()
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation          | Table       | Workers |
                            ---------------------------------------------------
                            |  0 | Group By           |             |       1 |
                            |* 1 | └─Hash Left Join   |             |       1 |
                            |* 2 |   ├─Hash Join      |             |       1 |
                            |  3 |   │ ├─Cross Join   |             |       1 |
                            |  4 |   │ │ ├─Table Scan | lp_anchor_a |       1 |
                            |  5 |   │ │ └─Table Scan | lp_anchor_c |       1 |
                            |  6 |   │ └─Hash Build   |             |       1 |
                            |  7 |   │   └─Table Scan | lp_anchor_c |       1 |
                            |  8 |   └─Hash Build     |             |       1 |
                            |  9 |     └─Table Scan   | lp_anchor_b |       1 |
                            ---------------------------------------------------
                            
                              0 - values: [count(), sum(c.k), sum(b.w) AS sum1]
                              1 - condition: a.id = b.id
                              2 - condition: c.k = c2.k
                            
                            Note
                              - operation 3 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .withPlan("""
                            GroupBy vectorized: false
                              values: [count(*),sum(c.k),sum(b.w)]
                                Hash Left Outer Join Light
                                  condition: b.id=a.id
                                    Hash Join Light
                                      condition: c2.k=c.k
                                        Cross Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_c
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_anchor_b
                            """).returns("count\tsum\tsum1\n8\t120\t1002\n");
        });
    }

    @Test
    public void testLeftJoinStaysAfterInputsItDoesNotCommuteWith() throws Exception {
        assertMemoryLeak(() -> {
            createLeftJoinAnchorTables();
            assertQuery("""
                    SELECT a.id, c.k, b.w
                    FROM lp_anchor_a a CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b ON b.id = a.id AND b.w > c.k * 10
                    ORDER BY a.id, c.k, b.w
                    """).noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation            | Table       | Workers |
                            -----------------------------------------------------
                            |  0 | Sort                 |             |       1 |
                            |  1 | └─Projection         |             |       1 |
                            |* 2 |   └─Hash Left Join   |             |       1 |
                            |  3 |     ├─Cross Join     |             |       1 |
                            |  4 |     │ ├─Table Scan   | lp_anchor_a |       1 |
                            |  5 |     │ └─Build        |             |       1 |
                            |  6 |     │   └─Table Scan | lp_anchor_c |       1 |
                            |  7 |     └─Hash Build     |             |       1 |
                            |  8 |       └─Table Scan   | lp_anchor_b |       1 |
                            -----------------------------------------------------
                            
                              0 - keys: [id, k, w]
                              1 - columns: [a.id, c.k, b.w]
                              2 - condition: a.id = b.id
                                  filter: b.w > c.k * 10
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id, k, w]
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: b.id=a.id
                                      filter: c.k*10<b.w
                                        Cross Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_a
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_c
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_anchor_b
                            """).returns("""
                            id\tk\tw
                            1\t10\t101
                            1\t20\tnull
                            2\t10\tnull
                            2\t20\tnull
                            3\t10\t300
                            3\t20\t300
                            """);
            assertQuery("""
                    SELECT a.id, c.k, b.w
                    FROM lp_anchor_a a CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b ON b.id = a.id
                    WHERE b.w = c.k * 10
                    """).noLeakCheck().noRandomAccess().returns("""
                    id\tk\tw
                    1\t10\t100
                    """);
            assertQuery("""
                    SELECT count(), count(b2.w), sum(c.k)
                    FROM lp_anchor_a a CROSS JOIN lp_anchor_c c RIGHT JOIN lp_anchor_b b1 ON b1.id = a.id LEFT JOIN lp_anchor_b b2 ON b2.id = a.id
                    """).noLeakCheck().noRandomAccess().expectSize().returns("count\tcount1\tsum\n11\t10\t150\n");
            assertQuery("""
                    SELECT count(), count(b2.w), sum(c.k)
                    FROM lp_anchor_a a LEFT JOIN lp_anchor_b b1 ON b1.id = a.id CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b2 ON b2.id = b1.id
                    """).noLeakCheck().noRandomAccess().expectSize().returns("count\tcount1\tsum\n12\t10\t180\n");
            assertQuery("""
                    SELECT a.id, l.k, b.w
                    FROM lp_anchor_a a CROSS JOIN LATERAL (SELECT k FROM lp_anchor_c c WHERE c.k > a.id * 5 ORDER BY k LIMIT 1) l
                    LEFT JOIN lp_anchor_b b ON b.id = a.id
                    ORDER BY a.id, b.w
                    """).noLeakCheck().returns("""
                    id\tk\tw
                    1\t10\t100
                    1\t10\t101
                    2\t20\tnull
                    3\t20\t300
                    """);
            final String asOfRows = """
                    id\tv\tk\tw
                    1\t7\t10\t100
                    1\t7\t10\t101
                    1\t7\t20\t100
                    1\t7\t20\t101
                    3\t8\t10\t300
                    3\t8\t20\t300
                    """;
            assertQuery("""
                    SELECT t.id, q.v, c.k, b.w
                    FROM lp_anchor_t t ASOF JOIN lp_anchor_q q CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b ON b.id = t.id
                    ORDER BY t.id, c.k, b.w
                    """).noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------------------------
                            |  Id | Operation                      | Table       | Workers |
                            ----------------------------------------------------------------
                            |   0 | Sort                           |             |       1 |
                            |   1 | └─Projection                   |             |       1 |
                            |   2 |   └─Cross Join                 |             |       1 |
                            |*  3 |     ├─Hash Left Join           |             |       1 |
                            |   4 |     │ ├─Asof Join Frame Lookup |             |       1 |
                            |   5 |     │ │ ├─Table Scan           | lp_anchor_t |       1 |
                            |   6 |     │ │ └─Table Scan           | lp_anchor_q |       1 |
                            |   7 |     │ └─Hash Build             |             |       1 |
                            |   8 |     │   └─Table Scan           | lp_anchor_b |       1 |
                            |   9 |     └─Build                    |             |       1 |
                            |  10 |       └─Table Scan             | lp_anchor_c |       1 |
                            ----------------------------------------------------------------
                            
                               0 - keys: [id, k, w]
                               1 - columns: [t.id, q.v, c.k, b.w]
                               3 - condition: t.id = b.id
                            """)
                    .withPlan("""
                            Encode sort
                              keys: [id, k, w]
                                SelectedRecord
                                    Cross Join
                                        Hash Left Outer Join Light
                                          condition: b.id=t.id
                                            AsOf Join Fast
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_anchor_t
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_anchor_q
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_anchor_b
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_anchor_c
                            """).returns(asOfRows);
            assertQuery("""
                    SELECT t.id, q.v, c.k, b.w
                    FROM lp_anchor_t t CROSS JOIN lp_anchor_c c LEFT JOIN lp_anchor_b b ON b.id = t.id ASOF JOIN lp_anchor_q q
                    ORDER BY t.id, c.k, b.w
                    """).noLeakCheck().returns(asOfRows);
        });
    }

    @Test
    public void testLeftOnResidualAndWhereApplyAtDifferentBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (boolean fullFat : new boolean[]{false, true}) {
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k AND l.v<r.v ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	null
                                3	13
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k WHERE l.v<r.v ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                3	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k AND r.v IN (11,31) ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	null
                                3	13
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k WHERE r.id=null ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.k=r.k AND false ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	null
                                2	null
                                3	null
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.v<r.v ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                1	13
                                2	13
                                3	13
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON false ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	null
                                2	null
                                3	null
                                4	null
                                """);
            }
        });
    }

    @Test
    public void testForwardLeftJoinsMatchOrderedSpelling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
            execute("CREATE TABLE r (k INT, v INT)");
            execute("INSERT INTO r VALUES (1, 10), (2, 25), (4, 40)");
            // A LEFT join whose ON clause reads a table the FROM clause names later runs after that table, so each query
            // returns the rows of the one that names the tables in that order.
            final String equi = """
                    SELECT t0.k k0, l1.k l1k, l2.k l2k, r1.k r1k, r2.k r2k
                    FROM t t0
                    LEFT JOIN t l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    LEFT JOIN t l2 ON l2.k = m2.k
                    JOIN t m2 ON m2.k = m1.k AND m2.v >= l1.v
                    RIGHT JOIN r r1 ON r1.k = m2.k
                    RIGHT JOIN r r2 ON r2.k = r1.k
                    ORDER BY 1, 2, 3, 4, 5
                    """;
            assertQuery(equi).noLeakCheck().returns("""
                    k0\tl1k\tl2k\tr1k\tr2k
                    null\tnull\tnull\t4\t4
                    1\t1\t1\t1\t1
                    2\t2\t2\t2\t2
                    """);
            assertSqlCursors("""
                    SELECT t0.k k0, l1.k l1k, l2.k l2k, r1.k r1k, r2.k r2k
                    FROM t t0
                    JOIN t m1 ON m1.k = t0.k
                    LEFT JOIN t l1 ON l1.k = m1.k
                    JOIN t m2 ON m2.k = m1.k AND m2.v >= l1.v
                    LEFT JOIN t l2 ON l2.k = m2.k
                    RIGHT JOIN r r1 ON r1.k = m2.k
                    RIGHT JOIN r r2 ON r2.k = r1.k
                    ORDER BY 1, 2, 3, 4, 5
                    """, equi);
            assertSqlCursors("""
                    SELECT t0.k k0, l.k lk, r1.k r1k, r2.k r2k, f.k fk, z.k zk
                    FROM t t0
                    CROSS JOIN t c
                    CROSS JOIN t m
                    LEFT JOIN r l ON l.k = m.k
                    RIGHT JOIN t r1 ON r1.k <= t0.k
                    RIGHT JOIN t r2 ON r2.k <= r1.k
                    FULL JOIN t f ON f.k <= r2.k
                    LEFT JOIN t z ON z.k = t0.k AND z.v = c.v
                    ORDER BY 1, 2, 3, 4, 5, 6
                    """, """
                    SELECT t0.k k0, l.k lk, r1.k r1k, r2.k r2k, f.k fk, z.k zk
                    FROM t t0
                    CROSS JOIN t c
                    LEFT JOIN r l ON l.k = m.k
                    CROSS JOIN t m
                    RIGHT JOIN t r1 ON r1.k <= t0.k
                    RIGHT JOIN t r2 ON r2.k <= r1.k
                    FULL JOIN t f ON f.k <= r2.k
                    LEFT JOIN t z ON z.k = t0.k AND z.v = c.v
                    ORDER BY 1, 2, 3, 4, 5, 6
                    """);
        });
    }

    @Test
    public void testForwardLeftJoinsNoOrderServesFailAtTheColumn() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 10; i++) {
                execute("CREATE TABLE g" + i + " (a" + i + " INT, b" + i + " INT)");
            }
            final String equiReadBack = """
                    SELECT g0.a0, g2.a2, g4.a4
                    FROM g0
                    LEFT JOIN g2 ON g2.a2 = g3.a3
                    JOIN g3 ON g3.a3 = g0.a0 AND g3.b3 >= g2.b2
                    RIGHT JOIN g4 ON g4.a4 <= g0.a0
                    RIGHT JOIN g6 ON g6.a6 <= g4.a4
                    """;
            assertExceptionNoLeakCheck(equiReadBack, equiReadBack.indexOf("g3.a3"), "join condition references a table joined later [column=g3.a3]");

            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 10), (3, 30)");
            // the RIGHT join that l1 reads keeps rows l1 never joins to
            final String acrossRightJoin = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN t l1 ON l1.k = r1.k
                    RIGHT JOIN u r1 ON r1.k = t0.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    """;
            assertExceptionNoLeakCheck(acrossRightJoin, acrossRightJoin.indexOf("r1.k"), "join condition references a table joined later [column=r1.k]");
            final String invalidInBranch = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    UNION ALL
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = no_such_col
                    RIGHT JOIN u r1 ON r1.k = t0.k
                    """;
            assertExceptionNoLeakCheck(invalidInBranch, invalidInBranch.indexOf("no_such_col"), "Invalid column: no_such_col");
            assertQuery("""
                    SELECT t0.k, l1.k lk, r1.k rk
                    FROM t t0
                    LEFT JOIN t l1 ON l1.v >= t0.v
                    RIGHT JOIN u r1 ON r1.k = t0.k
                    ORDER BY 1, 2, 3
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tlk\trk
                            null\tnull\t3
                            1\t1\t1
                            1\t2\t1
                            """);
        });
    }

    @Test
    public void testForwardLeftJoinsOfEachLevelAndBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 10), (3, 30)");
            final String level = """
                    FROM %s t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    JOIN t m1 ON m1.k = t0.k
                    RIGHT JOIN u r1 ON r1.k = m1.k
                    RIGHT JOIN u r2 ON r2.k = r1.k
                    """;
            final String union = "SELECT t0.k, r2.k rk " + level.formatted("t") + """
                    UNION ALL
                    SELECT t0.k, r2.k rk
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k = m1.k
                    CROSS JOIN t m1
                    RIGHT JOIN u r1 ON r1.k <= t0.k
                    RIGHT JOIN u r2 ON r2.k <= r1.k
                    ORDER BY 1, 2
                    """;
            final String unionRows = """
                    k\trk
                    null\t1
                    null\t3
                    null\t3
                    1\t1
                    1\t1
                    1\t1
                    2\t1
                    2\t1
                    """;
            assertQuery(union).noLeakCheck().returns(unionRows);
            final String nested = "WITH cte AS (SELECT t0.k, t0.v " + level.formatted("t") + ") SELECT t0.k sk, r2.k rk "
                    + level.replace("u l1", "cte l1").formatted("(SELECT t0.k, t0.v " + level.formatted("t") + ")") + " ORDER BY 1, 2";
            assertQuery(nested).noLeakCheck().returns("sk\trk\nnull\t3\n1\t1\n");
            // l1 and m1 each read the other, so no order of the joins serves both, in any branch or level, and the
            // compiler that reports it compiles the next query.
            final String cycle = """
                    SELECT t0.k
                    FROM t t0
                    LEFT JOIN u l1 ON l1.k < m1.k
                    JOIN t m1 ON m1.k = l1.v
                    FULL JOIN u r1 ON r1.k < t0.k
                    FULL JOIN u r2 ON r2.k < r1.k
                    """;
            final String valid = "SELECT t0.k " + level.formatted("t");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String sql : new String[]{
                        cycle,
                        valid + " UNION ALL " + cycle,
                        cycle + " UNION ALL " + valid,
                        "SELECT t0.k " + level.formatted("(" + cycle + ")")
                }) {
                    assertCompileFails(compiler, sql, sql.indexOf("m1.k", sql.indexOf("l1.k <")), "join condition references a table joined later [column=m1.k]");
                    assertQuery(union).withCompiler(compiler).noLeakCheck().returns(unionRows);
                }
            }
        });
    }

    @Test
    public void testInnerJoinKeyedToTwoCrossJoinedInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT)");
            execute("CREATE TABLE t1 (k INT)");
            execute("CREATE TABLE t2 (k INT, c INT)");
            execute("CREATE TABLE t3 (b INT)");
            execute("CREATE TABLE t4 (a INT, b INT, c INT)");
            execute("INSERT INTO t0 VALUES (1), (2)");
            execute("INSERT INTO t1 VALUES (1), (2)");
            execute("INSERT INTO t2 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO t3 VALUES (100), (200)");
            execute("INSERT INTO t4 VALUES (1, 100, 10), (2, 200, 20), (1, 200, 20)");
            // t4 connects the three inputs the CROSS joins leave apart
            assertQuery("""
                    SELECT t0.a, t1.k, t2.c, t3.b, t4.a a4, t4.b b4, t4.c c4
                    FROM t0
                    CROSS JOIN t1
                    JOIN t2 ON t2.k = t1.k
                    CROSS JOIN t3
                    JOIN t4 ON t4.a = t0.a AND t4.b = t3.b AND t4.c = t2.c
                    ORDER BY a4, b4, c4
                    """)
                    .noLeakCheck()
                    .returns("""
                            a\tk\tc\tb\ta4\tb4\tc4
                            1\t1\t10\t100\t1\t100\t10
                            1\t2\t20\t200\t1\t200\t20
                            2\t2\t20\t200\t2\t200\t20
                            """);
        });
    }

    @Test
    public void testLongChainErrorsKeepCompilerReusable() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables(80);
            execute("CREATE TABLE d0 (dup INT, dk0 INT)");
            execute("CREATE TABLE d1 (dup INT, dk1 INT)");
            execute("CREATE TABLE d2 (dk2 INT)");
            final String ambiguous = unqualifiedChain(70, "LEFT JOIN")
                    + " LEFT JOIN d0 ON dk0 = c69 LEFT JOIN d1 ON dk1 = dk0 LEFT JOIN d2 ON dk2 = dup";
            final String invalid = unqualifiedChain(75, "LEFT JOIN") + " LEFT JOIN t75 ON c75 = no_such_col";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0; i < 2; i++) {
                    assertCompileFails(compiler, ambiguous, ambiguous.lastIndexOf("dup"), "Ambiguous column [name=dup]");
                    compiler.compile(unqualifiedChain(80, "LEFT JOIN"), sqlExecutionContext).getRecordCursorFactory().close();
                    assertCompileFails(compiler, invalid, invalid.lastIndexOf("no_such_col"), "Invalid column: no_such_col");
                    compiler.compile(unqualifiedChain(80, "FULL JOIN"), sqlExecutionContext).getRecordCursorFactory().close();
                }
            }
        });
    }

    @Test
    public void testLongChainResolvesQuotedAndNonAsciiColumns() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables(75);
            for (int i = 0; i < 75; i++) {
                execute("INSERT INTO t" + i + " VALUES (1, 0)");
            }
            execute("CREATE TABLE u_a (ka INT, \"\u00c4\" INT, ab INT)");
            execute("INSERT INTO u_a VALUES (1, 7, 42)");
            execute("CREATE TABLE u_b (kb INT, vb INT)");
            execute("INSERT INTO u_b VALUES (1, 99)");
            execute("CREATE TABLE u_c (kc INT, \"\u00e4\" INT, ab INT)");
            execute("INSERT INTO u_c VALUES (1, -1, -2)");
            // sub_c, which joins later, has the names u_b's ON clause reads from sub_a in another letter case.
            assertQuery(unqualifiedChain(75, "LEFT JOIN").replace("count(*)", "u_b.vb")
                    + " LEFT JOIN (SELECT ka, \"\u00c4\", ab AS \"col space\", ab AS \"a.b\" FROM u_a) sub_a ON ka = c74"
                    + " LEFT JOIN u_b ON kb = ka AND \"\u00e4\" = 7 AND \"COL SPACE\" = 42 AND sub_a.\"a.b\" = 42"
                    + " LEFT JOIN (SELECT kc, \"\u00e4\", ab AS \"col space\" FROM u_c) sub_c ON kc = ka")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("vb\n99\n");
        });
    }

    @Test
    public void testLongChainsResolveUnqualifiedColumns() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables(160);
            for (int i = 0; i < 160; i++) {
                execute("INSERT INTO t" + i + " VALUES (1, " + (1000 - i) + ")");
            }
            // the first query opens the readers of the tables, which their pool then keeps
            printSql(unqualifiedChain(160, "JOIN"));
            for (String joinType : new String[]{"LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "JOIN"}) {
                assertCount(unqualifiedChain(160, joinType), 1);
            }
            // a second unqualified conjunct that every row passes
            final StringBuilder residual = new StringBuilder("SELECT count(*) FROM t0");
            for (int i = 1; i < 160; i++) {
                residual.append(" LEFT JOIN t").append(i).append(" ON c").append(i).append(" = c").append(i - 1)
                        .append(" AND p").append(i).append(" < p").append(i - 1);
            }
            assertCount(residual + " WHERE c159 = 1", 1);
            // each level and each UNION ALL branch resolves its own names
            final String chain = unqualifiedChain(80, "LEFT JOIN").replace("count(*)", "c0 k, c79 v");
            assertCount("SELECT count(*) FROM ((" + chain + ") UNION ALL (" + chain + "))", 2);
            execute("INSERT INTO t0 VALUES (2, 0)");
            assertCount("SELECT count(*) FROM (" + unqualifiedChain(100, "RIGHT JOIN").replace("count(*)", "c0, c99") + ") WHERE c0 > 0", 1);
        });
    }

    @Test
    public void testLongChainsOfMixedOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, k2 INT)");
            execute("INSERT INTO t VALUES (1, 2), (2, 2)");
            // Each chain has the same rows whatever its length: the first inputs decide them.
            for (int n : new int[]{2, 40}) {
                final StringBuilder doubleKeys = new StringBuilder("SELECT count(*) FROM t a0 RIGHT JOIN t r0 ON r0.k > a0.k");
                final StringBuilder crossThenFull = new StringBuilder("SELECT count(*) FROM t a0");
                for (int i = 1; i <= n; i++) {
                    doubleKeys.append(" RIGHT JOIN t r").append(i).append(" ON r").append(i).append(".k = r").append(i - 1).append(".k");
                }
                for (int i = 1; i <= n; i++) {
                    doubleKeys.append(" LEFT JOIN t l").append(i).append(" ON l").append(i).append(".k = r").append(n)
                            .append(".k AND l").append(i).append(".k = a0.k");
                }
                // r0 = 2 matches a0 = 1, r0 = 1 matches no row; no l matches both keys
                assertCount(doubleKeys.toString(), 2);

                for (int i = 1; i <= n; i++) {
                    crossThenFull.append(" CROSS JOIN (SELECT 1 k) c").append(i)
                            .append(" FULL JOIN (SELECT 1 k) f").append(i).append(" ON f").append(i).append(".k = c").append(i).append(".k");
                }
                assertCount(crossThenFull.toString(), 2);
            }
            // a FULL join that reads the input before it, a LEFT join without a key and a FULL join that reads the first one
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO a VALUES (1)");
            execute("INSERT INTO b VALUES (2)");
            execute("INSERT INTO c VALUES (1), (99)");
            assertCount("SELECT count(*) FROM a t0 FULL JOIN a t1 ON t1.k > t0.k LEFT JOIN b t2 ON true FULL JOIN c t3 ON t3.k = t0.k", 3);
            final String forward = "SELECT count(*) FROM a t0 JOIN a t1 ON t1.k = t4.k FULL JOIN b t2 ON t2.k > t1.k FULL JOIN c t3 ON t3.k = t0.k"
                    + " JOIN a t4 ON t4.k = t0.k";
            assertExceptionNoLeakCheck(forward, forward.indexOf("t4.k"), "join condition references a table joined later [column=t4.k]");
            // two LEFT joins keyed by both columns of a0, a RIGHT join and two CROSS joins
            final String tailed = "SELECT count(*) FROM t a0 LEFT JOIN t l1 ON l1.k = a0.k AND l1.k = a0.k2"
                    + " LEFT JOIN t l2 ON l2.k = a0.k AND l2.k = a0.k2";
            final String crossed = " CROSS JOIN t c1 CROSS JOIN t c2";
            for (String joinType : new String[]{"JOIN", "LEFT JOIN"}) {
                final String tail = " " + joinType + " t tail ON tail.k = a0.k";
                assertCount(tailed + tail + " RIGHT JOIN t r ON r.k > tail.k" + crossed, 8);
                final String beforeTail = tailed + " RIGHT JOIN t r ON r.k > tail.k" + crossed + tail;
                assertExceptionNoLeakCheck(beforeTail, beforeTail.indexOf("tail.k"), "join condition references a table joined later [column=tail.k]");
            }
            // Each FULL join keyed by two columns of a0 matches its second row and adds one unmatched row.
            execute("CREATE TABLE td (d INT, d1 INT, d2 INT)");
            execute("INSERT INTO td VALUES (1, 1, 2), (2, 2, 2)");
            final String fullJoins = " FULL JOIN td a2 ON a2.d = a0.d1 AND a2.d = a0.d2 FULL JOIN td a3 ON a3.d = a0.d1 AND a3.d = a0.d2";
            assertCount("SELECT count(*) FROM td a0 FULL JOIN td a1 ON a1.d = a0.d1 AND a1.d = a0.d2" + fullJoins, 5);
            assertCount("SELECT count(*) FROM td a0 LEFT JOIN td mov ON true" + fullJoins, 6);
            // The rows of the chain are those of its joins nested one by one.
            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                final String flat = "SELECT a0.k k0, a1.k k1, a2.k k2, a3.k k3, a4.k k4 FROM t a0 "
                        + joinType + " JOIN t a1 ON a1.k > a0.k " + joinType + " JOIN t a2 ON a2.k > a1.k "
                        + "JOIN t a3 ON a3.k = a2.k AND a3.k2 > 0 " + joinType + " JOIN t a4 ON a4.k = a3.k ORDER BY 1, 2, 3, 4, 5";
                final String nested = "SELECT p3.k0, p3.k1, p3.k2, p3.k3, a4.k k4 FROM ("
                        + "SELECT p2.k0, p2.k1, p2.k2, a3.k k3 FROM ("
                        + "SELECT p1.k0, p1.k1, a2.k k2 FROM ("
                        + "SELECT a0.k k0, a1.k k1 FROM t a0 " + joinType + " JOIN t a1 ON a1.k > a0.k) p1 "
                        + joinType + " JOIN t a2 ON a2.k > p1.k1) p2 "
                        + "JOIN t a3 ON a3.k = p2.k2 AND a3.k2 > 0) p3 "
                        + joinType + " JOIN t a4 ON a4.k = p3.k3 ORDER BY 1, 2, 3, 4, 5";
                assertSqlCursors(nested, flat);
            }
        });
    }

    @Test
    public void testLongChainsOfOuterJoinsCompileToTheirRows() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i <= 241; i++) {
                execute("CREATE TABLE q" + i + " (k INT, j INT)");
            }
            // CROSS joins before equi FULL joins
            assertChainCount(blockChain(80, 2, (sb, a) -> sb
                    .append(" CROSS JOIN q").append(a)
                    .append(" FULL JOIN q").append(a + 1).append(" ON q").append(a + 1).append(".k = q").append(a).append(".k")), 0);
            // CROSS joins before INNER and equi RIGHT joins
            assertChainCount(blockChain(60, 3, (sb, a) -> sb
                    .append(" CROSS JOIN q").append(a)
                    .append(" JOIN q").append(a + 1).append(" ON q").append(a + 1).append(".k = q").append(a).append(".k")
                    .append(" RIGHT JOIN q").append(a + 2).append(" ON q").append(a + 2).append(".k = q").append(a + 1).append(".k")), 0);
            // an INNER join keyed to a CROSS join behind non-equi FULL joins
            assertChainCount(blockChain(80, 3, (sb, a) -> sb
                    .append(" CROSS JOIN q").append(a)
                    .append(" JOIN q").append(a + 1).append(" ON q").append(a + 1).append(".k = q").append(a).append(".k")
                    .append(" FULL JOIN q").append(a + 2).append(" ON q").append(a + 2).append(".k > q").append(a + 1).append(".k")), 0);
            // an INNER join keyed to two tables behind non-equi RIGHT joins
            assertChainCount(blockChain(60, 4, (sb, a) -> sb
                    .append(" CROSS JOIN q").append(a)
                    .append(" JOIN q").append(a + 1).append(" ON q").append(a + 1).append(".k = q").append(a).append(".k")
                    .append(" JOIN q").append(a + 2).append(" ON q").append(a + 2).append(".k = q").append(a).append(".k AND q")
                    .append(a + 2).append(".j = q").append(a + 1).append(".j")
                    .append(" RIGHT JOIN q").append(a + 3).append(" ON q").append(a + 3).append(".k > q").append(a + 2).append(".k")), 0);
            // non-equi FULL joins, each followed by an INNER join
            final StringBuilder fullAndInner = new StringBuilder("SELECT count(*) FROM q0");
            for (int t = 1; t <= 80; t++) {
                fullAndInner.append(t % 2 == 1 ? " FULL JOIN q" : " JOIN q").append(t).append(" ON q").append(t)
                        .append(t % 2 == 1 ? ".k > q" : ".k = q").append(t - 1).append(".k");
            }
            assertChainCount(fullAndInner.toString(), 0);
            // non-equi FULL joins, a LEFT join without a key and FULL joins keyed to the first table
            final StringBuilder keylessLeft = new StringBuilder("SELECT count(*) FROM q0");
            for (int i = 1; i <= 40; i++) {
                keylessLeft.append(" FULL JOIN q").append(i).append(" ON q").append(i).append(".k > q").append(i - 1).append(".k");
            }
            keylessLeft.append(" LEFT JOIN q41 ON true");
            for (int i = 42; i < 82; i++) {
                keylessLeft.append(" FULL JOIN q").append(i).append(" ON q").append(i).append(".k = q0.k");
            }
            assertChainCount(keylessLeft.toString(), 0);
        });
    }

    @Test
    public void testLongChainsOfWideTablesCompileToTheirRows() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 160; i++) {
                final StringBuilder ddl = new StringBuilder("CREATE TABLE w").append(i).append(" (c").append(i).append(" INT");
                for (int c = 1; c < 10; c++) {
                    ddl.append(", p").append(i).append('_').append(c).append(" INT");
                }
                execute(ddl.append(')').toString());
                execute("INSERT INTO w" + i + " (c" + i + ") VALUES (1)");
            }
            for (int i = 0; i < 200; i++) {
                execute("CREATE TABLE dup_a" + i + " (k_a" + i + " INT, s" + i + " INT)");
                execute("CREATE TABLE dup_b" + i + " (k_b" + i + " INT, s" + i + " INT)");
            }
            final StringBuilder wideA = new StringBuilder("CREATE TABLE wide_a (k0 INT");
            final StringBuilder wideB = new StringBuilder("CREATE TABLE wide_b (k1 INT");
            for (int c = 1; c < 200; c++) {
                wideA.append(", a_col_").append(c).append(" INT");
                wideB.append(", b_col_").append(c).append(" INT");
            }
            execute(wideA.append(')').toString());
            execute(wideB.append(')').toString());
            execute("INSERT INTO wide_a (k0) VALUES (1), (2)");
            execute("INSERT INTO wide_b (k1) VALUES (2), (3)");

            final StringBuilder unqualified = new StringBuilder("SELECT count(*) FROM w0");
            final StringBuilder qualified = new StringBuilder("SELECT count(*) FROM w0");
            final StringBuilder sparse = new StringBuilder("SELECT count(*) FROM w0 LEFT JOIN w1 ON c1 = c0");
            for (int i = 1; i < 160; i++) {
                unqualified.append(" FULL JOIN w").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
            }
            for (int i = 1; i < 100; i++) {
                qualified.append(" FULL JOIN w").append(i).append(" ON w").append(i).append(".c").append(i)
                        .append(" = w").append(i - 1).append(".c").append(i - 1);
                if (i > 1) {
                    sparse.append(" LEFT JOIN w").append(i).append(" ON w").append(i).append(".c").append(i)
                            .append(" = w").append(i - 1).append(".c").append(i - 1);
                }
            }
            assertChainCount(unqualified.toString(), 1);
            assertChainCount(qualified.toString(), 1);
            assertChainCount(sparse.toString(), 1);
            assertChainCount("SELECT count(*) FROM wide_a LEFT JOIN wide_b ON k1 = k0", 2);
            assertChainCount("SELECT count(*) FROM wide_a FULL JOIN wide_b ON k1 = k0", 3);

            // each name s<i> belongs to two tables, and no ON clause reads it
            final StringBuilder shared = new StringBuilder("SELECT count(*) FROM dup_a0");
            for (int i = 1; i < 200; i++) {
                shared.append(" LEFT JOIN dup_a").append(i).append(" ON k_a").append(i).append(" = k_a").append(i - 1);
            }
            for (int i = 0; i < 200; i++) {
                shared.append(" LEFT JOIN dup_b").append(i).append(" ON k_b").append(i).append(" = k_a").append(i);
            }
            assertChainCount(shared.toString(), 0);
        });
    }

    @Test
    public void testMixedSourceConjunctsCompareTimestampLiteralsExactly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_join_ts_l(id INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_join_ts_r(id INT)");
            execute("INSERT INTO lp_join_ts_l VALUES (1,'2020-01-01T00:00:00.000000Z'),(2,'2020-01-01T12:00:00.000000Z')");
            execute("INSERT INTO lp_join_ts_r VALUES (1),(2)");
            final String predicate = "l.ts<'2020-01-01T00:00:00.000000001Z' AND r.id>0";
            final String[] queries = {
                    "SELECT l.id lid,r.id rid FROM lp_join_ts_l l JOIN lp_join_ts_r r ON l.id=r.id WHERE " + predicate,
                    "SELECT l.id lid,r.id rid FROM lp_join_ts_l l LEFT JOIN lp_join_ts_r r ON l.id=r.id WHERE " + predicate,
                    "SELECT l.id lid,r.id rid FROM lp_join_ts_l l JOIN lp_join_ts_r r ON l.id=r.id AND " + predicate
            };
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String sql : queries) {
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(factory, "lid\trid\n1\t1\n");
                    }
                }
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT l.id lid,r.id rid FROM lp_join_ts_l l LEFT JOIN lp_join_ts_r r ON l.id=r.id AND "
                                + predicate + " ORDER BY lid", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "lid\trid\n1\t1\n2\tnull\n");
                }
            }
        });
    }

    @Test
    public void testOnColumnOfEarlierInputAcrossCrossAndRightJoins() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables(70);
            for (int i = 0; i < 70; i++) {
                execute("INSERT INTO t" + i + " VALUES (1, 0)");
            }
            execute("CREATE TABLE s_early (k70 INT, w INT)");
            execute("INSERT INTO s_early VALUES (1, 10)");
            execute("CREATE TABLE s_use1 (k71 INT, val71 INT)");
            execute("INSERT INTO s_use1 VALUES (1, 100)");
            execute("CREATE TABLE s_cross (k72 INT)");
            execute("INSERT INTO s_cross VALUES (1), (2)");
            execute("CREATE TABLE s_mid (k73 INT, w INT)");
            execute("INSERT INTO s_mid VALUES (1, -5)");
            execute("CREATE TABLE s_right (k74 INT)");
            execute("INSERT INTO s_right VALUES (1), (99)");
            execute("CREATE TABLE s_late (k75 INT, w INT)");
            execute("INSERT INTO s_late VALUES (1, -9)");
            // w of s_use1's ON clause names s_early.w; s_mid and s_late, which have w too, join later
            assertQuery(unqualifiedChain(70, "LEFT JOIN").replace("count(*)", "s_right.k74, s_use1.val71")
                    + " LEFT JOIN s_early ON k70 = c69"
                    + " LEFT JOIN s_use1 ON k71 = k70 AND w > 0"
                    + " CROSS JOIN s_cross"
                    + " LEFT JOIN s_mid ON k73 = k70"
                    + " RIGHT JOIN s_right ON k74 = k70"
                    + " LEFT JOIN s_late ON k75 = k74"
                    + " ORDER BY s_right.k74, s_use1.val71")
                    .noLeakCheck()
                    .returns("""
                            k74\tval71
                            1\t100
                            1\t100
                            99\tnull
                            """);
        });
    }

    @Test
    public void testOnColumnSharedWithLaterInput() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables(70);
            for (int i = 0; i < 70; i++) {
                execute("INSERT INTO t" + i + " VALUES (1, 0), (2, 0)");
            }
            execute("CREATE TABLE b_curr (kb INT, w INT)");
            execute("INSERT INTO b_curr VALUES (1, 10), (1, -5)");
            execute("CREATE TABLE b_later (kl INT, w INT)");
            execute("INSERT INTO b_later VALUES (1, -9), (2, -9)");
            // An unqualified column of an ON clause names an input joined so far before one that joins later, in a join of
            // few inputs and in one whose names an index serves.
            for (int n : new int[]{1, 70}) {
                final String key = "c" + (n - 1);
                final String from = unqualifiedChain(n, "LEFT JOIN").replace("count(*)", key + ", b_curr.w curr_w, b_later.w later_w");
                final String later = " LEFT JOIN b_later ON kl = %s ORDER BY 1, 2";
                assertQuery(from + " LEFT JOIN b_curr ON kb = " + key + " AND w = 10" + later.formatted(key))
                        .noLeakCheck().returns(key + "\tcurr_w\tlater_w\n1\t10\t-9\n2\tnull\t-9\n");
                assertQuery(from + " LEFT JOIN b_curr ON kb = " + key + " AND w = -9" + later.formatted(key))
                        .noLeakCheck().returns(key + "\tcurr_w\tlater_w\n1\tnull\t-9\n2\tnull\t-9\n");
                assertQuery(from + " RIGHT JOIN b_curr ON kb = " + key + " AND w = 10" + later.formatted("kb"))
                        .noLeakCheck().returns(key + "\tcurr_w\tlater_w\nnull\t-5\t-9\n1\t10\t-9\n");
                assertQuery(from + " FULL JOIN b_curr ON kb = " + key + " AND w = 10" + later.formatted("kb"))
                        .noLeakCheck().returns(key + "\tcurr_w\tlater_w\nnull\t-5\t-9\n1\t10\t-9\n2\tnull\tnull\n");
                // two inputs joined so far have the column, with and without a third that joins later
                final String shared = unqualifiedChain(n, "LEFT JOIN") + " LEFT JOIN b_later ON kl = " + key;
                for (String joinType : new String[]{"LEFT", "RIGHT", "FULL"}) {
                    final String ambiguous = shared + " " + joinType + " JOIN b_curr ON kb = kl AND w = 10";
                    assertExceptionNoLeakCheck(ambiguous, ambiguous.indexOf("w = 10"), "Ambiguous column [name=w]");
                    assertExceptionNoLeakCheck(ambiguous + " LEFT JOIN b_curr z ON z.kb = kl", ambiguous.indexOf("w = 10"), "Ambiguous column [name=w]");
                }
                // only inputs that join later have the column
                final String forward = unqualifiedChain(n, "LEFT JOIN") + " LEFT JOIN t t_use ON t_use.k = " + key
                        + " AND w = 10 LEFT JOIN b_curr ON kb = " + key + " LEFT JOIN b_later ON kl = " + key;
                execute("CREATE TABLE IF NOT EXISTS t (k INT)");
                assertExceptionNoLeakCheck(forward, forward.indexOf("w = 10"), "Ambiguous column [name=w]");
            }
        });
    }

    @Test
    public void testOuterJoinChainsBehindRightAndFullJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT)");
            execute("INSERT INTO t VALUES (1), (null)");
            // a0 RIGHT JOIN a1..a10 on a0's key keep a0 = 1 and a0 = null; the WHERE keys the LEFT joins without one
            final StringBuilder impliedKeys = new StringBuilder("SELECT count(*) FROM t a0");
            for (int p = 1; p <= 10; p++) {
                impliedKeys.append(" RIGHT JOIN t a").append(p).append(" ON a").append(p).append(".k = a0.k");
            }
            for (int j = 1; j <= 10; j++) {
                impliedKeys.append(" LEFT JOIN t a").append(10 + j).append(" ON true");
            }
            impliedKeys.append(" WHERE ");
            for (int j = 1; j <= 10; j++) {
                impliedKeys.append(j > 1 ? " AND " : "").append('a').append(10 + j).append(".k = a0.k");
            }
            assertCount(impliedKeys.toString(), 2);

            execute("CREATE TABLE tx (k INT, x INT)");
            execute("INSERT INTO tx VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
            final String keyed = "SELECT count() FROM tx a0 RIGHT JOIN tx a1 ON a1.k > a0.k RIGHT JOIN tx a2 ON a2.k > a1.k"
                    + " JOIN tx a3 ON a3.k = a2.k AND a3.x > 0 JOIN tx a4 ON a4.k = a3.k AND a4.x > 0";
            assertCount(keyed, 15);
            assertCount("SELECT count() FROM ("
                    + "SELECT a2.k a2k FROM (SELECT a1.k a1k FROM tx a0 RIGHT JOIN tx a1 ON a1.k > a0.k) p0 "
                    + "RIGHT JOIN tx a2 ON a2.k > p0.a1k) p1 "
                    + "JOIN tx a3 ON a3.k = p1.a2k AND a3.x > 0 JOIN tx a4 ON a4.k = a3.k AND a4.x > 0", 15);
            final String keyless = "SELECT count() FROM tx a0 FULL JOIN tx a1 ON a1.k > a0.k FULL JOIN tx a2 ON a2.k > a1.k"
                    + " JOIN tx a3 ON a3.x > 0 JOIN tx a4 ON a4.x > 0";
            assertCount(keyless, 500);
            assertCount("SELECT count() FROM ("
                    + "SELECT a2.k a2k FROM (SELECT a1.k a1k FROM tx a0 FULL JOIN tx a1 ON a1.k > a0.k) p0 "
                    + "FULL JOIN tx a2 ON a2.k > p0.a1k) p1 "
                    + "JOIN tx a3 ON a3.x > 0 JOIN tx a4 ON a4.x > 0", 500);

            execute("CREATE TABLE ti (k INT, k2 INT)");
            execute("INSERT INTO ti VALUES (1, 2), (2, 2)");
            assertCount("SELECT count() FROM ti a0 RIGHT JOIN ti r1 ON r1.k = a0.k RIGHT JOIN ti r2 ON r2.k = r1.k"
                    + " LEFT JOIN ti l1 ON l1.k = r2.k AND l1.k = a0.k LEFT JOIN ti l2 ON l2.k = r2.k AND l2.k = a0.k", 2);
        });
    }

    @Test
    public void testProjectedDerivedSourcesPruningAndQuotedScopes() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRows("SELECT l.id lid,r.id rid FROM (SELECT id,k,v+1 value FROM lp_join_l WHERE id>0) l JOIN (SELECT id,k,v value FROM lp_join_r) r ON l.k=r.k WHERE l.value<r.value ORDER BY lid,rid", false, "lid\trid\n");
            assertRows("SELECT rid FROM (SELECT l.id lid,r.id rid FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k) q WHERE lid>1 ORDER BY rid", false,
                    """
                            rid
                            12
                            13
                            """);
            assertRows("SELECT l.* FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k ORDER BY id,v", false,
                    """
                            id	k	b	v	s	ts
                            1	1	1	10	a	1970-01-01T00:00:00.001000Z
                            1	1	1	10	a	1970-01-01T00:00:00.001000Z
                            2	2	1	20	b	1970-01-01T00:00:00.002000Z
                            3	null	2	30	\t
                            """);
            assertRows("SELECT l.*,r.* FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k ORDER BY 1,7", false,
                    """
                            id	k	b	v	s	ts	id1	k1	b1	v1	s1	ts1
                            1	1	1	10	a	1970-01-01T00:00:00.001000Z	10	1	1	11	a	1970-01-01T00:00:00.001000000Z
                            1	1	1	10	a	1970-01-01T00:00:00.001000Z	11	1	2	5	a	1970-01-01T00:00:00.001000001Z
                            2	2	1	20	b	1970-01-01T00:00:00.002000Z	12	2	1	5	b	1970-01-01T00:00:00.002000000Z
                            3	null	2	30			13	null	2	31	\t
                            """);
            assertRows("SELECT l.*,sum(r.v) total FROM (SELECT id,k,v FROM lp_join_l) l JOIN lp_join_r r ON l.k=r.k ORDER BY l.id", false,
                    """
                            id	k	v	total
                            1	1	10	16
                            2	2	20	5
                            3	null	30	31
                            """);
            assertRows("SELECT DISTINCT l.* FROM (SELECT id,k,v FROM lp_join_l) l JOIN lp_join_r r ON l.k=r.k ORDER BY id", false,
                    """
                            id	k	v
                            1	1	10
                            2	2	20
                            3	null	30
                            """);
            assertRows("SELECT leftalias.id lid,r.id rid FROM lp_join_l \"LeftAlias\" JOIN lp_join_r r ON leftalias.k=r.k ORDER BY lid,rid", false,
                    """
                            lid	rid
                            1	10
                            1	11
                            2	12
                            3	13
                            """);
        });
    }

    @Test
    public void testRuntimeTermsDoNotTypeAnIsolatedCompileTimeNull() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setBoolean(0, true);
            final String prefix = "SELECT l.id FROM lp_join_l l JOIN lp_join_r r ON l.k=r.k WHERE ";
            assertQuery(prefix + "null AND $1").noLeakCheck().fails(63, "boolean expression expected");
            assertQuery(prefix + "null AND abs(1)>0").noLeakCheck().fails(63, "boolean expression expected");
            assertRows(prefix + "null AND true AND $1 ORDER BY l.id", false, "id\n");
        });
    }

    @Test
    public void testSymbolStringAndMixedTimestampPrecisionKeys() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (boolean fullFat : new boolean[]{false, true}) {
                assertRows("SELECT l.id lid,r.id rid,l.s ls,r.s rs FROM lp_join_l l JOIN lp_join_r r ON l.s=r.s ORDER BY lid,rid", fullFat,
                        """
                                lid	rid	ls	rs
                                1	10	a	a
                                1	11	a	a
                                2	12	b	b
                                3	13	\t
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_l l LEFT JOIN lp_join_r r ON l.s=r.s AND l.v<r.v ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	null
                                3	13
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid,l.ts lts,r.ts rts FROM lp_join_l l JOIN lp_join_r r ON l.ts=r.ts ORDER BY lid,rid", fullFat,
                        """
                                lid	rid	lts	rts
                                1	10	1970-01-01T00:00:00.001000Z	1970-01-01T00:00:00.001000000Z
                                2	12	1970-01-01T00:00:00.002000Z	1970-01-01T00:00:00.002000000Z
                                3	13	\t
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_join_r r JOIN lp_join_l l ON r.ts=l.ts ORDER BY lid,rid", fullFat,
                        """
                                lid	rid
                                1	10
                                2	12
                                3	13
                                """);
            }
        });
    }

    @Test
    public void testTemporalLeadingInputStreamsDisconnectedComponent() throws Exception {
        assertAnchoredLeadingInputStreamsDisconnectedComponent("m ASOF JOIN q");
    }

    @Test
    public void testTimeSeriesJoinAfterLongKeyedChain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (sym SYMBOL, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (id INT)");
            for (int i = 0; i <= 200; i++) {
                execute("CREATE TABLE c" + i + " (id INT, p INT, sym SYMBOL)");
            }
            for (int j = 1; j <= 100; j++) {
                execute("CREATE TABLE z" + j + " (id INT)");
            }
            assertChainCount(timeSeriesJoinAfterChain(200, 0), 0);
            assertChainCount(timeSeriesJoinAfterChain(100, 100), 0);
        });
    }

    private static String blockChain(int blocks, int blockSize, BlockAppender appender) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM q0");
        for (int b = 0; b < blocks; b++) {
            appender.append(sb, b * blockSize + 1);
        }
        return sb.toString();
    }

    private static String timeSeriesJoinAfterChain(int chainLength, int deferredKeyCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM trades t CROSS JOIN c0");
        for (int i = 1; i <= chainLength; i++) {
            sb.append(" JOIN c").append(i).append(" ON c").append(i).append(".p = c").append(i - 1).append(".id");
        }
        sb.append(" AND c").append(chainLength).append(".sym = t.sym ASOF JOIN quotes q ON (q.sym = t.sym)");
        if (deferredKeyCount > 0) {
            sb.append(" RIGHT JOIN r ON r.id = c0.id");
            for (int j = 1; j <= deferredKeyCount; j++) {
                final int i = 1 + (j - 1) % chainLength;
                sb.append(" JOIN z").append(j).append(" ON z").append(j).append(".id = r.id AND c").append(i)
                        .append(".sym = c").append(i - 1).append(".sym");
            }
        }
        return sb.toString();
    }

    private static String unqualifiedChain(int inputCount, String joinType) {
        final StringBuilder sql = new StringBuilder("SELECT count(*) FROM t0");
        for (int i = 1; i < inputCount; i++) {
            sql.append(' ').append(joinType).append(" t").append(i).append(" ON c").append(i).append(" = c").append(i - 1);
        }
        return sql.toString();
    }

    private void assertAnchoredLeadingInputStreamsDisconnectedComponent(String leadingJoin) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE q AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE b (k INT, v LONG)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO b VALUES (1,10), (null,20), (2,30)");
            execute("INSERT INTO c VALUES (1), (null)");
            final String join = leadingJoin + " CROSS JOIN b JOIN c ON b.k=c.k";
            final String countSql = "SELECT count(),sum(b.v) FROM " + join;
            final String twapSql = "SELECT twap(m.id,m.ts),sum(b.v) FROM " + join;
            final String timestampSql = "SELECT * FROM (SELECT m.ts,b.v FROM " + join + ") TIMESTAMP(ts)";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    assertQuery("SELECT twap(m.id,m.ts),sum(b.v) FROM m CROSS JOIN b JOIN c ON b.k=c.k")
                            .withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("└─Cross Join", "└─Build", "└─Hash Join")
                            .assertsPlanContaining("Materialize");
                    assertQuery(countSql).withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("Hash Join", "Cross Join")
                            .assertsPlanNotContaining("Materialize");
                    assertQuery(countSql).withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize()
                            .returns("count\tsum\n6\t90\n");
                    assertQuery(twapSql).withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("Hash Join", "Cross Join")
                            .assertsPlanNotContaining("Materialize");
                    assertQuery(twapSql).withCompiler(compiler).noLeakCheck().noRandomAccess().expectSize()
                            .returns("twap\tsum\n1.5\t90\n");
                    assertQuery(timestampSql).withCompiler(compiler).noLeakCheck()
                            .withBatchPlanContaining("Hash Join", "Cross Join")
                            .assertsPlanNotContaining("Materialize");
                    try (RecordCursorFactory factory = compiler.compile(timestampSql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(0, factory.getMetadata().getTimestampIndex());
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().sizeMayVary()
                                .returns("""
                                        ts\tv
                                        1970-01-01T00:00:01.000000Z\t10
                                        1970-01-01T00:00:01.000000Z\t20
                                        1970-01-01T00:00:02.000000Z\t10
                                        1970-01-01T00:00:02.000000Z\t20
                                        1970-01-01T00:00:03.000000Z\t10
                                        1970-01-01T00:00:03.000000Z\t20
                                        """);
                    }
                }
            }
        });
    }

    private void assertCompileFails(SqlCompilerImpl compiler, String sql, int position, String message) {
        try {
            Misc.free(compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory());
            Assert.fail("compiled: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(message, e.getFlyweightMessage());
            Assert.assertEquals(position, e.getPosition());
        }
    }

    // a cursor over a join of 100 or more tables keeps more than the usual 64 KiB after close, one small block per join
    private void assertChainCount(String sql, long count) throws Exception {
        assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().noMemoryUsageCheck().returns("count\n" + count + "\n");
    }

    private void assertCount(String sql, long count) throws Exception {
        assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("count\n" + count + "\n");
    }

    private void assertFailure(SqlCompilerImpl compiler, String sql, String message) throws Exception {
        try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.fail(sql);
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    private void assertKeylessLeftJoin(String outerJoin, boolean isFullFat, String planFragment, String[] batchPlanFragments, String expected) throws Exception {
        assertQuery("SELECT a.k, a.x, c.id, c.s, d.k dk, d.v FROM lp_kl_a a JOIN lp_kl_b b ON a.k = b.k LEFT JOIN lp_kl_c c ON a.x >= c.y "
                + outerJoin + " ORDER BY k, x, id, dk, v")
                .noLeakCheck()
                .fullFatJoins(isFullFat)
                .withPlanContaining(planFragment.indent(8))
                .withBatchPlanContaining(batchPlanFragments)
                .returns(expected);
    }

    private void assertRows(String sql, boolean isFullFat, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertRowsOnly(factory, expected);
            }
        }
    }

    private void createChainTables(int tableCount) throws Exception {
        for (int i = 0; i < tableCount; i++) {
            execute("CREATE TABLE t" + i + " (c" + i + " INT, p" + i + " INT)");
        }
    }

    private void createInnerOnTables() throws Exception {
        execute("CREATE TABLE pa (w LONG)");
        execute("INSERT INTO pa VALUES (1), (2), (3), (4), (5), (null)");
        execute("CREATE TABLE pb (x LONG, k LONG)");
        execute("INSERT INTO pb VALUES (0, 2), (2, 1), (3, null), (4, 3)");
        execute("CREATE TABLE pc (k LONG)");
        execute("INSERT INTO pc VALUES (1), (2), (3), (null), (5)");
        execute("CREATE TABLE pd (v LONG)");
        execute("INSERT INTO pd VALUES (1), (2), (7)");
        execute("CREATE TABLE ta (ts TIMESTAMP, w LONG) TIMESTAMP(ts)");
        execute("INSERT INTO ta VALUES ('2024-01-01T00:00:01Z', 1), ('2024-01-01T00:00:03Z', 3), ('2024-01-01T00:00:05Z', 2)");
        execute("CREATE TABLE tb (ts TIMESTAMP, k LONG) TIMESTAMP(ts)");
        execute("INSERT INTO tb VALUES ('2024-01-01T00:00:00Z', 1), ('2024-01-01T00:00:02Z', 3), ('2024-01-01T00:00:04Z', null)");
    }

    private void createLeftJoinAnchorTables() throws Exception {
        execute("CREATE TABLE lp_anchor_a AS (SELECT x id FROM long_sequence(3))");
        execute("CREATE TABLE lp_anchor_b (id LONG, w LONG)");
        execute("INSERT INTO lp_anchor_b VALUES (1, 100), (1, 101), (3, 300), (4, 400)");
        execute("CREATE TABLE lp_anchor_c AS (SELECT x * 10 k FROM long_sequence(2))");
        execute("CREATE TABLE lp_anchor_t (ts TIMESTAMP, id LONG) TIMESTAMP(ts)");
        execute("INSERT INTO lp_anchor_t VALUES ('2024-01-01T00:00:01Z', 1), ('2024-01-01T00:00:03Z', 3)");
        execute("CREATE TABLE lp_anchor_q (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
        execute("INSERT INTO lp_anchor_q VALUES ('2024-01-01T00:00:00Z', 7), ('2024-01-01T00:00:02Z', 8)");
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_join_l(id INT,k INT,b INT,v INT,s SYMBOL,ts TIMESTAMP)");
        execute("CREATE TABLE lp_join_r(id INT,k INT,b INT,v INT,s STRING,ts TIMESTAMP_NS)");
        execute("""
                INSERT INTO lp_join_l VALUES
                (1,1,1,10,'a','1970-01-01T00:00:00.001000Z'),
                (2,2,1,20,'b','1970-01-01T00:00:00.002000Z'),
                (3,null,2,30,null,null),
                (4,4,2,40,'d','1970-01-01T00:00:00.004000Z')
                """);
        execute("""
                INSERT INTO lp_join_r VALUES
                (10,1,1,11,'a','1970-01-01T00:00:00.001000000Z'),
                (11,1,2,5,'a','1970-01-01T00:00:00.001000001Z'),
                (12,2,1,5,'b','1970-01-01T00:00:00.002000000Z'),
                (13,null,2,31,null,null)
                """);
    }

    private void createTablesForKeylessLeftJoin() throws Exception {
        execute("CREATE TABLE lp_kl_a (k INT, x INT)");
        execute("INSERT INTO lp_kl_a VALUES (1, 10), (2, 20), (3, 30), (null, null), (2, 5)");
        execute("CREATE TABLE lp_kl_b (k INT)");
        execute("INSERT INTO lp_kl_b VALUES (1), (2), (3)");
        execute("CREATE TABLE lp_kl_c (id INT, y INT, s SYMBOL)");
        execute("INSERT INTO lp_kl_c VALUES (1, 5, 'p'), (2, 15, 'q'), (3, null, 'r')");
        execute("CREATE TABLE lp_kl_d (k INT, v INT)");
        execute("INSERT INTO lp_kl_d VALUES (2, 1), (5, 2), (null, 3), (2, 0)");
        execute("CREATE TABLE lp_kl_e (id INT, y INT, s SYMBOL)");
    }

    @FunctionalInterface
    private interface BlockAppender {
        void append(StringBuilder sb, int firstTableIndex);
    }

    private static class FailingOpenFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory base;
        private boolean isFailing = true;

        FailingOpenFactory(RecordCursorFactory base) {
            super(base.getMetadata());
            this.base = base;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (isFailing) {
                throw CairoException.nonCritical().put("outer join failed to open");
            }
            return base.getCursor(executionContext);
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return base.recordCursorSupportsRandomAccess();
        }

        @Override
        public void toPlan(PlanSink sink) {
            base.toPlan(sink);
        }

        @Override
        protected void _close() {
            base.close();
        }
    }
}
