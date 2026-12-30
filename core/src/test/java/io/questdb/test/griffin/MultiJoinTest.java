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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.jit.JitUtil;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Random;

public class MultiJoinTest extends AbstractCairoTest {
    @Test
    public void testCommaGroupOnClauseReadingEarlierInputBindsLikeCrossJoin() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            final String rightJoinPlan = """
                    SelectedRecord
                        Outer Cross Join
                            Hash Right Outer Join Light
                              condition: c.x=a.x
                                Filter filter: exists(b)
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: c
                            PageFrame
                                Row forward scan
                                Frame forward scan on: b
                    """;
            final String rightJoinBatchPlan = """
                    ----------------------------------------------
                    | Id | Operation           | Table | Workers |
                    ----------------------------------------------
                    |  0 | Projection          |       |       1 |
                    |  1 | └─Outer Cross Join  |       |       1 |
                    |* 2 |   ├─Hash Right Join |       |       1 |
                    |  3 |   │ ├─Table Scan    | a     |       1 |
                    |  4 |   │ └─Hash Build    |       |       1 |
                    |  5 |   │   └─Table Scan  | c     |       1 |
                    |  6 |   └─Build           |       |       1 |
                    |  7 |     └─Table Scan    | b     |       1 |
                    ----------------------------------------------
                    
                      0 - columns: [a.x, b.x AS x1, c.x AS x2]
                      2 - condition: a.x = c.x
                    """;
            final String rightJoinRows = """
                    x	x1	x2
                    1	1	1
                    1	3	1
                    2	1	2
                    2	3	2
                    null	null	4
                    """;
            assertQuery("SELECT * FROM a, b RIGHT JOIN c ON c.x = a.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan(rightJoinPlan)
                    .withBatchPlan(rightJoinBatchPlan)
                    .returns(rightJoinRows);
            assertQuery("SELECT * FROM a CROSS JOIN b RIGHT JOIN c ON c.x = a.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan(rightJoinPlan)
                    .withBatchPlan(rightJoinBatchPlan)
                    .returns(rightJoinRows);
            assertQuery("SELECT a.x ax, b.x bx, c.x cx FROM a, b FULL JOIN c ON c.x = a.x + 1 ORDER BY cx, ax, bx")
                    .noLeakCheck()
                    .withPlanContaining("""
                                    Outer Cross Join
                                        Nested Loop Full Join
                                          filter: c.x=a.x+1
                                            Filter filter: exists(b)
                            """)
                    .withBatchPlanContaining("Outer Cross Join", "Hash Full Join", "condition: a.x + 1 = c.x", "columns: [a.x, a.x + 1 AS key]")
                    .returns("""
                            ax	bx	cx
                            2	1	null
                            2	3	null
                            null	null	1
                            1	1	2
                            1	3	2
                            null	null	4
                            """);
            assertQuery("SELECT px, b.x bx, c.x cx FROM p, b RIGHT JOIN c ON c.x = px ORDER BY cx, px, bx")
                    .noLeakCheck()
                    .withPlanContaining("""
                                    Outer Cross Join
                                        Hash Right Outer Join Light
                                          condition: c.x=px
                                            Filter filter: exists(b)
                            """)
                    .withBatchPlanContaining("Outer Cross Join", "Hash Right Join", "condition: p.px = c.x")
                    .returns("""
                            px	bx	cx
                            1	1	1
                            1	3	1
                            2	1	2
                            2	3	2
                            null	null	4
                            """);
            assertQuery("SELECT a.x ax, b.x bx, c.x cx, d.x dx FROM a, b, c RIGHT JOIN d ON d.x = a.x ORDER BY dx, ax, bx, cx")
                    .noLeakCheck()
                    .returns("""
                            ax	bx	cx	dx
                            2	1	1	2
                            2	1	2	2
                            2	1	4	2
                            2	3	1	2
                            2	3	2	2
                            2	3	4	2
                            null	null	null	5
                            """);
            assertQuery("SELECT a.x ax, b.x bx, c.x cx, d.x dx, q.px qx FROM a, b RIGHT JOIN c ON c.x = b.x, d FULL JOIN q ON q.px = c.x "
                    + "ORDER BY ax, bx, cx, dx, qx")
                    .noLeakCheck()
                    .withPlanContaining("""
                                    Outer Cross Join
                                        Hash Full Outer Join Light
                                          condition: q.px=c.x
                                            Filter filter: exists(d)
                                                Cross Join
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                    Materialize
                                                        Hash Right Outer Join Light
                                                          condition: c.x=b.x
                            """)
                    .withBatchPlanContaining("Outer Cross Join", "Hash Full Join", "Cross Join", "Hash Right Join", "condition: c.x = q.px", "condition: b.x = c.x")
                    .returns("""
                            ax	bx	cx	dx	qx
                            null	null	null	null	5
                            1	null	2	2	null
                            1	null	2	5	null
                            1	null	4	2	null
                            1	null	4	5	null
                            1	1	1	2	1
                            1	1	1	5	1
                            2	null	2	2	null
                            2	null	2	5	null
                            2	null	4	2	null
                            2	null	4	5	null
                            2	1	1	2	1
                            2	1	1	5	1
                            """);
            assertQuery("SELECT a.x ax, l.y, c.x cx FROM a, b CROSS JOIN LATERAL (SELECT b.x * 10 y FROM long_sequence(1)) l "
                    + "RIGHT JOIN c ON c.x = a.x ORDER BY cx, ax, y")
                    .noLeakCheck()
                    .returns("""
                            ax	y	cx
                            1	10	1
                            1	30	1
                            2	10	2
                            2	30	2
                            null	null	4
                            """);
            execute("CREATE TABLE ta (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE tb (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE tc (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO ta VALUES (1, '2024-01-01T00:00:01'), (2, '2024-01-01T00:00:03')");
            execute("INSERT INTO tb VALUES (1, '2024-01-01T00:00:02'), (2, '2024-01-01T00:00:04')");
            execute("INSERT INTO tc VALUES (1, '2024-01-01T00:00:02'), (2, '2024-01-01T00:00:03')");
            execute("CREATE TABLE splice_prefix AS (SELECT ta.k, ta.ts, tb.k kb, tb.ts tsb FROM ta CROSS JOIN tb) TIMESTAMP(ts)");
            final String oracle = "SELECT p.k, p.ts, p.kb, p.tsb, tc.k kc, tc.ts tsc FROM splice_prefix p SPLICE JOIN tc ON tc.k = p.k";
            assertSqlCursors(oracle, "SELECT ta.k, ta.ts, tb.k kb, tb.ts tsb, tc.k kc, tc.ts tsc FROM ta, tb SPLICE JOIN tc ON tc.k = ta.k");
            assertSqlCursors(oracle, "SELECT ta.k, ta.ts, tb.k kb, tb.ts tsb, tc.k kc, tc.ts tsc FROM ta CROSS JOIN tb SPLICE JOIN tc ON tc.k = ta.k");
        });
    }

    @Test
    public void testCommaGroupNestedJoinCachesOnlyStableSlave() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            // the cross join rewinds the nested join for each row of a, and caches it when it yields the same rows
            // on every rewind, whether the GROUP BY under it runs in parallel or not
            final boolean wasParallel = sqlExecutionContext.isParallelGroupByEnabled();
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                    assertQuery("SELECT * FROM a, (SELECT x, count() n FROM b GROUP BY x) b FULL JOIN c ON c.x = b.x ORDER BY 1, 4")
                            .noLeakCheck()
                            .withPlanContaining("Materialize\n")
                            .withBatchPlanContaining("Cross Join", "Build", "Hash Full Join", "Group By")
                            .returns("""
                                    x\tx1\tn\tx2
                                    1\t3\t1\tnull
                                    1\t1\t1\t1
                                    1\tnull\tnull\t2
                                    1\tnull\tnull\t4
                                    2\t3\t1\tnull
                                    2\t1\t1\t1
                                    2\tnull\tnull\t2
                                    2\tnull\tnull\t4
                                    """);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(wasParallel);
            }
            // an INNER or LEFT nested join may lead, so the join reads it once and rewinds a instead
            assertQuery("SELECT * FROM a, b JOIN c ON c.x = b.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Materialize")
                    .withPlanContaining("""
                                Cross Join
                                    Hash Join Light
                            """)
                    .withBatchPlanContaining("Cross Join", "Hash Join", "condition: b.x = c.x")
                    .returns("""
                            x\tx1\tx2
                            1\t1\t1
                            2\t1\t1
                            """);
            assertQuery("SELECT * FROM a, b LEFT JOIN c ON c.x = b.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Materialize")
                    .withPlanContaining("""
                                Cross Join
                                    Hash Left Outer Join Light
                            """)
                    .withBatchPlanContaining("Cross Join", "Hash Left Join", "condition: b.x = c.x")
                    .returns("""
                            x\tx1\tx2
                            1\t1\t1
                            2\t1\t1
                            1\t3\tnull
                            2\t3\tnull
                            """);
            // behind a first input that must stay first, the cross join rewinds the INNER nested join, and caches it
            assertQuery("SELECT * FROM (SELECT x FROM a WHERE rnd_int(0, 1, 0) >= 0) a, b JOIN c ON c.x = b.x ORDER BY 1")
                    .noLeakCheck()
                    .withPlanContaining("""
                                        Materialize
                                            Hash Join Light
                            """)
                    .withBatchPlanContaining("Cross Join", "Filter", "filter: rnd_int(0, 1, 0) >= 0", "Build", "Hash Join")
                    .returns("""
                            x\tx1\tx2
                            1\t1\t1
                            2\t1\t1
                            """);
            // a LEFT join stays in the nested join when a FULL join follows it
            assertQuery("SELECT * FROM a, b LEFT JOIN c ON c.x = b.x FULL JOIN d ON d.x = b.x ORDER BY 1, 2, 4")
                    .noLeakCheck()
                    .withPlanContaining("""
                                        Materialize
                                            Hash Full Outer Join Light
                                              condition: d.x=b.x
                                                Hash Left Outer Join Light
                            """)
                    .withBatchPlanContaining("Cross Join", "Build", "Hash Full Join", "Hash Left Join", "condition: b.x = d.x", "condition: b.x = c.x")
                    .returns("""
                            x\tx1\tx2\tx3
                            1\tnull\tnull\t2
                            1\tnull\tnull\t5
                            1\t1\t1\tnull
                            1\t3\tnull\tnull
                            2\tnull\tnull\t2
                            2\tnull\tnull\t5
                            2\t1\t1\tnull
                            2\t3\tnull\tnull
                            """);
            // the gate of the RIGHT join's master and the outer cross join that publishes it both sit in the cache,
            // which builds them once from inputs that yield the same rows on every evaluation
            final String gated = """
                    px\tx\tx1\tx2
                    1\t1\t1\t1
                    1\t1\t2\t1
                    1\tnull\tnull\t2
                    1\tnull\tnull\t4
                    2\t1\t1\t1
                    2\t1\t2\t1
                    2\tnull\tnull\t2
                    2\tnull\tnull\t4
                    """;
            assertQuery("SELECT * FROM p, b CROSS JOIN a RIGHT JOIN c ON c.x = b.x ORDER BY 1, 4, 3")
                    .noLeakCheck()
                    .withPlanContaining("Materialize\n", "Outer Cross Join\n")
                    .withBatchPlanContaining("Cross Join", "Build", "Outer Cross Join", "Hash Right Join")
                    .returns(gated);
            assertQuery("SELECT * FROM p, b CROSS JOIN (SELECT x FROM a WHERE rnd_int(0, 1, 0) >= 0) a RIGHT JOIN c ON c.x = b.x ORDER BY 1, 4, 3")
                    .noLeakCheck()
                    .withPlanNotContaining("Materialize")
                    .withBatchPlanContaining("Hash Right Join", "Cross Join", "filter: rnd_int(0, 1, 0) >= 0")
                    .withBatchPlanNotContaining("Outer Cross Join")
                    .returns(gated);
            // a non-deterministic ON condition or input may yield other rows on another rewind
            final String full = """
                    x\tx1\tx2
                    1\t3\tnull
                    1\t1\t1
                    1\tnull\t2
                    1\tnull\t4
                    2\t3\tnull
                    2\t1\t1
                    2\tnull\t2
                    2\tnull\t4
                    """;
            assertQuery("SELECT * FROM a, b FULL JOIN c ON c.x = b.x AND rnd_int(0, 1, 0) >= 0 ORDER BY 1, 3, 2")
                    .noLeakCheck()
                    .withPlanNotContaining("Materialize")
                    .withBatchPlanContaining("Cross Join", "Hash Full Join", "filter: rnd_int(0, 1, 0) >= 0")
                    .returns(full);
            assertQuery("SELECT * FROM a, (SELECT x FROM b WHERE rnd_int(0, 1, 0) >= 0) b FULL JOIN c ON c.x = b.x ORDER BY 1, 3, 2")
                    .noLeakCheck()
                    .withPlanNotContaining("Materialize")
                    .withBatchPlanContaining("Cross Join", "Hash Full Join", "filter: rnd_int(0, 1, 0) >= 0")
                    .returns(full);
            // the nested join builds the domain of its LATERAL join from a itself, so it yields the same rows on every
            // rewind; c holds two values above 1 and one above 2
            assertQuery("SELECT p.px, s.x, s.n, d.x FROM p, (SELECT a.x, l.n FROM a CROSS JOIN LATERAL"
                    + " (SELECT count() n FROM c WHERE c.x > a.x) l) s FULL JOIN d ON d.x = s.x ORDER BY 1, 4, 2")
                    .noLeakCheck()
                    .withPlanContaining("Materialize\n")
                    .withBatchPlanContaining("Cross Join", "Build", "Hash Full Join", "Hash Left Join", "Group By")
                    .returns("""
                            px\tx\tn\tx1
                            1\t1\t2\tnull
                            1\t2\t1\t2
                            1\tnull\tnull\t5
                            2\t1\t2\tnull
                            2\t2\t1\t2
                            2\tnull\tnull\t5
                            """);
            // the nested join reads the domain of the outer p, which only the cursor of p itself can yield, since the
            // filter over p may pass other rows on another evaluation
            assertQuery("SELECT p.px, l.* FROM (SELECT px FROM p WHERE rnd_int(0, 1, 0) >= 0) p CROSS JOIN LATERAL"
                    + " (SELECT a.x ax, b.x bx, c.x cx FROM a, (SELECT x FROM b WHERE x >= p.px) b RIGHT JOIN c ON c.x = b.x) l"
                    + " ORDER BY 1, 2, 4")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("""
                                                Cross Join
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                    Hash Right Outer Join
                            """, "source: p\n")
                    .withBatchPlanContaining("Shared Result #1", "Shared Read #1", "Hash Right Join", "filter: rnd_int(0, 1, 0) >= 0")
                    .returns("""
                            px\tax\tbx\tcx
                            1\t1\t1\t1
                            1\t1\tnull\t2
                            1\t1\tnull\t4
                            1\t2\t1\t1
                            1\t2\tnull\t2
                            1\t2\tnull\t4
                            2\t1\tnull\t1
                            2\t1\tnull\t2
                            2\t1\tnull\t4
                            2\t2\tnull\t1
                            2\t2\tnull\t2
                            2\t2\tnull\t4
                            """);
            // the LATERAL join and its domain share the cursor of m, which no cache may replay
            assertQuery("SELECT p.px, s.x, s.k, s.n, d.x FROM p, (SELECT m.x, m.k, l.n FROM (SELECT x, count() k FROM a GROUP BY x) m"
                    + " CROSS JOIN LATERAL (SELECT count() n FROM c WHERE c.x > m.x AND m.k > 0) l) s FULL JOIN d ON d.x = s.x"
                    + " ORDER BY 1, 5, 2")
                    .noLeakCheck()
                    .withPlanContaining("(Shared)\n")
                    .withPlanNotContaining("Materialize")
                    .withBatchPlanContaining("Shared Result #1", "Shared Read #1", "Hash Full Join", "Hash Left Join")
                    .returns("""
                            px\tx\tk\tn\tx1
                            1\t1\t1\t2\tnull
                            1\t2\t1\t1\t2
                            1\tnull\tnull\tnull\t5
                            2\t1\t1\t2\tnull
                            2\t2\t1\t1\t2
                            2\tnull\tnull\tnull\t5
                            """);
        });
    }

    @Test
    public void testCommaGroupOnClauseReadingOwnInputsBindsNested() throws Exception {
        assertMemoryLeak(() -> {
            createCommaGroupTables();
            assertQuery("SELECT * FROM a, b RIGHT JOIN c ON c.x = b.x WHERE a.x = c.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Hash Join
                                  condition: c.x=a.x
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Hash
                                        Hash Right Outer Join Light
                                          condition: c.x=b.x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Projection            |       |       1 |
                            |* 1 | └─Hash Join           |       |       1 |
                            |  2 |   ├─Table Scan        | a     |       1 |
                            |  3 |   └─Hash Build        |       |       1 |
                            |* 4 |     └─Hash Right Join |       |       1 |
                            |  5 |       ├─Table Scan    | b     |       1 |
                            |  6 |       └─Hash Build    |       |       1 |
                            |  7 |         └─Table Scan  | c     |       1 |
                            ------------------------------------------------
                            
                              0 - columns: [a.x, b.x AS x1, c.x AS x2]
                              1 - condition: a.x = c.x
                              4 - condition: b.x = c.x
                            """)
                    .returns("""
                            x	x1	x2
                            1	1	1
                            2	null	2
                            """);
            assertQuery("SELECT * FROM a, b FULL JOIN c ON c.x = b.x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("""
                                Cross Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                                    Materialize
                                        Hash Full Outer Join Light
                            """)
                    .withBatchPlanContaining("Cross Join", "Build", "Hash Full Join", "condition: b.x = c.x")
                    .returns("""
                            x	x1	x2
                            1	1	1
                            1	null	2
                            1	null	4
                            1	3	null
                            2	1	1
                            2	null	2
                            2	null	4
                            2	3	null
                            """);
            assertQuery("SELECT p.px ppx, b.x bx, q.px qpx FROM p, b RIGHT JOIN q ON q.px = px ORDER BY ppx, bx, qpx")
                    .noLeakCheck()
                    .withPlanContaining("""
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: p
                                        Materialize
                                            Nested Loop Right Join
                                              filter: q.px=q.px
                            """)
                    .withBatchPlanContaining("Cross Join", "Build", "Nested Loop Right Join", "filter: q.px = q.px")
                    .returns("""
                            ppx	bx	qpx
                            1	1	1
                            1	1	5
                            1	3	1
                            1	3	5
                            2	1	1
                            2	1	5
                            2	3	1
                            2	3	5
                            """);
            assertQuery("SELECT * FROM a, b RIGHT JOIN c ON c.x = x").noLeakCheck().fails(41, "Ambiguous column [name=x]");
            assertQuery("SELECT * FROM a, b RIGHT JOIN c ON c.x = nope").noLeakCheck().fails(41, "Invalid column: nope");
            assertQuery("SELECT * FROM a, b RIGHT JOIN c ON c.x = zz.x").noLeakCheck().fails(41, "Invalid table name or alias");
        });
    }

    @Test
    public void testCursorColumnJoinsAfterOrderedInputs() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            assertQuery("SELECT a.v, information_schema._pg_expandarray(ARRAY[1.0, 2.0]) k FROM a, b, c WHERE b.id = c.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Cross Join
                                    Cross Join
                                        Hash Join Light
                                          condition: c.id=b.id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                    RecordAsAField
                                        Empty table
                            """)
                    .withBatchPlan("""
                            --------------------------------------------------------------------------------
                            |  Id | Operation               | Table                              | Workers |
                            --------------------------------------------------------------------------------
                            |   0 | Projection              |                                    |       1 |
                            |   1 | └─Cross Join            |                                    |       1 |
                            |   2 |   ├─Cross Join          |                                    |       1 |
                            |*  3 |   │ ├─Hash Join         |                                    |       1 |
                            |   4 |   │ │ ├─Table Scan      | b                                  |       1 |
                            |   5 |   │ │ └─Hash Build      |                                    |       1 |
                            |   6 |   │ │   └─Table Scan    | c                                  |       1 |
                            |   7 |   │ └─Build             |                                    |       1 |
                            |   8 |   │   └─Table Scan      | a                                  |       1 |
                            |   9 |   └─Build               |                                    |       1 |
                            |  10 |     └─Record Projection |                                    |       1 |
                            |  11 |       └─Function Scan   | information_schema._pg_expandarray |       1 |
                            --------------------------------------------------------------------------------
                            
                               0 - columns: [a.v, _xQdbA1.k]
                               3 - condition: b.id = c.id
                            """)
                    .returns("v\tk\n");
        });
    }

    @Test
    public void testDerivedPredicatesGroupingOrderingAndLimits() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRows("SELECT a.id aid,b.id bid,c.id cid FROM (SELECT id,k,v+1 value FROM lp_multi_a) a "
                            + "JOIN lp_multi_b b ON a.k=b.k JOIN lp_multi_c c ON b.k=c.k "
                            + "WHERE a.value<c.v ORDER BY cid DESC,aid,bid LIMIT 2", false,
                    """
                            aid	bid	cid
                            2	12	22
                            1	11	21
                            """,
                    """
                            Encode sort lo: 2
                              keys: [cid desc, aid, bid]
                                SelectedRecord
                                    Filter filter: a.value<c.v
                                        Hash Join Light
                                          condition: c.k=b.k
                                            Hash Join Light
                                              condition: b.k=a.k
                                                VirtualRecord
                                                  functions: [id,k,v+1]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                            """,
                    """
                            Top K workers: 1
                              keys: [cid desc, aid, bid]
                              limit: 2
                                Projection workers: 1
                                  columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                                    Filter workers: 1
                                      filter: a.value < c.v
                                        Hash Join workers: 1
                                          condition: b.k = c.k
                                            Hash Join workers: 1
                                              condition: a.k = b.k
                                                Projection workers: 1
                                                  columns: [id, k, v + 1 AS value]
                                                    Table Scan table: lp_multi_a workers: 1
                                                Hash Build workers: 1
                                                    Table Scan table: lp_multi_b workers: 1
                                            Hash Build workers: 1
                                                Table Scan table: lp_multi_c workers: 1
                            """);
            assertRows("SELECT b.k,count() n,sum(a.v) total FROM lp_multi_a a "
                            + "JOIN lp_multi_b b ON a.k=b.k JOIN lp_multi_c c ON b.k=c.k GROUP BY b.k ORDER BY b.k", false,
                    """
                            k	n	total
                            null	1	null
                            1	1	10
                            2	1	20
                            """,
                    """
                            Encode sort light
                              keys: [k]
                                GroupBy vectorized: false
                                  keys: [k]
                                  values: [count(*),sum(a.v)]
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_c
                            """,
                    """
                            Sort workers: 1
                              keys: [k]
                                Group By workers: 1
                                  keys: [b.k]
                                  values: [count() AS n, sum(a.v) AS total]
                                  groups: by build row where join keys are unique and far apart
                                    Hash Join workers: 1
                                      condition: b.k = c.k
                                        Hash Join workers: 1
                                          condition: a.k = b.k
                                            Table Scan table: lp_multi_a workers: 1
                                            Hash Build workers: 1
                                                Table Scan table: lp_multi_b workers: 1
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_c workers: 1
                            """);
            assertRows("SELECT cid FROM (SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a "
                            + "JOIN lp_multi_b b ON a.k=b.k JOIN lp_multi_c c ON b.k=c.k) q WHERE aid>1 AND bid>0 ORDER BY cid", false,
                    """
                            cid
                            22
                            23
                            """,
                    """
                            Encode sort
                              keys: [cid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Join Light
                                          condition: b.k=a.k
                                            Async JIT Filter workers: 1
                                              filter: 1<id
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: 0<id
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_c
                            """,
                    """
                            Sort workers: 1
                              keys: [cid]
                                Projection workers: 1
                                  columns: [c.id AS cid]
                                    Hash Join workers: 1
                                      condition: b.k = c.k
                                        Hash Join workers: 1
                                          condition: a.k = b.k
                                            Table Scan table: lp_multi_a workers: 1
                                              filter: a.id > 1
                                            Hash Build workers: 1
                                                Table Scan table: lp_multi_b workers: 1
                                                  filter: b.id > 0
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_c workers: 1
                            """);
            assertRows("SELECT a.id aid,b.id bid,c.id cid FROM (SELECT id,k FROM lp_multi_a ORDER BY id DESC LIMIT 2) a "
                            + "JOIN lp_multi_b b ON a.k=b.k JOIN lp_multi_c c ON b.k=c.k ORDER BY aid,bid,cid", false,
                    """
                            aid	bid	cid
                            2	12	22
                            3	13	23
                            """,
                    """
                            Encode sort
                              keys: [aid, bid, cid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                            Hash
                                                Async Top K lo: 2 workers: 1
                                                  filter: null
                                                  keys: [id desc]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_c
                            """,
                    """
                            Sort workers: 1
                              keys: [aid, bid, cid]
                                Projection workers: 1
                                  columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                                    Hash Join workers: 1
                                      condition: b.k = c.k
                                        Hash Join workers: 1
                                          condition: a.k = b.k
                                            Table Scan table: lp_multi_b workers: 1
                                            Hash Build workers: 1
                                                Top K workers: 1
                                                  keys: [id desc]
                                                  limit: 2
                                                    Table Scan table: lp_multi_a workers: 1
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_c workers: 1
                            """);
        });
    }

    @Test
    public void testEmittedEqualityCreatesMissingDependency() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_emit_a(x INT,y INT)");
            execute("CREATE TABLE lp_emit_b(x INT,y INT)");
            execute("CREATE TABLE lp_emit_c(x INT,y INT)");
            execute("INSERT INTO lp_emit_a VALUES(1,10)");
            execute("INSERT INTO lp_emit_b VALUES(1,20),(2,21)");
            execute("INSERT INTO lp_emit_c VALUES(1,30)");
            // The emitted a.x=b.x context has no linked dependency. The planner
            // must execute both original equalities.
            assertRows("SELECT a.y av,b.y bv,c.y cv FROM lp_emit_a a CROSS JOIN lp_emit_b b "
                    + "JOIN lp_emit_c c ON a.x=c.x AND b.x=c.x ORDER BY av,bv,cv", false, "av\tbv\tcv\n10\t20\t30\n");
        });
    }

    @Test
    public void testFactoriesAndPlanSurviveCompilerReuseAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                    + "JOIN lp_multi_c c ON b.k=c.k WHERE b.v IN (11,21) AND a.id>0 ORDER BY aid,bid,cid";
            RecordCursorFactory retained = null;
            final String expected = """
                    aid	bid	cid
                    1	11	21
                    2	12	22
                    """;
            final String expectedPlan;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                }
                try {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    expectedPlan = planText(retained);
                    try (RecordCursorFactory other = compiler.compile("SELECT count() FROM lp_multi_a", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(other);
                    }
                    compiler.clear();
                } catch (Throwable th) {
                    if (retained != null) {
                        retained.close();
                    }
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained) {
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                TestUtils.assertEquals(expectedPlan, planText(factory));
            }
        });
    }

    @Test
    public void testFirstInputTimestampSamplesJoin() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            assertQuery("SELECT ats, count() FROM a, b, c WHERE b.id = c.id SAMPLE BY 1s")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ats")
                    .returns("""
                            ats\tcount
                            2024-01-01T00:00:03.000000Z\t2
                            2024-01-01T00:00:04.000000Z\t2
                            """);
        });
    }

    @Test
    public void testFirstInputTrailsWhenUnkeyed() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            assertQuery("SELECT a.v, b.w, c.u FROM a, b, c WHERE b.id = c.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Cross Join
                                    Hash Join Light
                                      condition: c.id=b.id
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: c
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: a
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |  1 | └─Cross Join       |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |  3 |   │ ├─Table Scan   | b     |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | c     |       1 |
                            |  6 |   └─Build          |       |       1 |
                            |  7 |     └─Table Scan   | a     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.v, b.w, c.u]
                              2 - condition: b.id = c.id
                            """)
                    .returns("""
                            v\tw\tu
                            1\t10\t100
                            2\t10\t100
                            1\t20\t200
                            2\t20\t200
                            """);
            assertQuery("SELECT * FROM a, b, c WHERE b.id = c.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv\tats\tid1\tw\tbts\tid2\tw1\tu\tcts
                            7\t1\t2024-01-01T00:00:03.000000Z\t1\t10\t2024-01-01T00:00:01.000000Z\t1\t10\t100\t2024-01-01T00:00:05.000000Z
                            8\t2\t2024-01-01T00:00:04.000000Z\t1\t10\t2024-01-01T00:00:01.000000Z\t1\t10\t100\t2024-01-01T00:00:05.000000Z
                            7\t1\t2024-01-01T00:00:03.000000Z\t2\t20\t2024-01-01T00:00:02.000000Z\t2\t20\t200\t2024-01-01T00:00:06.000000Z
                            8\t2\t2024-01-01T00:00:04.000000Z\t2\t20\t2024-01-01T00:00:02.000000Z\t2\t20\t200\t2024-01-01T00:00:06.000000Z
                            """);
        });
    }

    @Test
    public void testFirstInputWithoutTimestampDesignatesNone() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            assertQuery("SELECT p.x, b.w FROM p CROSS JOIN b JOIN c ON b.id = c.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\tw
                            1\t10
                            2\t10
                            1\t20
                            2\t20
                            """);
            assertQuery("SELECT bts, count() FROM p CROSS JOIN b JOIN c ON b.id = c.id SAMPLE BY 1s")
                    .noLeakCheck()
                    .fails(0, "TIMESTAMP column is required but not provided");
            // the join yields the same rows on every evaluation, in the order of b, so its buckets stream, unsized
            assertQuery("SELECT bts, count() FROM b JOIN c ON b.id = c.id CROSS JOIN p SAMPLE BY 1s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("bts")
                    .returns("""
                            bts\tcount
                            2024-01-01T00:00:01.000000Z\t2
                            2024-01-01T00:00:02.000000Z\t2
                            """);
        });
    }

    @Test
    public void testForwardOnReferenceCycleOrdersBySemantics() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            final String expected = """
                    v\tw\tu
                    1\t10\t100
                    1\t20\t200
                    2\t10\t100
                    2\t20\t200
                    """;
            assertQuery("SELECT a.v, b.w, c.u FROM a JOIN b ON b.id = c.id JOIN c ON c.u > a.v LEFT JOIN d ON d.id = a.id ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns(expected);
            assertQuery("SELECT a.v, b.w, c.u FROM a JOIN c ON c.u > a.v JOIN b ON b.id = c.id LEFT JOIN d ON d.id = a.id ORDER BY 1, 2")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testGeneratedEqualityGraphsMatchTupleOracle() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 5; i++) {
                execute("CREATE TABLE lp_graph_" + i + "(id INT,x INT,y INT)");
                execute("INSERT INTO lp_graph_" + i + " VALUES(1,0,0),(2,0,1),(3,1,0)");
            }
            final Random random = new Random(81347);
            final IntList leftColumns = new IntList();
            final IntList rightColumns = new IntList();
            final int[] values = {0, 0, 0, 1, 1, 0};
            final int[] rowIndexes = new int[5];
            for (int graph = 0; graph < 16; graph++) {
                final int sourceCount = 3 + graph % 3;
                final int equalityCount = 2 + random.nextInt(7);
                leftColumns.clear();
                rightColumns.clear();
                final StringSink sql = new StringSink();
                final StringSink expected = new StringSink();
                sql.put("SELECT ");
                for (int i = 0; i < sourceCount; i++) {
                    if (i > 0) {
                        sql.put(',');
                        expected.put('\t');
                    }
                    sql.put('t').put(i).put(".id i").put(i);
                    expected.put('i').put(i);
                }
                expected.put('\n');
                sql.put(" FROM ");
                int tupleCount = 1;
                for (int i = 0; i < sourceCount; i++) {
                    if (i > 0) {
                        sql.put(" CROSS JOIN ");
                    }
                    sql.put("lp_graph_").put(i).put(" t").put(i);
                    tupleCount *= 3;
                }
                sql.put(" WHERE ");
                for (int i = 0; i < equalityCount; i++) {
                    final int left = random.nextInt(2 * sourceCount);
                    final int right = random.nextInt(2 * sourceCount);
                    leftColumns.add(left);
                    rightColumns.add(right);
                    if (i > 0) {
                        sql.put(" AND ");
                    }
                    sql.put('t').put(left / 2).put(left % 2 == 0 ? ".x=" : ".y=")
                            .put('t').put(right / 2).put(right % 2 == 0 ? ".x" : ".y");
                }
                sql.put(" ORDER BY ");
                for (int i = 0; i < sourceCount; i++) {
                    if (i > 0) {
                        sql.put(',');
                    }
                    sql.put('i').put(i);
                }
                // Enumerate original SQL tuples, not optimizer contexts or emitted
                // keys. Every original equality must hold independently.
                for (int tuple = 0; tuple < tupleCount; tuple++) {
                    int remaining = tuple;
                    for (int i = sourceCount - 1; i >= 0; i--) {
                        rowIndexes[i] = remaining % 3;
                        remaining /= 3;
                    }
                    boolean isMatch = true;
                    for (int i = 0; i < equalityCount; i++) {
                        final int left = leftColumns.getQuick(i);
                        final int right = rightColumns.getQuick(i);
                        if (values[rowIndexes[left / 2] * 2 + left % 2] != values[rowIndexes[right / 2] * 2 + right % 2]) {
                            isMatch = false;
                            break;
                        }
                    }
                    if (isMatch) {
                        for (int i = 0; i < sourceCount; i++) {
                            if (i > 0) {
                                expected.put('\t');
                            }
                            expected.put(rowIndexes[i] + 1);
                        }
                        expected.put('\n');
                    }
                }
                assertRows(sql.toString(), false, expected.toString());
            }
        });
    }

    @Test
    public void testLexicalWildcardOrderWithUnkeyedFirstSource() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String batchCrossStar = """
                    Projection workers: 1
                      columns: [a.id, a.k, a.v, a.s, a.ts, b.id AS id1, b.k AS k1, b.v AS v1, b.s AS s1, b.ts AS ts1, c.id AS id2, c.k AS k2, c.v AS v2, c.s AS s2, c.ts AS ts2]
                        Cross Join workers: 1
                            Hash Join workers: 1
                              condition: b.k = c.k
                                Table Scan table: lp_multi_b workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                            Build workers: 1
                                Table Scan table: lp_multi_a workers: 1
                    """;
            final String batchCrossStarSorted = """
                    Sort workers: 1
                      keys: [id, id1, id2]
                        Projection workers: 1
                          columns: [a.id, a.k, a.v, a.s, a.ts, b.id AS id1, b.k AS k1, b.v AS v1, b.s AS s1, b.ts AS ts1, c.id AS id2, c.k AS k2, c.v AS v2, c.s AS s2, c.ts AS ts2]
                            Cross Join workers: 1
                                Hash Join workers: 1
                                  condition: b.k = c.k
                                    Table Scan table: lp_multi_b workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_c workers: 1
                                Build workers: 1
                                    Table Scan table: lp_multi_a workers: 1
                    """;
            final String batchCrossCStarSorted = """
                    Sort workers: 1
                      keys: [aid, bid, id]
                        Projection workers: 1
                          columns: [c.id, c.k, c.v, c.s, c.ts, a.id AS aid, b.id AS bid]
                            Cross Join workers: 1
                                Hash Join workers: 1
                                  condition: b.k = c.k
                                    Table Scan table: lp_multi_b workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_c workers: 1
                                Build workers: 1
                                    Table Scan table: lp_multi_a workers: 1
                    """;
            final String batchTripleCross = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Cross Join workers: 1
                                Cross Join workers: 1
                                    Table Scan table: lp_multi_a workers: 1
                                    Build workers: 1
                                        Table Scan table: lp_multi_b workers: 1
                                Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                    """;
            {
                // No condition keys the first source, so it joins last and the rows follow b,
                // while SELECT * keeps a,b,c column order and names.
                assertRows("SELECT * FROM lp_multi_a a CROSS JOIN lp_multi_b b JOIN lp_multi_c c ON b.k=c.k",
                        false,
                        """
                                id	k	v	s	ts	id1	k1	v1	s1	ts1	id2	k2	v2	s2	ts2
                                1	1	10	one	2020-01-01T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                """,
                        """
                                SelectedRecord
                                    Cross Join
                                        Hash Join Light
                                          condition: c.k=b.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_multi_a
                                """,
                        batchCrossStar);
                assertRows("SELECT * FROM lp_multi_a a CROSS JOIN lp_multi_b b JOIN lp_multi_c c ON b.k=c.k "
                                + "ORDER BY 1,6,11", false,
                        """
                                id	k	v	s	ts	id1	k1	v1	s1	ts1	id2	k2	v2	s2	ts2
                                1	1	10	one	2020-01-01T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                """,
                        """
                                Encode sort
                                  keys: [id, id1, id2]
                                    SelectedRecord
                                        Cross Join
                                            Hash Join Light
                                              condition: c.k=b.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_a
                                """,
                        batchCrossStarSorted);
                assertRows("SELECT c.*,a.id aid,b.id bid FROM lp_multi_a a CROSS JOIN lp_multi_b b "
                                + "JOIN lp_multi_c c ON b.k=c.k ORDER BY aid,bid,id", false,
                        """
                                id	k	v	s	ts	aid	bid
                                21	1	12	one	2020-01-01T00:00:00.000000Z	1	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	1	12
                                23	null	null		2020-01-03T00:00:00.000000Z	1	13
                                21	1	12	one	2020-01-01T00:00:00.000000Z	2	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	2	12
                                23	null	null		2020-01-03T00:00:00.000000Z	2	13
                                21	1	12	one	2020-01-01T00:00:00.000000Z	3	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	3	12
                                23	null	null		2020-01-03T00:00:00.000000Z	3	13
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, id]
                                    SelectedRecord
                                        Cross Join
                                            Hash Join Light
                                              condition: c.k=b.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_a
                                """,
                        batchCrossCStarSorted);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a CROSS JOIN lp_multi_b b "
                                + "CROSS JOIN lp_multi_c c ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                1	11	22
                                1	11	23
                                1	12	21
                                1	12	22
                                1	12	23
                                1	13	21
                                1	13	22
                                1	13	23
                                2	11	21
                                2	11	22
                                2	11	23
                                2	12	21
                                2	12	22
                                2	12	23
                                2	13	21
                                2	13	22
                                2	13	23
                                3	11	21
                                3	11	22
                                3	11	23
                                3	12	21
                                3	12	22
                                3	12	23
                                3	13	21
                                3	13	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Cross Join
                                            Cross Join
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_c
                                """,
                        batchTripleCross);
            }
            {
                // No condition keys the first source, so it joins last and the rows follow b,
                // while SELECT * keeps a,b,c column order and names.
                assertRows("SELECT * FROM lp_multi_a a CROSS JOIN lp_multi_b b JOIN lp_multi_c c ON b.k=c.k",
                        true,
                        """
                                id	k	v	s	ts	id1	k1	v1	s1	ts1	id2	k2	v2	s2	ts2
                                1	1	10	one	2020-01-01T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                """,
                        """
                                SelectedRecord
                                    Cross Join
                                        Hash Join
                                          condition: c.k=b.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_multi_a
                                """,
                        batchCrossStar);
                assertRows("SELECT * FROM lp_multi_a a CROSS JOIN lp_multi_b b JOIN lp_multi_c c ON b.k=c.k "
                                + "ORDER BY 1,6,11", true,
                        """
                                id	k	v	s	ts	id1	k1	v1	s1	ts1	id2	k2	v2	s2	ts2
                                1	1	10	one	2020-01-01T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                1	1	10	one	2020-01-01T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                2	2	20	two	2020-01-02T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	11	1	11	one	2020-01-01T00:00:00.000000Z	21	1	12	one	2020-01-01T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	12	2	21	two	2020-01-02T00:00:00.000000Z	22	2	22	two	2020-01-02T00:00:00.000000Z
                                3	null	null		2020-01-03T00:00:00.000000Z	13	null	null		2020-01-03T00:00:00.000000Z	23	null	null		2020-01-03T00:00:00.000000Z
                                """,
                        """
                                Encode sort
                                  keys: [id, id1, id2]
                                    SelectedRecord
                                        Cross Join
                                            Hash Join
                                              condition: c.k=b.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_a
                                """,
                        batchCrossStarSorted);
                assertRows("SELECT c.*,a.id aid,b.id bid FROM lp_multi_a a CROSS JOIN lp_multi_b b "
                                + "JOIN lp_multi_c c ON b.k=c.k ORDER BY aid,bid,id", true,
                        """
                                id	k	v	s	ts	aid	bid
                                21	1	12	one	2020-01-01T00:00:00.000000Z	1	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	1	12
                                23	null	null		2020-01-03T00:00:00.000000Z	1	13
                                21	1	12	one	2020-01-01T00:00:00.000000Z	2	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	2	12
                                23	null	null		2020-01-03T00:00:00.000000Z	2	13
                                21	1	12	one	2020-01-01T00:00:00.000000Z	3	11
                                22	2	22	two	2020-01-02T00:00:00.000000Z	3	12
                                23	null	null		2020-01-03T00:00:00.000000Z	3	13
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, id]
                                    SelectedRecord
                                        Cross Join
                                            Hash Join
                                              condition: c.k=b.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_a
                                """,
                        batchCrossCStarSorted);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a CROSS JOIN lp_multi_b b "
                                + "CROSS JOIN lp_multi_c c ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                1	11	22
                                1	11	23
                                1	12	21
                                1	12	22
                                1	12	23
                                1	13	21
                                1	13	22
                                1	13	23
                                2	11	21
                                2	11	22
                                2	11	23
                                2	12	21
                                2	12	22
                                2	12	23
                                2	13	21
                                2	13	22
                                2	13	23
                                3	11	21
                                3	11	22
                                3	11	23
                                3	12	21
                                3	12	22
                                3	12	23
                                3	13	21
                                3	13	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Cross Join
                                            Cross Join
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_b
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_c
                                """,
                        batchTripleCross);
            }
        });
    }

    @Test
    public void testMasterNullingJoinsOfSeveralCommaGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1)");
            execute("INSERT INTO b VALUES (1)");
            execute("INSERT INTO c VALUES (1)");
            execute("INSERT INTO d VALUES (1)");
            assertQuery("SELECT a.k ak, b.k bk, c.k ck, d.k dk FROM a RIGHT JOIN b ON a.k = b.k, c RIGHT JOIN d ON c.k = d.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Cross Join
                                    Hash Right Outer Join Light
                                      condition: b.k=a.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                                    Materialize
                                        Hash Right Outer Join Light
                                          condition: d.k=c.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: c
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            |  Id | Operation             | Table | Workers |
                            -------------------------------------------------
                            |   0 | Projection            |       |       1 |
                            |   1 | └─Cross Join          |       |       1 |
                            |*  2 |   ├─Hash Right Join   |       |       1 |
                            |   3 |   │ ├─Table Scan      | a     |       1 |
                            |   4 |   │ └─Hash Build      |       |       1 |
                            |   5 |   │   └─Table Scan    | b     |       1 |
                            |   6 |   └─Build             |       |       1 |
                            |*  7 |     └─Hash Right Join |       |       1 |
                            |   8 |       ├─Table Scan    | c     |       1 |
                            |   9 |       └─Hash Build    |       |       1 |
                            |  10 |         └─Table Scan  | d     |       1 |
                            -------------------------------------------------
                            
                               0 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk]
                               2 - condition: a.k = b.k
                               7 - condition: c.k = d.k
                            """)
                    .returns("""
                            ak	bk	ck	dk
                            1	1	1	1
                            """);
            for (String left : new String[]{"RIGHT", "FULL"}) {
                for (String right : new String[]{"RIGHT", "FULL"}) {
                    final String expected = """
                            ak	bk	ck	dk
                            1	1	1	1
                            """;
                    assertQuery("SELECT a.k ak, b.k bk, c.k ck, d.k dk FROM a " + left + " JOIN b ON a.k = b.k, c " + right + " JOIN d ON c.k = d.k")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns(expected);
                    assertQuery("SELECT ak, bk, ck, dk FROM (SELECT a.k ak, b.k bk FROM a " + left + " JOIN b ON a.k = b.k) "
                            + "CROSS JOIN (SELECT c.k ck, d.k dk FROM c " + right + " JOIN d ON c.k = d.k)")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testMasterNullingJoinsOfSeveralCommaGroupsNullExtendTheirOwnGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1), (2), (null)");
            execute("INSERT INTO b VALUES (1), (3)");
            execute("INSERT INTO c VALUES (1), (4), (null)");
            execute("INSERT INTO d VALUES (1), (5), (null)");
            assertCommaGroups("RIGHT", "FULL", "", false, """
                            Encode sort
                              keys: [ak, bk, ck, dk]
                                SelectedRecord
                                    Cross Join
                                        Hash Right Outer Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b
                                        Materialize
                                            Hash Full Outer Join Light
                                              condition: d.k=c.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: d
                            """,
                    """
                            --------------------------------------------------
                            |  Id | Operation              | Table | Workers |
                            --------------------------------------------------
                            |   0 | Sort                   |       |       1 |
                            |   1 | └─Projection           |       |       1 |
                            |   2 |   └─Cross Join         |       |       1 |
                            |*  3 |     ├─Hash Right Join  |       |       1 |
                            |   4 |     │ ├─Table Scan     | a     |       1 |
                            |   5 |     │ └─Hash Build     |       |       1 |
                            |   6 |     │   └─Table Scan   | b     |       1 |
                            |   7 |     └─Build            |       |       1 |
                            |*  8 |       └─Hash Full Join |       |       1 |
                            |   9 |         ├─Table Scan   | c     |       1 |
                            |  10 |         └─Table Scan   | d     |       1 |
                            --------------------------------------------------
                            
                               0 - keys: [ak, bk, ck, dk]
                               1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk]
                               3 - condition: a.k = b.k
                               8 - condition: c.k = d.k
                            
                            Note
                              - operation 8 builds the input that reports fewer rows when it executes and probes the other
                            """,
                    """
                            ak	bk	ck	dk
                            null	3	null	null
                            null	3	null	5
                            null	3	1	1
                            null	3	4	null
                            1	1	null	null
                            1	1	null	5
                            1	1	1	1
                            1	1	4	null
                            """);
            assertCommaGroups("RIGHT", "RIGHT", " WHERE c.k IS NULL AND a.k IS NULL", false, """
                            Encode sort
                              keys: [ak, bk, ck, dk]
                                SelectedRecord
                                    Cross Join
                                        Filter filter: a.k=null
                                            Hash Right Outer Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: b
                                        Materialize
                                            Filter filter: c.k=null
                                                Hash Right Outer Join Light
                                                  condition: d.k=c.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: c
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: d
                            """,
                    """
                            -----------------------------------------------------
                            |  Id | Operation                 | Table | Workers |
                            -----------------------------------------------------
                            |   0 | Sort                      |       |       1 |
                            |   1 | └─Projection              |       |       1 |
                            |   2 |   └─Cross Join            |       |       1 |
                            |*  3 |     ├─Filter              |       |       1 |
                            |*  4 |     │ └─Hash Right Join   |       |       1 |
                            |   5 |     │   ├─Table Scan      | a     |       1 |
                            |   6 |     │   └─Hash Build      |       |       1 |
                            |   7 |     │     └─Table Scan    | b     |       1 |
                            |   8 |     └─Build               |       |       1 |
                            |*  9 |       └─Filter            |       |       1 |
                            |* 10 |         └─Hash Right Join |       |       1 |
                            |  11 |           ├─Table Scan    | c     |       1 |
                            |  12 |           └─Hash Build    |       |       1 |
                            |  13 |             └─Table Scan  | d     |       1 |
                            -----------------------------------------------------
                            
                               0 - keys: [ak, bk, ck, dk]
                               1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk]
                               3 - filter: a.k IS NULL
                               4 - condition: a.k = b.k
                               9 - filter: c.k IS NULL
                              10 - condition: c.k = d.k
                            """,
                    """
                            ak	bk	ck	dk
                            null	3	null	null
                            null	3	null	5
                            """);
            assertCommaGroups("FULL", "RIGHT", " WHERE b.k = d.k", true, """
                            Encode sort
                              keys: [ak, bk, ck, dk]
                                SelectedRecord
                                    Hash Join
                                      condition: d.k=b.k
                                        Hash Full Outer Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b
                                        Hash
                                            Hash Right Outer Join Light
                                              condition: d.k=c.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: d
                            """,
                    """
                            ---------------------------------------------------
                            |  Id | Operation               | Table | Workers |
                            ---------------------------------------------------
                            |   0 | Sort                    |       |       1 |
                            |   1 | └─Projection            |       |       1 |
                            |*  2 |   └─Hash Join           |       |       1 |
                            |*  3 |     ├─Hash Full Join    |       |       1 |
                            |   4 |     │ ├─Table Scan      | a     |       1 |
                            |   5 |     │ └─Table Scan      | b     |       1 |
                            |   6 |     └─Hash Build        |       |       1 |
                            |*  7 |       └─Hash Right Join |       |       1 |
                            |   8 |         ├─Table Scan    | c     |       1 |
                            |   9 |         └─Hash Build    |       |       1 |
                            |  10 |           └─Table Scan  | d     |       1 |
                            ---------------------------------------------------
                            
                               0 - keys: [ak, bk, ck, dk]
                               1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk]
                               2 - condition: b.k = d.k
                               3 - condition: a.k = b.k
                               7 - condition: c.k = d.k
                            
                            Note
                              - operation 3 builds the input that reports fewer rows when it executes and probes the other
                            """,
                    """
                            ak	bk	ck	dk
                            null	null	null	null
                            1	1	1	1
                            2	null	null	null
                            """);
            assertCommaGroups("FULL", "FULL", " WHERE d.k = 5 OR a.k = 2", false, """
                            Encode sort
                              keys: [ak, bk, ck, dk]
                                SelectedRecord
                                    Filter filter: (d.k=5 or a.k=2)
                                        Cross Join
                                            Hash Full Outer Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: b
                                            Materialize
                                                Hash Full Outer Join Light
                                                  condition: d.k=c.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: c
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: d
                            """,
                    """
                            ----------------------------------------------------
                            |  Id | Operation                | Table | Workers |
                            ----------------------------------------------------
                            |   0 | Sort                     |       |       1 |
                            |   1 | └─Projection             |       |       1 |
                            |*  2 |   └─Filter               |       |       1 |
                            |   3 |     └─Cross Join         |       |       1 |
                            |*  4 |       ├─Hash Full Join   |       |       1 |
                            |   5 |       │ ├─Table Scan     | a     |       1 |
                            |   6 |       │ └─Table Scan     | b     |       1 |
                            |   7 |       └─Build            |       |       1 |
                            |*  8 |         └─Hash Full Join |       |       1 |
                            |   9 |           ├─Table Scan   | c     |       1 |
                            |  10 |           └─Table Scan   | d     |       1 |
                            ----------------------------------------------------
                            
                               0 - keys: [ak, bk, ck, dk]
                               1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk]
                               2 - filter: d.k = 5 OR a.k = 2
                               4 - condition: a.k = b.k
                               8 - condition: c.k = d.k
                            
                            Note
                              - operation 4 builds the input that reports fewer rows when it executes and probes the other
                              - operation 8 builds the input that reports fewer rows when it executes and probes the other
                            """,
                    """
                            ak	bk	ck	dk
                            null	null	null	5
                            null	3	null	5
                            1	1	null	5
                            2	null	null	null
                            2	null	null	5
                            2	null	1	1
                            2	null	4	null
                            """);
            for (String comma : new String[]{",", "CROSS JOIN"}) {
                assertQuery("SELECT * FROM a " + comma + " c RIGHT JOIN d ON d.k = a.k ORDER BY 3, 1, 2")
                        .noLeakCheck()
                        .returns("""
                                k	k1	k2
                                null	null	null
                                null	1	null
                                null	4	null
                                1	null	1
                                1	1	1
                                1	4	1
                                null	null	5
                                """);
            }
        });
    }

    @Test
    public void testMixedEqualityTransitivityDoesNotChangeOuterMatching() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                    + "ON a.id=b.id JOIN lp_multi_c c ON a.k=c.k AND b.k=c.k ORDER BY aid,cid";
            for (boolean isFullFat : new boolean[]{false, true}) {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compiler.setFullFatJoins(isFullFat);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary()
                                .returns("aid\tbid\tcid\n3\tnull\t23\n");
                    }
                }
            }
        });
    }

    @Test
    public void testMixedForwardOnReference() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String batchForward1 = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Nested Loop Left Join workers: 1
                              filter: a.k = c.k
                                Hash Join workers: 1
                                  condition: a.k = c.k
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_c workers: 1
                                Build workers: 1
                                    Table Scan table: lp_multi_b workers: 1
                    """;
            final String batchForward2 = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Hash Left Join workers: 1
                              condition: k = b.k
                                Hash Join workers: 1
                                  condition: a.k = k
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_c workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_b workers: 1
                                      filter: b.v > 11
                    """;
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON a.k=c.k JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                1	12	21
                                1	13	21
                                2	11	22
                                2	12	22
                                2	13	22
                                3	11	23
                                3	12	23
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Nested Loop Left Join
                                          filter: a.k=c.k
                                            Hash Join Light
                                              condition: c.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                """,
                        batchForward1);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON b.k=c.k AND b.v>11 JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	null	21
                                2	12	22
                                3	null	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Nested Loop Left Join
                                          filter: (b.k=c.k and 11<b.v)
                                          memoKeys: [c.k]
                                            Hash Join Light
                                              condition: c.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                """,
                        batchForward2);
            }
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON a.k=c.k JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                1	12	21
                                1	13	21
                                2	11	22
                                2	12	22
                                2	13	22
                                3	11	23
                                3	12	23
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Nested Loop Left Join
                                          filter: a.k=c.k
                                            Hash Join
                                              condition: c.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                """,
                        batchForward1);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON b.k=c.k AND b.v>11 JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	null	21
                                2	12	22
                                3	null	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Nested Loop Left Join
                                          filter: (b.k=c.k and 11<b.v)
                                          memoKeys: [c.k]
                                            Hash Join
                                              condition: c.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                """,
                        batchForward2);
            }
        });
    }

    @Test
    public void testMixedOuterRegionUsesOrderedJoinInputs() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String batchMixedOuter = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Hash Join workers: 1
                              condition: a.k = c.k
                                Hash Left Join workers: 1
                                  condition: a.k = b.k
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_b workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                    """;
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON a.k=b.k JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: c.k=a.k
                                            Hash Left Outer Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batchMixedOuter);
            }
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a LEFT JOIN lp_multi_b b "
                                + "ON a.k=b.k JOIN lp_multi_c c ON a.k=c.k ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join
                                          condition: c.k=a.k
                                            Hash Left Outer Join
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batchMixedOuter);
            }
        });
    }

    @Test
    public void testMultipleDonorsKeepEarlierStolenEquality() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 5; i++) {
                execute("CREATE TABLE lp_donor_" + i + "(x INT,y INT)");
            }
            execute("INSERT INTO lp_donor_0 VALUES(0,0)");
            execute("INSERT INTO lp_donor_1 VALUES(2,3)");
            execute("INSERT INTO lp_donor_2 VALUES(2,5)");
            execute("INSERT INTO lp_donor_3 VALUES(5,7)");
            execute("INSERT INTO lp_donor_4 VALUES(0,3)");
            // Reusing a captured null target context overwrote the first donor's
            // equality. The one candidate tuple violates t1.y=t3.y and must not
            // be returned.
            assertRows("SELECT t0.x FROM lp_donor_0 t0 CROSS JOIN lp_donor_1 t1 CROSS JOIN lp_donor_2 t2 "
                    + "CROSS JOIN lp_donor_3 t3 CROSS JOIN lp_donor_4 t4 WHERE t3.x=t2.y AND t1.x=t2.x "
                    + "AND t1.y=t3.y AND t4.x=t0.x AND t1.y=t4.y", false, "x\n");
        });
    }

    @Test
    public void testNativeTimestampConjunctWithNanosecondLiteral() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                            + "JOIN lp_multi_c c ON b.k=c.k WHERE a.ts<'2020-01-01T00:00:00.000000001Z' "
                            + "AND c.v>0 ORDER BY aid,bid,cid", false,
                    """
                            aid	bid	cid
                            1	11	21
                            """,
                    """
                            Encode sort
                              keys: [aid, bid, cid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Interval forward scan on: lp_multi_a
                                                      intervals: [("MIN","2020-01-01T00:00:00.000000Z")]
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: 0<v
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                            """,
                    """
                            Sort workers: 1
                              keys: [aid, bid, cid]
                                Projection workers: 1
                                  columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                                    Hash Join workers: 1
                                      condition: b.k = c.k
                                        Hash Join workers: 1
                                          condition: a.k = b.k
                                            Table Scan table: lp_multi_b workers: 1
                                            Hash Build workers: 1
                                                Interval Scan table: lp_multi_a workers: 1
                                                  intervals: ts in [-inf, 2020-01-01T00:00:00.000001Z)
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_c workers: 1
                                              filter: c.v > 0
                            """);
            assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                            + "JOIN lp_multi_c c ON b.k=c.k WHERE a.ts>='2020-01-01T00:00:00.000000001Z' "
                            + "AND b.v IN (11,21) AND c.v>0 ORDER BY aid,bid,cid", false,
                    """
                            aid	bid	cid
                            2	12	22
                            """,
                    """
                            Encode sort
                              keys: [aid, bid, cid]
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.k=b.k
                                        Hash Join Light
                                          condition: b.k=a.k
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: lp_multi_a
                                                  intervals: [("2020-01-01T00:00:00.000001Z","MAX")]
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: v in [11,21]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: 0<v
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                            """,
                    """
                            Sort workers: 1
                              keys: [aid, bid, cid]
                                Projection workers: 1
                                  columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                                    Hash Join workers: 1
                                      condition: b.k = c.k
                                        Hash Join workers: 1
                                          condition: a.k = b.k
                                            Interval Scan table: lp_multi_a workers: 1
                                              intervals: ts in [2020-01-01T00:00:00.000001Z, +inf)
                                            Hash Build workers: 1
                                                Table Scan table: lp_multi_b workers: 1
                                                  filter: b.v IN (11, 21)
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_c workers: 1
                                              filter: c.v > 0
                            """);
        });
    }

    @Test
    public void testNestedEmissionsRetainAllOriginalEqualities() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 4; i++) {
                execute("CREATE TABLE lp_emit_chain_" + i + "(x INT,y INT)");
            }
            execute("INSERT INTO lp_emit_chain_0 VALUES(0,2)");
            execute("INSERT INTO lp_emit_chain_1 VALUES(2,3)");
            execute("INSERT INTO lp_emit_chain_2 VALUES(0,0)");
            execute("INSERT INTO lp_emit_chain_3 VALUES(3,0)");
            // A one-level emitted queue drops the equality connecting t1.y to
            // t2.x, which would return an invalid tuple.
            assertRows("SELECT t0.x FROM lp_emit_chain_0 t0 CROSS JOIN lp_emit_chain_1 t1 CROSS JOIN lp_emit_chain_2 t2 "
                    + "CROSS JOIN lp_emit_chain_3 t3 WHERE t1.x=t0.y AND t3.x=t1.y AND t1.y=t2.x "
                    + "AND t2.x=t3.y AND t3.y=t0.x AND t3.y=t2.y", false, "x\n");
        });
    }

    @Test
    public void testRightAndFullJoinsOfLaterCommaGroupKeepKeyedEarlierGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (x INT)");
            execute("INSERT INTO l VALUES (10), (20)");
            execute("CREATE TABLE m (x INT, id INT)");
            execute("INSERT INTO m VALUES (10, 1), (20, 1)");
            execute("CREATE TABLE c (id INT)");
            execute("INSERT INTO c VALUES (1), (2)");
            execute("CREATE TABLE d (id INT)");
            execute("INSERT INTO d VALUES (0), (2), (3)");
            assertQuery("SELECT l.x, m.id mid, c.id cid, d.id did FROM l JOIN m ON m.x = l.x, c RIGHT JOIN d ON d.id = c.id ORDER BY 1, 4")
                    .noLeakCheck()
                    .returns("""
                            x	mid	cid	did
                            10	1	null	0
                            10	1	2	2
                            10	1	null	3
                            20	1	null	0
                            20	1	2	2
                            20	1	null	3
                            """);
            assertQuery("SELECT l.x, c.id cid, d.id did FROM l JOIN m ON m.x = l.x, c RIGHT JOIN d ON d.id > c.id ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .returns("""
                            x	cid	did
                            10	null	0
                            10	1	2
                            10	1	3
                            10	2	3
                            20	null	0
                            20	1	2
                            20	1	3
                            20	2	3
                            """);
            assertQuery("SELECT l.x, c.id cid, d.id did FROM l JOIN m ON m.x = l.x, c FULL JOIN d ON d.id = c.id ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .returns("""
                            x	cid	did
                            10	null	0
                            10	null	3
                            10	1	null
                            10	2	2
                            20	null	0
                            20	null	3
                            20	1	null
                            20	2	2
                            """);
            assertQuery("SELECT l.x, c.id cid, d.id did FROM l JOIN m ON m.x = l.x, c RIGHT JOIN d ON d.id = c.id WHERE l.x = 10 ORDER BY 3")
                    .noLeakCheck()
                    .returns("""
                            x	cid	did
                            10	null	0
                            10	2	2
                            10	null	3
                            """);
        });
    }

    @Test
    public void testRightJoinOfLaterCommaGroupCrossJoinsFirstInput() throws Exception {
        assertMemoryLeak(() -> {
            createOrderTables();
            assertQuery("SELECT a.v, b.w, d.id FROM a, b RIGHT JOIN d ON b.id = d.id ORDER BY 1, 3")
                    .noLeakCheck()
                    .returns("""
                            v\tw\tid
                            1\t10\t1
                            1\tnull\t3
                            2\t10\t1
                            2\tnull\t3
                            """);
            assertQuery("SELECT * FROM a, b RIGHT JOIN d ON b.id = d.id")
                    .noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Hash Right Join")
                    .assertsPlanContaining("Cross Join");
        });
    }

    @Test
    public void testSpliceJoinOfLaterCommaGroupNullExtendsItsOwnGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE b (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE c (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (1, '2024-01-01T00:00:01'), (2, '2024-01-01T00:00:02')");
            execute("INSERT INTO b VALUES (10, '2024-01-01T00:00:01'), (30, '2024-01-01T00:00:03')");
            execute("INSERT INTO c VALUES (20, '2024-01-01T00:00:02')");
            final String expected = """
                    ak	bk	ck
                    1	10	null
                    1	10	20
                    1	30	20
                    2	10	null
                    2	10	20
                    2	30	20
                    """;
            assertQuery("SELECT a.k ak, b.k bk, c.k ck FROM a, b SPLICE JOIN c ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [ak, bk, ck]
                                SelectedRecord
                                    Cross Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        Splice Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: c
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Sort                 |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Cross Join       |       |       1 |
                            |  3 |     ├─Table Scan     | a     |       1 |
                            |  4 |     └─Build          |       |       1 |
                            |  5 |       └─Splice Join  |       |       1 |
                            |  6 |         ├─Table Scan | b     |       1 |
                            |  7 |         └─Table Scan | c     |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [ak, bk, ck]
                              1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck]
                            """)
                    .returns(expected);
            assertQuery("SELECT a.k ak, bk, ck FROM a CROSS JOIN (SELECT b.k bk, c.k ck FROM b SPLICE JOIN c) ORDER BY 1, 2, 3")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    @Test
    public void testThreeAndFourSourceKeysForwardReferencesAndShorthand() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String batch3Chain = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Hash Join workers: 1
                              condition: b.k = c.k
                                Hash Join workers: 1
                                  condition: a.k = b.k
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_b workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                    """;
            final String batch3Star = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Hash Join workers: 1
                              condition: a.k = c.k
                                Hash Join workers: 1
                                  condition: a.k = b.k
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_b workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                    """;
            final String batch4Chain = """
                    Sort workers: 1
                      keys: [aid, bid, cid, did]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                            Hash Join workers: 1
                              condition: c.k = d.k
                                Hash Join workers: 1
                                  condition: b.k = c.k
                                    Hash Join workers: 1
                                      condition: a.k = b.k
                                        Table Scan table: lp_multi_a workers: 1
                                        Hash Build workers: 1
                                            Table Scan table: lp_multi_b workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_c workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_d workers: 1
                    """;
            final String batch3Sym = """
                    Sort workers: 1
                      keys: [aid, bid, cid]
                        Projection workers: 1
                          columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                            Hash Join workers: 1
                              condition: b.s = c.s
                                Hash Join workers: 1
                                  condition: a.s = b.s
                                    Table Scan table: lp_multi_a workers: 1
                                    Hash Build workers: 1
                                        Table Scan table: lp_multi_b workers: 1
                                Hash Build workers: 1
                                    Table Scan table: lp_multi_c workers: 1
                    """;
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                                + "JOIN lp_multi_c c ON b.k=c.k ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: c.k=b.k
                                            Hash Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Chain);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=c.k "
                                + "JOIN lp_multi_c c ON a.k=b.k ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: c.k=a.k
                                            Hash Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Star);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON(k) "
                                + "JOIN lp_multi_c c ON(k) ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: c.k=a.k
                                            Hash Join Light
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Star);
                assertRows("SELECT a.id aid,b.id bid,c.id cid,d.id did FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                                + "JOIN lp_multi_c c ON b.k=c.k JOIN lp_multi_d d ON c.k=d.k ORDER BY aid,bid,cid,did", false,
                        """
                                aid	bid	cid	did
                                1	11	21	31
                                2	12	22	32
                                3	13	23	33
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid, did]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: d.k=c.k
                                            Hash Join Light
                                              condition: c.k=b.k
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_d
                                """,
                        batch4Chain);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.s=b.s "
                                + "JOIN lp_multi_c c ON b.s=c.s ORDER BY aid,bid,cid", false,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join Light
                                          condition: c.s=b.s
                                          symbolKeyJoin: true
                                            Hash Join Light
                                              condition: b.s=a.s
                                              symbolKeyJoin: true
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Sym);
            }
            {
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                                + "JOIN lp_multi_c c ON b.k=c.k ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join
                                          condition: c.k=b.k
                                            Hash Join
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Chain);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.k=c.k "
                                + "JOIN lp_multi_c c ON a.k=b.k ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join
                                          condition: c.k=a.k
                                            Hash Join
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Star);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON(k) "
                                + "JOIN lp_multi_c c ON(k) ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join
                                          condition: c.k=a.k
                                            Hash Join
                                              condition: b.k=a.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Star);
                assertRows("SELECT a.id aid,b.id bid,c.id cid,d.id did FROM lp_multi_a a JOIN lp_multi_b b ON a.k=b.k "
                                + "JOIN lp_multi_c c ON b.k=c.k JOIN lp_multi_d d ON c.k=d.k ORDER BY aid,bid,cid,did", true,
                        """
                                aid	bid	cid	did
                                1	11	21	31
                                2	12	22	32
                                3	13	23	33
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid, did]
                                    SelectedRecord
                                        Hash Join
                                          condition: d.k=c.k
                                            Hash Join
                                              condition: c.k=b.k
                                                Hash Join
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: lp_multi_b
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_c
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_d
                                """,
                        batch4Chain);
                assertRows("SELECT a.id aid,b.id bid,c.id cid FROM lp_multi_a a JOIN lp_multi_b b ON a.s=b.s "
                                + "JOIN lp_multi_c c ON b.s=c.s ORDER BY aid,bid,cid", true,
                        """
                                aid	bid	cid
                                1	11	21
                                2	12	22
                                3	13	23
                                """,
                        """
                                Encode sort
                                  keys: [aid, bid, cid]
                                    SelectedRecord
                                        Hash Join
                                          condition: c.s=b.s
                                          symbolKeyJoin: true
                                            Hash Join
                                              condition: b.s=a.s
                                              symbolKeyJoin: true
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_a
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: lp_multi_b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_multi_c
                                """,
                        batch3Sym);
            }
        });
    }

    @Test
    public void testThreeCommaGroupsMixInnerLeftAndRightJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("INSERT INTO b VALUES (1), (3)");
            execute("INSERT INTO c VALUES (1), (4)");
            execute("INSERT INTO d VALUES (1), (5)");
            final String expected = """
                    ak	bk	ck	dk	d2k	b2k
                    1	1	1	1	null	3
                    1	1	1	1	1	1
                    1	1	4	null	null	3
                    1	1	4	null	1	1
                    """;
            assertQuery("SELECT a.k ak, b.k bk, c.k ck, d.k dk, d2.k d2k, b2.k b2k "
                    + "FROM a JOIN b ON a.k = b.k, c LEFT JOIN d ON c.k = d.k, d d2 RIGHT JOIN b b2 ON d2.k = b2.k ORDER BY 1, 2, 3, 4, 5")
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [ak, bk, ck, dk, d2k]
                                SelectedRecord
                                    Cross Join
                                        Hash Left Outer Join Light
                                          condition: d.k=c.k
                                            Cross Join
                                                Hash Join Light
                                                  condition: b.k=a.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                    Hash
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: b
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                                        Materialize
                                            Hash Right Outer Join Light
                                              condition: b2.k=d2.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: b
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------------
                            |  Id | Operation                | Table | Workers |
                            ----------------------------------------------------
                            |   0 | Sort                     |       |       1 |
                            |   1 | └─Projection             |       |       1 |
                            |   2 |   └─Cross Join           |       |       1 |
                            |*  3 |     ├─Hash Left Join     |       |       1 |
                            |   4 |     │ ├─Cross Join       |       |       1 |
                            |*  5 |     │ │ ├─Hash Join      |       |       1 |
                            |   6 |     │ │ │ ├─Table Scan   | a     |       1 |
                            |   7 |     │ │ │ └─Hash Build   |       |       1 |
                            |   8 |     │ │ │   └─Table Scan | b     |       1 |
                            |   9 |     │ │ └─Build          |       |       1 |
                            |  10 |     │ │   └─Table Scan   | c     |       1 |
                            |  11 |     │ └─Hash Build       |       |       1 |
                            |  12 |     │   └─Table Scan     | d     |       1 |
                            |  13 |     └─Build              |       |       1 |
                            |* 14 |       └─Hash Right Join  |       |       1 |
                            |  15 |         ├─Table Scan     | d     |       1 |
                            |  16 |         └─Hash Build     |       |       1 |
                            |  17 |           └─Table Scan   | b     |       1 |
                            ----------------------------------------------------
                            
                               0 - keys: [ak, bk, ck, dk, d2k]
                               1 - columns: [a.k AS ak, b.k AS bk, c.k AS ck, d.k AS dk, d2.k AS d2k, b2.k AS b2k]
                               3 - condition: c.k = d.k
                               5 - condition: a.k = b.k
                              14 - condition: d2.k = b2.k
                            """)
                    .returns(expected);
            assertQuery("SELECT ak, bk, ck, dk, d2k, b2k FROM (SELECT a.k ak, b.k bk FROM a JOIN b ON a.k = b.k) "
                    + "CROSS JOIN (SELECT c.k ck, d.k dk FROM c LEFT JOIN d ON c.k = d.k) "
                    + "CROSS JOIN (SELECT d2.k d2k, b2.k b2k FROM d d2 RIGHT JOIN b b2 ON d2.k = b2.k) ORDER BY 1, 2, 3, 4, 5")
                    .noLeakCheck()
                    .returns(expected);
        });
    }

    private static void createOrderTables() throws Exception {
        execute("CREATE TABLE a (id INT, v INT, ats TIMESTAMP) TIMESTAMP(ats) PARTITION BY DAY");
        execute("CREATE TABLE b (id INT, w INT, bts TIMESTAMP) TIMESTAMP(bts) PARTITION BY DAY");
        execute("CREATE TABLE c (id INT, w INT, u INT, cts TIMESTAMP) TIMESTAMP(cts) PARTITION BY DAY");
        execute("CREATE TABLE d (id INT, dts TIMESTAMP) TIMESTAMP(dts) PARTITION BY DAY");
        execute("CREATE TABLE p (x INT)");
        execute("INSERT INTO p VALUES (1), (2)");
        execute("""
                INSERT INTO a VALUES
                    (7, 1, '2024-01-01T00:00:03.000000Z'),
                    (8, 2, '2024-01-01T00:00:04.000000Z')
                """);
        execute("""
                INSERT INTO b VALUES
                    (1, 10, '2024-01-01T00:00:01.000000Z'),
                    (2, 20, '2024-01-01T00:00:02.000000Z')
                """);
        execute("""
                INSERT INTO c VALUES
                    (1, 10, 100, '2024-01-01T00:00:05.000000Z'),
                    (2, 20, 200, '2024-01-01T00:00:06.000000Z')
                """);
        execute("""
                INSERT INTO d VALUES
                    (1, '2024-01-01T00:00:07.000000Z'),
                    (3, '2024-01-01T00:00:08.000000Z')
                """);
    }

    private void assertCommaGroups(String left, String right, String where, boolean isSizeKnown, String plan, String batchPlan, String expected) throws Exception {
        assertQuery("SELECT a.k ak, b.k bk, c.k ck, d.k dk FROM a " + left + " JOIN b ON a.k = b.k, c " + right + " JOIN d ON c.k = d.k"
                + where + " ORDER BY 1, 2, 3, 4")
                .noLeakCheck()
                .expectSize(isSizeKnown)
                .withPlan(plan)
                .withBatchPlan(batchPlan)
                .returns(expected);
        assertQuery("SELECT ak, bk, ck, dk FROM (SELECT a.k ak, b.k bk FROM a " + left + " JOIN b ON a.k = b.k) "
                + "CROSS JOIN (SELECT c.k ck, d.k dk FROM c " + right + " JOIN d ON c.k = d.k)"
                + where.replace("a.k", "ak").replace("b.k", "bk").replace("c.k", "ck").replace("d.k", "dk") + " ORDER BY 1, 2, 3, 4")
                .noLeakCheck()
                .expectSize(isSizeKnown)
                .returns(expected);
    }

    private void assertRows(String sql, boolean isFullFat, String expected) throws Exception {
        assertRows(sql, isFullFat, expected, null, null);
    }

    private void assertRows(String sql, boolean isFullFat, String expected, String expectedPlan, String expectedBatchPlan) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                if (isBatchEngine()) {
                    if (expectedBatchPlan != null) {
                        TestUtils.assertEquals(expectedBatchPlan, planText(factory));
                    }
                } else if (expectedPlan != null) {
                    TestUtils.assertEquals(JitUtil.isJitSupported() ? expectedPlan : expectedPlan.replace("Async JIT", "Async"), planText(factory));
                }
            }
        }
    }

    private void createCommaGroupTables() throws Exception {
        execute("CREATE TABLE a (x INT)");
        execute("CREATE TABLE b (x INT)");
        execute("CREATE TABLE c (x INT)");
        execute("CREATE TABLE d (x INT)");
        execute("CREATE TABLE p (px INT)");
        execute("CREATE TABLE q (px INT)");
        execute("INSERT INTO a VALUES (1), (2)");
        execute("INSERT INTO b VALUES (1), (3)");
        execute("INSERT INTO c VALUES (1), (2), (4)");
        execute("INSERT INTO d VALUES (2), (5)");
        execute("INSERT INTO p VALUES (1), (2)");
        execute("INSERT INTO q VALUES (1), (5)");
    }

    private void createRows() throws Exception {
        final ObjList<String> names = new ObjList<>();
        names.add("a");
        names.add("b");
        names.add("c");
        names.add("d");
        for (int i = 0; i < names.size(); i++) {
            final String name = "lp_multi_" + names.getQuick(i);
            final int base = 10 * i;
            execute("CREATE TABLE " + name + "(id INT,k INT,v INT,s SYMBOL,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO " + name + " VALUES(" + (base + 1) + ",1," + (10 + i) + ",'one','2020-01-01'),("
                    + (base + 2) + ",2," + (20 + i) + ",'two','2020-01-02'),(" + (base + 3) + ",null,null,null,'2020-01-03')");
        }
    }
}
