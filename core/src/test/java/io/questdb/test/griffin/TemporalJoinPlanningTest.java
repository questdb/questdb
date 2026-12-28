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
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.PlanShape.assertPlanned;

public class TemporalJoinPlanningTest extends AbstractCairoTest {
    @Test
    public void testHorizonProjectionOwnsPhysicalChoiceBeforeOutputPruning() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hm (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE hs (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hm VALUES ('2026-01-01', 2), ('2026-01-01', 2), ('2026-01-01T00:00:01', 3)");
            final String from = " FROM hm a HORIZON JOIN hs b LIST (0s, 1s) AS h";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                assertPlanned(engine, sqlExecutionContext, "SELECT h.offset" + from, HorizonJoinPlan.class, horizon -> {
                    Assert.assertEquals(HorizonJoinPlan.Consumer.PROJECTION, horizon.getConsumer());
                    Assert.assertEquals(isParallel ? HorizonJoinPlan.Algorithm.PARALLEL : HorizonJoinPlan.Algorithm.SERIAL, horizon.getAlgorithm());
                    Assert.assertEquals(PhysicalProperties.Capability.NO, PhysicalProperties.supportsRandomAccess(horizon));
                    Assert.assertEquals(PhysicalProperties.ScanDirection.FORWARD, PhysicalProperties.scanDirection(horizon));
                    Assert.assertEquals(horizon.getMaster().getOutput().getTimestampIndex(), horizon.getOutput().getTimestampIndex());
                });
                assertPlanned(engine, sqlExecutionContext, "SELECT h.offset" + from + " WHERE a.k > 1", HorizonJoinPlan.class,
                        horizon -> Assert.assertEquals(isParallel ? HorizonJoinPlan.Algorithm.PARALLEL_STOLEN_FILTER
                                : HorizonJoinPlan.Algorithm.SERIAL, horizon.getAlgorithm()));
                assertPlanned(engine, sqlExecutionContext, "SELECT count() FROM (SELECT h.offset" + from + ")", AggregatePlan.class,
                        aggregate -> {
                            if (isBatchEngine()) {
                                // BATCH output pruning elides the empty intermediate ProjectPlan when count() reads zero columns.
                                Assert.assertTrue(
                                        aggregate.getChild() instanceof HorizonJoinPlan
                                                || aggregate.getChild() instanceof ProjectPlan project && project.getChild() instanceof HorizonJoinPlan
                                );
                            } else {
                                Assert.assertTrue(aggregate.getChild() instanceof ProjectPlan project && project.getChild() instanceof HorizonJoinPlan);
                            }
                        });
                assertQuery("SELECT count() FROM (SELECT h.offset" + from + ")").noRandomAccess().expectSize().returns("count\n6\n");
                assertPlanned(engine, sqlExecutionContext, "SELECT DISTINCT h.offset" + from, AggregatePlan.class, aggregate -> {
                    Assert.assertTrue(aggregate.getChild() instanceof HorizonJoinPlan horizon && horizon.getConsumer() == HorizonJoinPlan.Consumer.AGGREGATE
                            && horizon.getAlgorithm() == null);
                    Assert.assertEquals(1, aggregate.getGroupingExpressions().size());
                    Assert.assertEquals(0, aggregate.getAggregates().size());
                    Assert.assertEquals(isParallel ? AggregatePlan.Algorithm.PARALLEL : AggregatePlan.Algorithm.SERIAL, aggregate.getAlgorithm());
                });
                assertQuery("SELECT count() FROM (SELECT DISTINCT h.offset" + from + ")").noRandomAccess().expectSize().returns("count\n2\n");
                assertPlanned(engine, sqlExecutionContext, "SELECT count() FROM (SELECT h.offset, avg(b.v)" + from + ")",
                        HorizonJoinPlan.class, horizon -> {
                            Assert.assertEquals(HorizonJoinPlan.Consumer.AGGREGATE, horizon.getConsumer());
                            Assert.assertNull(horizon.getAlgorithm());
                        });
                assertQuery("SELECT count() FROM (SELECT h.offset, avg(b.v)" + from + ")").noRandomAccess().expectSize().returns("count\n2\n");
                assertQuery("SELECT count() FROM (SELECT h.offset" + from + " GROUP BY h.offset)").noRandomAccess().expectSize().returns("count\n2\n");
                // The random values vary, but the alias must read the owner's same evaluation, so
                // the final count is deterministic and supports every returns() cursor cross-check.
                assertQuery("SELECT count() FROM (SELECT rnd_long() AS r, r AS copied" + from + ") WHERE r != copied")
                        .noRandomAccess().expectSize().returns("count\n0\n");
            }
        });
    }

    @Test
    public void testHorizonTimestampAliasPreference() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hm (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE hs (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hm VALUES ('2026-01-01', 2)");
            final String from = " FROM hm a HORIZON JOIN hs b LIST (0s) AS h";
            // Cursor columns wrap the horizon in a JoinPlan before wildcard binding.
            assertQuery("SELECT count() FROM (SELECT a.*, pg_database() AS db" + from + ")")
                    .noRandomAccess().expectSize().returns("count\n1\n");
            final String duplicate = "SELECT count() FROM (SELECT *, pg_database() AS db" + from + ")";
            assertQuery(duplicate).fails(duplicate.indexOf("db FROM"), "Duplicate column [name=db]");
            final String expected = "x\ty\toffset\n2026-01-01T00:00:00.000000Z\t2026-01-01T00:00:00.000000Z\t0\n";
            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                // Exact source spelling wins; without one the first resolved reference wins.
                assertQuery("SELECT A.TS x, a.ts y, h.offset" + from).noRandomAccess().expectSize().timestamp("y").returns(expected);
                assertQuery("SELECT a.ts x, A.TS y, h.offset" + from).noRandomAccess().expectSize().timestamp("x").returns(expected);
                assertQuery("SELECT A.TS x, A.TS y, h.offset + 0 AS offset" + from).noRandomAccess().expectSize().timestamp("x").returns(expected);
                assertPlanned(engine, sqlExecutionContext, "SELECT *, A.TS z" + from, ProjectPlan.class,
                        project -> Assert.assertEquals(0, project.getOutput().getTimestampIndex()));
            }
        });
    }

    @Test
    public void testDerivedHiddenTimestampsPreserveVisibleScope() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.*,r.* FROM (SELECT id,k FROM lp_tc_m) l ASOF JOIN (SELECT id,k FROM lp_tc_s) r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            id	k	id1	k1
                            1	1	11	1
                            2	1	11	1
                            3	2	12	2
                            4	3	null	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k FROM (SELECT id,k FROM lp_tc_m)) l LT JOIN (SELECT id,k FROM lp_tc_s) r ON(k)",
                    false,
                    "Lt Join Light",
                    null,
                    """
                            lid	rid
                            1	10
                            2	11
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.* FROM (SELECT k ts,id FROM lp_tc_m) l ASOF JOIN lp_tc_s r ON l.ts=r.k",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            ts	id
                            1	1
                            1	2
                            2	3
                            3	4
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k FROM lp_tc_m LIMIT 3) l ASOF JOIN (SELECT id,k FROM lp_tc_s LIMIT 3) r ON(k)",
                    false,
                    "AsOf Join Light",
                    null,
                    "Asof Join Sweep",
                    null,
                    """
                            lid	rid
                            1	11
                            2	11
                            3	12
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k FROM lp_tc_m WHERE id IN(1,2,4)) l ASOF JOIN (SELECT id,k FROM lp_tc_s WHERE id IN(10,11,13)) r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            2	11
                            4	null
                            """
            );
            assertQuery("SELECT l.ts FROM (SELECT id,k FROM lp_tc_m) l ASOF JOIN lp_tc_s r ON(k)").noLeakCheck().fails(7, "Invalid column: l.ts");
            assertQuery("SELECT l.\"\" FROM (SELECT id,k FROM lp_tc_m) l ASOF JOIN lp_tc_s r ON(k)").noLeakCheck().fails(9, "'*' or column name expected");
            assertQuery("SELECT l.id FROM (SELECT id+1 id,k FROM lp_tc_m) l ASOF JOIN lp_tc_s r ON(k)").noLeakCheck().fails(51, "left side of time series join has no timestamp");
        });
    }

    @Test
    public void testEmptyInputsAndTemporalCardinality() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN (SELECT * FROM lp_tc_s WHERE false) r ON(k)",
                    false,
                    null,
                    null,
                    """
                            lid	rid
                            1	null
                            2	null
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_tc_m WHERE false) l LT JOIN lp_tc_s r ON(k)",
                    false,
                    null,
                    null,
                    "lid\trid\n"
            );
            assertJoin(
                    "SELECT count() FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k)",
                    false,
                    "Count",
                    null,
                    """
                            count
                            4
                            """
            );
            assertJoin(
                    "SELECT count() FROM lp_tc_m l LT JOIN lp_tc_s r",
                    true,
                    "Count",
                    null,
                    """
                            count
                            4
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r ON(k) ORDER BY lid DESC LIMIT 2",
                    false,
                    "Lt Join Light",
                    null,
                    """
                            lid	rid
                            4	null
                            3	12
                            """
            );
        });
    }

    @Test
    public void testFactoriesSurviveReuseFailureAndCompilerClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN "
                    + "(SELECT * FROM lp_tc_s WHERE id IN(10,11,13)) r ON(k) WHERE l.id IN(1,2,4)";
            RecordCursorFactory retained = null;
            RecordCursorFactory explain = null;
            final String expected = """
                    lid	rid
                    1	11
                    2	11
                    4	null
                    """;
            final String expectedPlan;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, expected);
                }
                try {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    explain = compiler.compile("EXPLAIN " + sql, sqlExecutionContext).getRecordCursorFactory();
                    expectedPlan = printFactory(explain);
                    try (RecordCursorFactory ignored = compiler.compile("SELECT l.id FROM lp_tc_m l ASOF JOIN "
                            + "(SELECT * FROM lp_tc_s WHERE id IN(10,11,13)) r ON(k) "
                            + "WHERE l.id IN(1,2) AND missing>0", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail("invalid column must fail after prepared IN predicates");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: missing");
                    }
                    try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM lp_tc_m", sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals("count\n4\n", printFactory(factory));
                    }
                    compiler.clear();
                } catch (Throwable th) {
                    Misc.free(retained, th);
                    Misc.free(explain, th);
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained; RecordCursorFactory plan = explain) {
                assertRowsOnly(factory, expected);
                assertRowsOnly(factory, expected);
                TestUtils.assertEquals(expectedPlan, printFactory(plan));
            }
        });
    }

    @Test
    public void testKeyedAndUnkeyedNativeInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k)",
                    false,
                    "AsOf Join Fast",
                    """
                            SelectedRecord
                                AsOf Join Fast
                                  condition: r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Asof Join Frame Lookup",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Asof Join Frame Lookup workers: 1
                                  condition: l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	11
                            2	11
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r ON(k)",
                    false,
                    "Lt Join Light",
                    """
                            SelectedRecord
                                Lt Join Light
                                  condition: r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Lt Join Frame Lookup",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Lt Join Frame Lookup workers: 1
                                  condition: l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	10
                            2	11
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r",
                    false,
                    "AsOf Join Fast",
                    """
                            SelectedRecord
                                AsOf Join Fast
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Asof Join Frame Lookup",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Asof Join Frame Lookup workers: 1
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            4	13
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r",
                    false,
                    "Lt Join Fast",
                    """
                            SelectedRecord
                                Lt Join Fast
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Lt Join Frame Lookup",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Lt Join Frame Lookup workers: 1
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	10
                            2	11
                            3	13
                            4	13
                            """
            );
            assertJoin(
                    "SELECT * FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k)",
                    true,
                    "AsOf Join",
                    null,
                    """
                            id	k	v	sym	ts	id1	k1	v1	sym1	ts1
                            1	1	5	A	2020-01-01T00:00:01.000000Z	11	1	20	A	2020-01-01T00:00:01.000000Z
                            2	1	6	A	2020-01-01T00:00:02.000000Z	11	1	20	A	2020-01-01T00:00:01.000000Z
                            3	2	7	B	2020-01-01T00:00:03.000000Z	12	2	30	B	2020-01-01T00:00:02.000000Z
                            4	3	8	C	2020-01-01T00:00:04.000000Z	null	null	null	\t
                            """
            );
            assertJoin(
                    "SELECT * FROM lp_tc_m l LT JOIN lp_tc_s r ON(k)",
                    true,
                    "Lt Join",
                    null,
                    """
                            id	k	v	sym	ts	id1	k1	v1	sym1	ts1
                            1	1	5	A	2020-01-01T00:00:01.000000Z	10	1	10	A	2020-01-01T00:00:00.500000Z
                            2	1	6	A	2020-01-01T00:00:02.000000Z	11	1	20	A	2020-01-01T00:00:01.000000Z
                            3	2	7	B	2020-01-01T00:00:03.000000Z	12	2	30	B	2020-01-01T00:00:02.000000Z
                            4	3	8	C	2020-01-01T00:00:04.000000Z	null	null	null	\t
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid,r.sym FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(sym)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid	sym
                            1	11	A
                            2	11	A
                            3	12	B
                            4	null\t
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid,r.sym FROM lp_tc_m l LT JOIN lp_tc_s r ON(sym)",
                    true,
                    "Lt Join",
                    null,
                    """
                            lid	rid	sym
                            1	10	A
                            2	11	A
                            3	12	B
                            4	null\t
                            """
            );
        });
    }

    @Test
    public void testSpliceDerivedTimestampsAndMixedPrecision() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.*,r.* FROM (SELECT id,k FROM lp_tc_m) l SPLICE JOIN (SELECT id,k FROM lp_tc_s) r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            id	k	id1	k1
                            null	null	10	1
                            1	1	11	1
                            null	null	12	2
                            2	1	11	1
                            2	1	13	1
                            3	2	12	2
                            4	3	null	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k FROM lp_tc_m LIMIT 3) l SPLICE JOIN (SELECT id,k FROM lp_tc_s LIMIT 3) r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	11
                            3	12
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k,ts mt FROM lp_tc_m) l TIMESTAMP(mt) SPLICE JOIN (SELECT id,k,ts rt FROM lp_tc_s) r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	11
                            2	13
                            3	12
                            4	null
                            """
            );
            execute("CREATE TABLE lp_tc_ns(id INT,k INT,ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_tc_ns VALUES(10,1,'2020-01-01T00:00:00.999999999Z'),(11,1,'2020-01-01T00:00:02.000000001Z')");
            assertJoin(
                    "SELECT l.id lid,r.id rid,l.ts,r.ts FROM lp_tc_m l SPLICE JOIN lp_tc_ns r",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_ns
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid, l.ts, r.ts AS ts1]
                                Splice Join workers: 1
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_ns workers: 1
                            """,
                    """
                            lid	rid	ts	ts1
                            null	10		2020-01-01T00:00:00.999999999Z
                            1	10	2020-01-01T00:00:01.000000Z	2020-01-01T00:00:00.999999999Z
                            2	10	2020-01-01T00:00:02.000000Z	2020-01-01T00:00:00.999999999Z
                            2	11	2020-01-01T00:00:02.000000Z	2020-01-01T00:00:02.000000001Z
                            3	11	2020-01-01T00:00:03.000000Z	2020-01-01T00:00:02.000000001Z
                            4	11	2020-01-01T00:00:04.000000Z	2020-01-01T00:00:02.000000001Z
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_ns r ON(k)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_ns
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_ns workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	10
                            2	10
                            2	11
                            3	null
                            4	null
                            """
            );
            assertQuery("SELECT l.ts FROM (SELECT id,k FROM lp_tc_m) l SPLICE JOIN lp_tc_s r ON(k)").noLeakCheck().fails(7, "Invalid column: l.ts");
        });
    }

    @Test
    public void testSpliceEmptyInputsAndCardinality() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN (SELECT * FROM lp_tc_s WHERE false) r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            1	null
                            2	null
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_tc_m WHERE false) l SPLICE JOIN lp_tc_s r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            null	10
                            null	11
                            null	12
                            null	13
                            """
            );
            assertJoin(
                    "SELECT count() FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k)",
                    false,
                    "Count",
                    null,
                    """
                            count
                            7
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) ORDER BY lid,rid LIMIT 2",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            null	10
                            null	12
                            """
            );
        });
    }

    @Test
    public void testSpliceFactorySurvivesCompilerFailureAndClose() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) "
                    + "WHERE l.id IN(1,2,4) OR r.id IN(10,11,13)";
            RecordCursorFactory retained = null;
            final String expected = """
                    lid	rid
                    null	10
                    1	11
                    2	11
                    2	13
                    4	null
                    """;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, expected);
                }
                try {
                    retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT l.id FROM "
                                    + "(SELECT * FROM lp_tc_m WHERE id IN(1,2)) l SPLICE JOIN lp_tc_s r ON l.v<r.v",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail("SPLICE residual must fail after input generation");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "unsupported SPLICE join expression");
                    }
                    try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM lp_tc_m", sqlExecutionContext).getRecordCursorFactory()) {
                        TestUtils.assertEquals("count\n4\n", printFactory(factory));
                    }
                    compiler.clear();
                } catch (Throwable th) {
                    Misc.free(retained, th);
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained) {
                assertRowsOnly(factory, expected);
            }
        });
    }

    @Test
    public void testSpliceKeysAndTimestampEquality() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	11
                            2	13
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            2	12
                            2	13
                            3	13
                            4	13
                            """
            );
            assertJoin(
                    "SELECT * FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(ts)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id, l.k, l.v, l.sym, l.ts, r.id AS id1, r.k AS k1, r.v AS v1, r.sym AS sym1, r.ts AS ts1]
                                Splice Join workers: 1
                                  condition: l.ts = r.ts
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            id	k	v	sym	ts	id1	k1	v1	sym1	ts1
                            null	null	null			10	1	10	A	2020-01-01T00:00:00.500000Z
                            1	1	5	A	2020-01-01T00:00:01.000000Z	11	1	20	A	2020-01-01T00:00:01.000000Z
                            2	1	6	A	2020-01-01T00:00:02.000000Z	12	2	30	B	2020-01-01T00:00:02.000000Z
                            null	null	null			13	1	40	A	2020-01-01T00:00:02.500000Z
                            3	2	7	B	2020-01-01T00:00:03.000000Z	null	null	null	\t
                            4	3	8	C	2020-01-01T00:00:04.000000Z	null	null	null	\t
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k,ts)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.ts=l.ts and r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.ts = r.ts AND l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	null
                            null	13
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON l.k=r.k AND l.ts=r.ts",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.k=l.k and r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.k = r.k AND l.ts = r.ts
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	null
                            null	13
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON l.k=r.k AND l.ts=r.ts AND r.k=l.k",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.k=l.k and r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.k = r.k AND l.ts = r.ts
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	null
                            null	13
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid,l.sym,r.sym FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(sym)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.sym=l.sym
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid, l.sym, r.sym AS sym1]
                                Splice Join workers: 1
                                  condition: l.sym = r.sym
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid	sym	sym1
                            null	10		A
                            1	11	A	A
                            null	12		B
                            2	11	A	A
                            2	13	A	A
                            3	12	B	B
                            4	null	C\t
                            """
            );
        });
    }

    @Test
    public void testSpliceResidualOnDiagnostics() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String prefix = "SELECT l.id FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON ";
            assertQuery(prefix + "l.missing < r.id").noLeakCheck().fails(52, "Invalid column: missing");
            assertQuery(prefix + "l.missing = r.id+1").noLeakCheck().fails(52, "Invalid column: l.missing");
            assertQuery(prefix + "l.missing ~ r.sym").noLeakCheck().fails(52, "Invalid column: l.missing");
            assertQuery(prefix + "abs(l.missing) < r.id").noLeakCheck().fails(56, "Invalid column: missing");
            assertQuery(prefix + "r.missing_r < l.missing_l").noLeakCheck().fails(66, "Invalid column: missing_l");
            assertQuery(prefix + "l.missing_l < r.id AND r.missing_r = l.id+1").noLeakCheck().fails(75, "Invalid column: r.missing_r");
            assertQuery(prefix + "id = r.id+1").noLeakCheck().fails(52, "Ambiguous column [name=id]");
            assertQuery(prefix + "missing < r.id").noLeakCheck().fails(60, "unsupported SPLICE join expression [expr='missing < r.id']");
            assertQuery(prefix + "id < r.id").noLeakCheck().fails(55, "unsupported SPLICE join expression [expr='id < r.id']");
            assertQuery(prefix + "unknown.id < r.id").noLeakCheck().fails(63, "unsupported SPLICE join expression [expr='unknown.id < r.id']");
            assertQuery(prefix + "l.id < r.id AND l.id > r.id").noLeakCheck().fails(73, "unsupported SPLICE join expression [expr='l.id < r.id and l.id > r.id']");
            assertQuery(prefix + "l.id < r.id AND (l.id > r.id AND l.id != r.id)").noLeakCheck().fails(90, "unsupported SPLICE join expression [expr='l.id < r.id and l.id > r.id and l.id != r.id']");
            assertQuery(prefix + "l.id < r.id AND l.k=r.k AND l.id > r.id").noLeakCheck().fails(85, "unsupported SPLICE join expression [expr='l.id < r.id and l.id > r.id']");
        });
    }

    @Test
    public void testSpliceValidationOrderAndRecovery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE lp_tc_plain(id INT,k INT,v INT)");
            assertQuery("SELECT l.id FROM lp_tc_plain l SPLICE JOIN lp_tc_s r ON l.v<r.v").noLeakCheck().fails(31, "left side of time series join has no timestamp");
            assertQuery("SELECT l.id FROM lp_tc_m l SPLICE JOIN lp_tc_plain r ON l.v<r.v").noLeakCheck().fails(27, "right side of time series join has no timestamp");
            final String splice = "SELECT l.id FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k)";
            assertBatchSortsJoinSide(
                    "SELECT l.id FROM (SELECT * FROM lp_tc_m ORDER BY ts DESC) l SPLICE JOIN lp_tc_s r ON(k)",
                    60,
                    "left side of time series join doesn't have ASC timestamp order",
                    splice
            );
            assertBatchSortsJoinSide(
                    "SELECT l.id FROM lp_tc_m l SPLICE JOIN (SELECT * FROM lp_tc_s ORDER BY ts DESC) r ON(k)",
                    27,
                    "right side of time series join doesn't have ASC timestamp order",
                    splice
            );
            assertQuery("SELECT l.id FROM (SELECT * FROM lp_tc_m ORDER BY ts DESC) l SPLICE JOIN lp_tc_s r ON l.v<r.v").noLeakCheck().fails(88, "unsupported SPLICE join expression [expr='l.v < r.v']");
            assertQuery("SELECT l.id FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON l.v<r.v").noLeakCheck().fails(55, "unsupported SPLICE join expression [expr='l.v < r.v']");
            assertQuery("SELECT l.id FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON l.k=r.sym").noLeakCheck().fails(56, "join column type mismatch");
            if (!isBatchEngine()) {
                assertQuery(splice).noLeakCheck().fullFatJoins().fails(27, "splice join doesn't support full fat mode");
            } else {
                // the batch engine has no full-fat mode to refuse
                assertQuery(splice).noLeakCheck().fullFatJoins().noRandomAccess().returns("""
                        id
                        null
                        1
                        null
                        2
                        2
                        3
                        4
                        """);
            }
            assertQuery("SELECT l.id lid,r.id rid FROM (SELECT m.id,m.k,m.ts FROM lp_tc_m m ASOF JOIN lp_tc_s s ON(k)) l SPLICE JOIN lp_tc_s r ON(k)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("Splice Join", "Asof Join Frame Lookup")
                    .returns("""
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	11
                            2	13
                            3	12
                            4	null
                            """);
            assertQuery("SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN (SELECT m.id,m.k,m.ts FROM lp_tc_m m ASOF JOIN lp_tc_s s ON(k)) r ON(k)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("Splice Join", "Asof Join Frame Lookup")
                    .returns("""
                            lid	rid
                            1	1
                            2	2
                            3	3
                            4	4
                            """);
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k)",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Splice Join
                                  condition: r.k=l.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_m
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Splice Join workers: 1
                                  condition: l.k = r.k
                                    Table Scan table: lp_tc_m workers: 1
                                    Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            2	11
                            2	13
                            3	12
                            4	null
                            """
            );
        });
    }

    @Test
    public void testSpliceWhereStaysAfterBothInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) WHERE l.id=1",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Filter filter: l.id=1
                                    Splice Join
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Filter workers: 1
                                  filter: l.id = 1
                                    Splice Join workers: 1
                                      condition: l.k = r.k
                                        Table Scan table: lp_tc_m workers: 1
                                        Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	11
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) WHERE r.id=10",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Filter filter: r.id=10
                                    Splice Join
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Filter workers: 1
                                  filter: r.id = 10
                                    Splice Join workers: 1
                                      condition: l.k = r.k
                                        Table Scan table: lp_tc_m workers: 1
                                        Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) WHERE l.id=null OR r.id=null",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Filter filter: (l.id=null or r.id=null)
                                    Splice Join
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Filter workers: 1
                                  filter: l.id IS NULL OR r.id IS NULL
                                    Splice Join workers: 1
                                      condition: l.k = r.k
                                        Table Scan table: lp_tc_m workers: 1
                                        Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            null	10
                            null	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r WHERE l.k=r.k",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Filter filter: l.k=r.k
                                    Splice Join
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Filter workers: 1
                                  filter: l.k = r.k
                                    Splice Join workers: 1
                                        Table Scan table: lp_tc_m workers: 1
                                        Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            1	11
                            2	13
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k) WHERE l.ts>='2020-01-01T00:00:02Z'",
                    false,
                    "Splice Join",
                    """
                            SelectedRecord
                                Filter filter: l.ts>=2020-01-01T00:00:02.000000Z
                                    Splice Join
                                      condition: r.k=l.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_m
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: lp_tc_s
                            """,
                    "Splice Join",
                    """
                            Projection workers: 1
                              columns: [l.id AS lid, r.id AS rid]
                                Filter workers: 1
                                  filter: l.ts >= '2020-01-01T00:00:02Z'::TIMESTAMP
                                    Splice Join workers: 1
                                      condition: l.k = r.k
                                        Table Scan table: lp_tc_m workers: 1
                                        Table Scan table: lp_tc_s workers: 1
                            """,
                    """
                            lid	rid
                            2	11
                            2	13
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT * FROM (SELECT l.id lid,r.id rid FROM lp_tc_m l SPLICE JOIN lp_tc_s r ON(k)) WHERE lid=1",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            1	11
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_tc_m WHERE id=1) l SPLICE JOIN lp_tc_s r ON(k)",
                    false,
                    "Splice Join",
                    null,
                    """
                            lid	rid
                            null	10
                            1	11
                            null	12
                            1	13
                            """
            );
        });
    }

    @Test
    public void testTimeFrameScanRecordedOnStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_tfs_m (k SYMBOL, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lp_tfs_s (k SYMBOL INDEX, i INT, v INT, k2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_tfs_m VALUES ('a',1,1L),('b',2,3L),('a',1,4L),('c',3,5L)");
            execute("INSERT INTO lp_tfs_s VALUES ('b',2,20,'a',1L),('a',1,10,'b',2L),('a',1,11,'a',3L),('b',2,21,'b',4L)");
            final String join = " m.i, s.v FROM lp_tfs_m m ASOF JOIN lp_tfs_s s ON ";
            assertTimeFrameScan("SELECT" + join + "k", JoinInput.TimeFrameScan.FAST, "AsOf Join Fast");
            assertTimeFrameScan("SELECT /*+ asof_dense(m s) */" + join + "k", JoinInput.TimeFrameScan.DENSE_SINGLE_SYMBOL, "AsOf Join Dense Single Symbol");
            assertTimeFrameScan("SELECT /*+ asof_dense(m s) */" + join + "(i)", JoinInput.TimeFrameScan.DENSE, "AsOf Join Dense");
            assertTimeFrameScan("SELECT /*+ asof_index(m s) */" + join + "k", JoinInput.TimeFrameScan.INDEXED, "AsOf Join Indexed");
            assertTimeFrameScan("SELECT /*+ asof_index(m s) */" + join + "(i)", JoinInput.TimeFrameScan.FAST, "AsOf Join Fast");
            assertTimeFrameScan("SELECT /*+ asof_memoized(m s) */" + join + "k", JoinInput.TimeFrameScan.MEMOIZED, "AsOf Join Memoized");
            assertTimeFrameScan("SELECT /*+ asof_memoized_driveby(m s) */" + join + "k", JoinInput.TimeFrameScan.MEMOIZED_DRIVEBY, "AsOf Join Memoized");
            // A self-join on the same symbol column maps no symbol keys, also where a selection over the slave moves the
            // column; a self-join on another symbol column maps them.
            assertTimeFrameScan("SELECT /*+ asof_index(m s) */ m.i, s.v FROM lp_tfs_s m ASOF JOIN lp_tfs_s s ON k",
                    JoinInput.TimeFrameScan.FAST, "AsOf Join Fast");
            assertTimeFrameScan("SELECT /*+ asof_index(m s) */ m.i, s.v FROM lp_tfs_s m ASOF JOIN (SELECT ts, v, k FROM lp_tfs_s) s ON k",
                    JoinInput.TimeFrameScan.FAST, "AsOf Join Fast");
            assertTimeFrameScan("SELECT /*+ asof_index(m s) */ m.i, s.v FROM lp_tfs_s m ASOF JOIN lp_tfs_s s ON m.k2 = s.k",
                    JoinInput.TimeFrameScan.INDEXED, "AsOf Join Indexed");
            assertTimeFrameScan("SELECT m.i, s.v FROM lp_tfs_m m ASOF JOIN lp_tfs_s s", null, "AsOf Join Fast");
            assertTimeFrameScan("SELECT /*+ asof_linear(m s) */" + join + "k", null, "AsOf Join Light");
            assertTimeFrameScan("SELECT m.i, s.v FROM lp_tfs_m m LT JOIN lp_tfs_s s ON k", null, "Lt Join");
        });
    }

    @Test
    public void testTimestampAliasesAndExplicitDesignation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM (SELECT id,k,ts mt FROM lp_tc_m) l TIMESTAMP(mt) ASOF JOIN "
                            + "(SELECT id,k,ts rt FROM lp_tc_s) r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            2	11
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.*,r.id rid FROM (SELECT id,k,ts first,ts second FROM lp_tc_m) l ASOF JOIN lp_tc_s r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            id	k	first	second	rid
                            1	1	2020-01-01T00:00:01.000000Z	2020-01-01T00:00:01.000000Z	11
                            2	1	2020-01-01T00:00:02.000000Z	2020-01-01T00:00:02.000000Z	11
                            3	2	2020-01-01T00:00:03.000000Z	2020-01-01T00:00:03.000000Z	12
                            4	3	2020-01-01T00:00:04.000000Z	2020-01-01T00:00:04.000000Z	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(ts)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            2	12
                            3	13
                            4	13
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r ON(ts)",
                    false,
                    "Lt Join Fast",
                    null,
                    """
                            lid	rid
                            1	10
                            2	11
                            3	13
                            4	13
                            """
            );
        });
    }

    @Test
    public void testToleranceAndMixedTimestampPrecision() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 250000U",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            2	null
                            3	null
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r ON(k) TOLERANCE 1s",
                    true,
                    "Lt Join",
                    null,
                    """
                            lid	rid
                            1	10
                            2	11
                            3	12
                            4	null
                            """
            );
            execute("CREATE TABLE lp_tc_ns(id INT,k INT,ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_tc_ns VALUES(10,1,'2020-01-01T00:00:00.999999999Z'),(11,1,'2020-01-01T00:00:02.000000001Z')");
            assertJoin(
                    "SELECT l.id lid,r.id rid,r.ts FROM lp_tc_m l ASOF JOIN lp_tc_ns r ON(k) TOLERANCE 1n",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid	ts
                            1	10	2020-01-01T00:00:00.999999999Z
                            2	null\t
                            3	null\t
                            4	null\t
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid,r.ts FROM lp_tc_m l LT JOIN lp_tc_ns r ON(k) TOLERANCE 1n",
                    true,
                    "Lt Join",
                    null,
                    """
                            lid	rid	ts
                            1	10	2020-01-01T00:00:00.999999999Z
                            2	null\t
                            3	null\t
                            4	null\t
                            """
            );
        });
    }

    @Test
    public void testValidationOrderingAndCompilerRecovery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE lp_tc_plain(id INT,k INT)");
            assertQuery("SELECT l.id FROM lp_tc_plain l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 1y").noLeakCheck().fails(31, "left side of time series join has no timestamp");
            assertQuery("SELECT l.id FROM lp_tc_m l LT JOIN lp_tc_plain r ON(k) TOLERANCE 1y").noLeakCheck().fails(27, "right side of time series join has no timestamp");
            assertQuery("SELECT l.id FROM lp_tc_m l ASOF JOIN lp_tc_s r ON l.v<r.v TOLERANCE 1y").noLeakCheck().fails(53, "unsupported ASOF join expression [expr='l.v < r.v']");
            assertBatchSortsJoinSide(
                    "SELECT l.id, r.id FROM (SELECT * FROM lp_tc_m ORDER BY ts DESC) l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 1s",
                    66,
                    "left side of time series join doesn't have ASC timestamp order",
                    "SELECT l.id, r.id FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 1s"
            );
            assertBatchSortsJoinSide(
                    "SELECT l.id, r.id FROM lp_tc_m l LT JOIN (SELECT * FROM lp_tc_s ORDER BY ts DESC) r ON(k) TOLERANCE 1s",
                    33,
                    "right side of time series join doesn't have ASC timestamp order",
                    "SELECT l.id, r.id FROM lp_tc_m l LT JOIN lp_tc_s r ON(k) TOLERANCE 1s"
            );
            assertQuery("SELECT l.id FROM (SELECT * FROM lp_tc_m ORDER BY ts DESC) l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 1y").noLeakCheck().fails(96, "unsupported TOLERANCE unit [unit=y]");
            assertQuery("SELECT l.id FROM lp_tc_m l ASOF JOIN lp_tc_s r ON l.k=r.ts TOLERANCE 1y").noLeakCheck().fails(54, "join column type mismatch");
            assertQuery("SELECT l.id FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k,ts) TOLERANCE 1y").noLeakCheck().fails(27, "ASOF/LT JOIN cannot use designated timestamp as a join key");
            assertQuery("SELECT l.id FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) TOLERANCE 1y").noLeakCheck().fails(63, "unsupported TOLERANCE unit [unit=y]");
            assertQuery("SELECT l.id FROM lp_tc_m l LT JOIN lp_tc_s r ON(k) TOLERANCE 0s").noLeakCheck().fails(61, "zero is not a valid tolerance value");
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            2	11
                            3	12
                            4	null
                            """
            );
        });
    }

    @Test
    public void testWherePreservesSlaveMatchingAndMasterPushdown() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) WHERE r.v=10",
                    false,
                    "AsOf Join Fast",
                    null,
                    "lid\trid\n"
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) WHERE r.id=null",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN lp_tc_s r ON(k) WHERE l.id IN(1,3) AND r.v>10",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	11
                            3	12
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l LT JOIN lp_tc_s r ON(k) WHERE l.ts>='2020-01-01T00:00:02Z' AND (r.v>10 OR r.id=null)",
                    false,
                    "Lt Join Light",
                    null,
                    """
                            lid	rid
                            2	11
                            3	12
                            4	null
                            """
            );
            assertJoin(
                    "SELECT l.id lid,r.id rid FROM lp_tc_m l ASOF JOIN (SELECT * FROM lp_tc_s WHERE v=10) r ON(k)",
                    false,
                    "AsOf Join Fast",
                    null,
                    """
                            lid	rid
                            1	10
                            2	10
                            3	null
                            4	null
                            """
            );
        });
    }

    @Test
    public void testJoinsByTimeSortASideWithoutItsOrder() throws Exception {
        // BATCH sorts a side of a join by time that is in another order, where LEGACY refuses the query: the rows are those of
        // the join of the tables, which are in the order of their timestamps
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, x % 7 k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q AS (SELECT x qid, x % 7 k, (x * 700 + 1)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String m = "(SELECT * FROM m ORDER BY ts DESC) m";
            final String q = "(SELECT * FROM q ORDER BY ts DESC) q";
            for (String join : new String[]{
                    "SELECT m.id, q.qid FROM m ASOF JOIN q ON (k) ORDER BY id, qid",
                    "SELECT m.id, q.qid FROM m ASOF JOIN q ORDER BY id, qid",
                    "SELECT m.id, q.qid FROM m LT JOIN q ON (k) ORDER BY id, qid",
                    "SELECT m.id, q.qid FROM m SPLICE JOIN q ON (k) ORDER BY id, qid",
                    "SELECT h.offset, m.id, q.qid FROM m HORIZON JOIN q ON (k) LIST (0s, 5T) AS h ORDER BY offset, id, qid"
            }) {
                final StringSink expected = new StringSink();
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try {
                    printSql(join, expected);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    for (String sql : new String[]{
                            join.replace("FROM m", "FROM " + m),
                            join.replace("JOIN q", "JOIN " + q),
                            join.replace("FROM m", "FROM " + m).replace("JOIN q", "JOIN " + q)
                    }) {
                        final StringSink actual = new StringSink();
                        printSql(sql, actual);
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
            }
        });
    }

    @Test
    public void testJoinsByTimePutOutTheColumnsReadAboveThem() throws Exception {
        // the rows follow from the data by hand
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q (qid INT, k INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE o (x INT, off LONG, name STRING)");
            execute("INSERT INTO m VALUES (1, 1, 10, 10), (2, 2, 20, 20), (3, 1, 30, 30)");
            execute("INSERT INTO q VALUES (11, 1, 100, 5), (12, 2, 200, 15), (13, 1, 300, 25)");
            execute("INSERT INTO o VALUES (7, 0, 'a'), (8, 15, 'b')");
            // the query, the columns that the last step puts out, and the rows
            final String[][] cases = {
                    {"SELECT m.id, q.qid FROM m ASOF JOIN q ON (k)", "[id,qid]", "1\t11\n2\t12\n3\t13\n"},
                    {"SELECT q.qid, m.id FROM m LT JOIN q ON (k)", "[id,qid]", "11\t1\n12\t2\n13\t3\n"},
                    {"SELECT m.id, q.qid FROM m ASOF JOIN q", "[id,qid]", "1\t11\n2\t12\n3\t13\n"},
                    // the slave is no table, and a filter of the joined rows reads v
                    {"SELECT m.id, q.qid FROM m ASOF JOIN (SELECT qid, k, max(v) v, ts FROM q GROUP BY qid, k, ts ORDER BY ts) q ON (k) WHERE q.v > 100",
                            "[id,qid,v]", "2\t12\n3\t13\n"},
                    // the second step reads the times and keys of the first
                    {"SELECT m.id, r.qid FROM m ASOF JOIN q ON (k) ASOF JOIN q r ON (m.k = r.k)", "[id,qid]", "1\t11\n2\t12\n3\t13\n"},
                    {"SELECT count() n FROM m ASOF JOIN q ON (k)", "[]", "3\n"},
                    {"SELECT m.id, q.qid FROM m SPLICE JOIN q ON (k)", "[id,qid]", "null\t11\n1\t11\nnull\t12\n2\t12\n1\t13\n3\t13\n"},
                    {"SELECT q.v, m.id FROM m SPLICE JOIN q ON (k)", "[id,v]", "100\tnull\n100\t1\n200\tnull\n200\t2\n300\t1\n300\t3\n"},
                    {"SELECT /*+ markout_horizon(m o) */ id, ts + off t FROM (SELECT * FROM m WHERE k = 1) m CROSS JOIN o ORDER BY ts + off",
                            "[id,ts,off]", "1\t1970-01-01T00:00:00.000010Z\n1\t1970-01-01T00:00:00.000025Z\n3\t1970-01-01T00:00:00.000030Z\n"
                            + "3\t1970-01-01T00:00:00.000045Z\n"}
            };
            for (String[] c : cases) {
                final StringSink actual = new StringSink();
                printSql(c[0], actual);
                TestUtils.assertEquals(c[0], c[2], actual.toString().substring(actual.toString().indexOf('\n') + 1));
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    assertPlanned(engine, sqlExecutionContext, c[0], JoinPlan.class, join -> Assert.assertEquals(c[0], c[1], names(join.getOutput())));
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                PlanShape.assertSameRows(engine, sqlExecutionContext, c[0]);
            }
            final String horizon = "SELECT h.offset, m.id, r.v FROM m HORIZON JOIN q ON (k) HORIZON JOIN q r ON (k) LIST (0s, 5U) AS h";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertPlanned(engine, sqlExecutionContext, horizon, HorizonJoinPlan.class,
                        plan -> Assert.assertEquals("[id,k,ts,offset,timestamp,v]", names(plan.getOutput())));
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
            PlanShape.assertSameRows(engine, sqlExecutionContext, horizon);
        });
    }

    private void assertJoin(String sql, boolean isFullFat, String algorithm, String expectedPlan, String expected) throws Exception {
        final String batchAlgorithm;
        if (algorithm == null) {
            batchAlgorithm = null;
        } else if (algorithm.startsWith("AsOf Join")) {
            batchAlgorithm = "Asof Join Frame Lookup";
        } else if (algorithm.startsWith("Lt Join")) {
            batchAlgorithm = "Lt Join Frame Lookup";
        } else if ("Count".equals(algorithm)) {
            batchAlgorithm = "Group By";
        } else {
            batchAlgorithm = algorithm;
        }
        assertJoin(sql, isFullFat, algorithm, expectedPlan, batchAlgorithm, null, expected);
    }

    private void assertJoin(
            String sql,
            boolean isFullFat,
            String algorithm,
            String expectedPlan,
            String batchAlgorithm,
            String batchExpectedPlan,
            String expected
    ) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final String expectedAlgorithm = isBatchEngine() ? batchAlgorithm : algorithm;
                final String expectedPlanText = isBatchEngine() ? batchExpectedPlan : expectedPlan;
                if (expectedAlgorithm != null) {
                    TestUtils.assertContains(planText(factory), expectedAlgorithm);
                }
                if (expectedPlanText != null) {
                    TestUtils.assertEquals(expectedPlanText, planText(factory));
                }
                assertRowsOnly(factory, expected);
            }
        }
    }

    private void assertTimeFrameScan(String sql, JoinInput.TimeFrameScan expected, String factory) throws Exception {
        assertPlanned(engine, sqlExecutionContext, sql, JoinPlan.class,
                join -> Assert.assertEquals(expected, join.getOrderedInputs().getQuick(1).getTimeFrameScan()));
        // BATCH uses unified Asof/Lt Join Frame Lookup and ignores legacy asof_* search-strategy hints.
        assertQuery(sql).noLeakCheck()
                .withBatchPlanContaining(factory.startsWith("Lt ") ? "Lt Join Frame Lookup" : "Asof Join Frame Lookup")
                .assertsPlanContaining(factory);
        PlanShape.assertSameRows(engine, sqlExecutionContext, sql);
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE lp_tc_m(id INT,k INT,v INT,sym SYMBOL,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE lp_tc_s(id INT,k INT,v INT,sym SYMBOL,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO lp_tc_m VALUES(1,1,5,'A','2020-01-01T00:00:01Z'),(2,1,6,'A','2020-01-01T00:00:02Z'),"
                + "(3,2,7,'B','2020-01-01T00:00:03Z'),(4,3,8,'C','2020-01-01T00:00:04Z')");
        execute("INSERT INTO lp_tc_s VALUES(10,1,10,'A','2020-01-01T00:00:00.500000Z'),(11,1,20,'A','2020-01-01T00:00:01Z'),"
                + "(12,2,30,'B','2020-01-01T00:00:02Z'),(13,1,40,'A','2020-01-01T00:00:02.500000Z')");
    }

    private static String names(OutputSchema output) {
        final ObjList<CharSequence> names = new ObjList<>();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            names.add(output.getColumnName(i));
        }
        return names.toString();
    }
}
