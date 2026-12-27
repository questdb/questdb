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

import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The plans of the parallel hash join: the shapes it takes, as EXPLAIN prints them, and every shape
 * that it leaves to the ordinary plan, each for one reason.
 */
public class AsyncHashJoinPlanTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        // read_parquet() reads files under the input root.
        inputRoot = root;
    }

    @Test
    public void testBackwardProbePlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The left input scans backward, as ORDER BY its timestamp descending asks, and the join keeps
            // its order, so the plan sorts nothing.
            assertQuery("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k ORDER BY t.ts DESC")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                SelectedRecord
                                    Async Hash Join workers: 1
                                      stages: 1
                                        Probe
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Build
                                          joinType: left outer
                                          condition: d.k=t.k
                                          buildPayload: copied when the probe is large enough
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                            """);
        });
    }

    @Test
    public void testFilteredInputsUnderTimestampOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A filtered input under an ORDER BY of its designated timestamp, which its scan delivers: the
            // operator steals the filter from under the sort, which builds nothing, and reads the scan in
            // the sort's order, backward for the left input here.
            final String probeSql = "SELECT t2.v, d.w FROM (SELECT * FROM t WHERE v > 17 ORDER BY ts DESC) t2 LEFT JOIN d ON t2.k = d.k";
            TestUtils.assertContains(assertParallelHashJoin(probeSql, sqlExecutionContext), "Frame backward scan on: t");
            // Rows 20, 19 and 18 of t, of keys 0, 4 and 3, which rows 4, none and 3 of d hold.
            assertQuery(probeSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tw
                            20\t4
                            19\tnull
                            18\t3
                            """);
            final String buildSql = "SELECT t.v, q2.w FROM t LEFT JOIN (SELECT * FROM q WHERE w > 6 ORDER BY qts) q2 ON t.k = q2.k WHERE t.v < 4";
            TestUtils.assertContains(assertParallelHashJoin(buildSql, sqlExecutionContext), "Frame forward scan on: q");
            // Rows 1, 2 and 3 of t, of keys 1, 2 and 3, which rows 7, 8 and none of q's rows 7 to 9 hold.
            assertQuery(buildSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tw
                            1\t7
                            2\t8
                            3\tnull
                            """);
        });
    }

    @Test
    public void testInnerIntervalPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT t.k, d.w FROM t JOIN d ON t.k = d.k WHERE t.ts IN '2024-01-01'")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: t
                                              intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                                    Build
                                      joinType: inner
                                      condition: d.k=t.k
                                      inputSwap: when the left input is smaller
                                      buildPayload: copied when the probe is large enough
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
        });
    }

    @Test
    public void testJsonPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The JSON plan nests the probe and the build node, with its attributes, under the operator,
            // the tree of testInnerIntervalPlan(). JsonPlanSink.child(CharSequence, Plannable) never
            // closes the wrapper node, so the Build node lands in the Probe node's Plans array and the
            // JSON does not parse, as ExplainPlanTest#testExplainWithJsonFormat2 pins for the ordinary
            // plan's Hash node; the intervals value keeps its quotes unescaped.
            assertQuery("EXPLAIN (FORMAT JSON) SELECT t.k, d.w FROM t JOIN d ON t.k = d.k WHERE t.ts IN '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            QUERY PLAN
                            [
                              {
                                "Plan": {
                                    "Node Type": "SelectedRecord",
                                    "Plans": [
                                    {
                                        "Node Type": "Async Hash Join",
                                        "workers":  1,
                                        "stages":  1,
                                        "Plans": [
                                        {
                                            "Node Type": "Probe",
                                            "Plans": [
                                            {
                                                "Node Type": "PageFrame",
                                                "Plans": [
                                                {
                                                    "Node Type": "Row forward scan"
                                                },
                                                {
                                                    "Node Type": "Interval forward scan",
                                                    "on": "t",
                                                    "intervals": "[("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]"
                                                } ]
                                        },
                                        {
                                            "Node Type": "Build",
                                            "joinType": "inner",
                                            "condition": "d.k=t.k",
                                            "inputSwap": "when the left input is smaller",
                                            "buildPayload": "copied when the probe is large enough",
                                            "Plans": [
                                            {
                                                "Node Type": "PageFrame",
                                                "Plans": [
                                                {
                                                    "Node Type": "Row forward scan"
                                                },
                                                {
                                                    "Node Type": "Frame forward scan",
                                                    "on": "d"
                                                } ]
                                            } ]
                                        } ]
                                    } ]
                                }
                              }
                            ]
                            """);
        });
    }

    @Test
    public void testLeftPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The build reads every column of d, STRING, BINARY and ARRAY ones included, which the payload
            // copy cannot hold, so the plan names no copy.
            assertQuery("SELECT * FROM t LEFT JOIN d ON t.k = d.k")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                    Build
                                      joinType: left outer
                                      condition: d.k=t.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
            // A SYMBOL key compares the probe's keys translated into the build's dictionary, and a payload
            // of fixed-size columns alone may be copied.
            assertQuery("SELECT t.k, d2.w FROM t LEFT JOIN (SELECT s, w FROM d) d2 ON t.s = d2.s")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                    Build
                                      joinType: left outer
                                      condition: d2.s=t.s
                                      symbolKeyJoin: true
                                      buildPayload: copied when the probe is large enough
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
        });
    }

    @Test
    public void testPlanInsideScalarSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The join's plan prints inside an aggregate of the outer GROUP BY, which prints its functions
            // over its base metadata: the join gives the plan sink back its metadata and mode, so the
            // text that follows the sub-query's plan reads as in the ordinary plan.
            final String sql = "SELECT t.k, sum(CASE WHEN t.v > (SELECT d.w FROM t t2 LEFT JOIN d ON t2.k = d.k LIMIT 1) THEN t.v ELSE 0 END) s FROM t ORDER BY 1";
            final String ordinaryPlan = ordinaryExplain(sql, sqlExecutionContext);
            final String tail = ordinaryPlan.substring(ordinaryPlan.lastIndexOf("Frame forward scan on: d") + "Frame forward scan on: d".length());
            // The outer aggregate's next argument resolves as column v of t.
            Assert.assertTrue(ordinaryPlan, tail.startsWith(",v,0]))]"));
            assertQuery(sql).noLeakCheck().assertsPlanContaining("Async Hash Join", tail);
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            assertQuery(sql).noLeakCheck().assertsPlanNotContaining("Async Hash Join");
        });
    }

    @Test
    public void testRejectedBuildInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A build input that exposes no page frames: a GROUP BY result, a filter that the join cannot
            // steal since it applies a LIMIT, a LATEST BY.
            assertOrdinaryPlan("SELECT t.k, d2.w FROM t LEFT JOIN (SELECT k, max(w) w FROM d) d2 ON t.k = d2.k", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t.k, d2.w FROM t LEFT JOIN (SELECT * FROM d WHERE w > 2 LIMIT 3) d2 ON t.k = d2.k", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t.k, d2.w FROM t LEFT JOIN (SELECT * FROM q LATEST ON qts PARTITION BY k) d2 ON t.k = d2.k", sqlExecutionContext);
            // A build whose record cursor offers no random access: its ordinary plan chains duplicates
            // oldest first.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN '*!*d' d ON t.k = d.k", sqlExecutionContext);
            // A build that reads through a covering index.
            assertOrdinaryPlan("SELECT t.k, c.v FROM t LEFT JOIN (SELECT k, v FROM c WHERE s = 's1') c ON t.k = c.k", sqlExecutionContext);
            // One that does so under the parallel filter the planner leaves over the scan: it moves the symbol's
            // equality below a window function, and drops the window, whose column the query does not read. An INNER
            // join of the whole t keeps the ordinary plan over any filtered build, see AsyncHashJoinTrialBuildTest;
            // the index alone keeps the LEFT join, and the INNER join of a filtered t.
            for (String join : new String[]{"t JOIN", "t LEFT JOIN", "(SELECT * FROM t WHERE v > 0) t JOIN"}) {
                assertOrdinaryPlan("SELECT t.k, c2.v FROM " + join + " (SELECT * FROM (SELECT ts, s, k, v, lag(v) OVER (PARTITION BY s ORDER BY ts) prev FROM c) WHERE s = 's1' AND ts IN '2024-01-01') c2 ON t.k = c2.k", sqlExecutionContext);
            }
        });
    }

    @Test
    public void testRejectedJoinShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // RIGHT and FULL joins.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t RIGHT JOIN d ON t.k = d.k", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t.k, d.w FROM t FULL JOIN d ON t.k = d.k", sqlExecutionContext);
            // A LEFT join's ON condition beyond its keys whose value may change within an execution.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k AND (d.w > 2 OR systimestamp() < t.ts)", sqlExecutionContext);
            // An INNER join whose ordinary plan may swap its inputs, since neither scans an interval,
            // swaps them by the same rule.
            TestUtils.assertContains(assertParallelHashJoin("SELECT t.k, d.w FROM t JOIN d ON t.k = d.k", sqlExecutionContext), "inputSwap: when the left input is smaller");
            TestUtils.assertContains(assertParallelHashJoin("SELECT t.k, d.w FROM (SELECT k, ts FROM t) t JOIN d ON t.k = d.k", sqlExecutionContext), "inputSwap: when the left input is smaller");
            // BINARY and ARRAY keys, which the operator does not stage.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.b = d.b", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.a = d.a", sqlExecutionContext);
            // A probe column that two keys read through two encodings.
            assertOrdinaryPlan("SELECT t.k, d2.w FROM t LEFT JOIN (SELECT s s1, s::STRING s2, w FROM d) d2 ON t.s = d2.s1 AND t.s = d2.s2", sqlExecutionContext);
            // A probe input that exposes no page frames: a GROUP BY result or a filter that the join
            // cannot steal since it applies a LIMIT. The vectorized GROUP BY seeds its hash table with the
            // table's address, so its keys come in an order that may change between two executions; the
            // sort fixes it, so that the two executions that assertOrdinaryPlan() compares agree.
            assertOrdinaryPlan("SELECT t2.k, d.w FROM (SELECT k, max(v) v FROM t ORDER BY k) t2 LEFT JOIN d ON t2.k = d.k", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t2.k, d.w FROM (SELECT * FROM t WHERE v > 2 LIMIT 5) t2 LEFT JOIN d ON t2.k = d.k", sqlExecutionContext);
            // A probe input that reads through a covering index.
            assertOrdinaryPlan("SELECT c2.k, c2.v, d.w FROM (SELECT k, v FROM c WHERE s = 's1') c2 JOIN d ON c2.k = d.k", sqlExecutionContext);
            // An input whose projection computes a column, which no page frame holds.
            assertOrdinaryPlan("SELECT t2.k, t2.v1, d.w FROM (SELECT k, v + 1 v1 FROM t) t2 JOIN d ON t2.k = d.k", sqlExecutionContext);
            assertOrdinaryPlan("SELECT t.k, d2.w2 FROM t LEFT JOIN (SELECT k, w * 2 w2 FROM d) d2 ON t.k = d2.k", sqlExecutionContext);
            // The second join of a query, whose key reads a column of the first join's build input, a
            // snowflake join, wraps the operator as its master; one whose key reads the left input
            // becomes a stage of the operator, see AsyncHashJoinStackTest.
            assertQuery("SELECT t.k, d.w, d2.w FROM t LEFT JOIN d ON t.k = d.k LEFT JOIN d d2 ON d.w = d2.w")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Left Outer Join Light
                                  condition: d2.w=d.w
                                    Async Hash Join workers: 1
                                      stages: 1
                                        Probe
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Build
                                          joinType: left outer
                                          condition: d.k=t.k
                                          buildPayload: copied when the probe is large enough
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: d
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
            assertParallelHashJoin("SELECT t.k, d.w, d2.w FROM t LEFT JOIN d ON t.k = d.k LEFT JOIN d d2 ON d.w = d2.w", sqlExecutionContext);
            // A left input without random access cannot swap, so its INNER join takes the operator.
            assertParallelHashJoin("SELECT t.k, d.w FROM '*!*t' t JOIN d ON t.k = d.k", sqlExecutionContext);
        });
    }

    @Test
    public void testLeadingTrueOnConjunctRunsOverPairs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A LEFT join's ON residual that leads with a TRUE constant over the build alone drops no build
            // row, so the stage runs no build ON filter and evaluates the residual over the pairs.
            final String sql = "SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND 1 = 1";
            final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
            TestUtils.assertContains(plan, "onFilter: true");
            Assert.assertFalse(plan, plan.contains("buildOnFilter"));
            // The same residual with a conjunct over both inputs after it.
            final String pairSql = "SELECT t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND 1 = 1 AND d.w > t.v % 4";
            final String pairPlan = assertParallelHashJoin(pairSql, sqlExecutionContext);
            Assert.assertFalse(pairPlan, pairPlan.contains("buildOnFilter"));
        });
    }

    @Test
    public void testRejectedLiveViewBuildWithSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, y, sum(y) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) sy FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 's1', 1.0), ('2024-01-01T00:00:30.000000Z', 's2', 2.0), ('2024-01-01T00:01:00.000000Z', 's1', 3.0)");
                drainWalQueue();
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < 64 && job.run(); i++) {
                }
                drainWalQueue();
            }
            // A live view's dictionary can hold a text under two keys, so a SYMBOL key cannot translate
            // into it: the join that hashes the view keeps the ordinary plan, which translates each of
            // the view's keys through its text.
            assertOrdinaryPlan("SELECT t.k, lv.y FROM t LEFT JOIN lv ON t.s = lv.sym", sqlExecutionContext);
            // The view may stream, and a build over a table translates the view's keys into its own.
            assertParallelHashJoin("SELECT lv.y, d.w FROM lv LEFT JOIN d ON lv.sym = d.s", sqlExecutionContext);
        });
    }

    @Test
    public void testReadParquetJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setParallelReadParquetEnabled(true);
            try (
                    Path path = new Path();
                    PartitionDescriptor descriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("d")
            ) {
                path.of(root).concat("d.parquet");
                engine.getConfiguration().getFilesFacade().remove(path.$());
                PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                PartitionEncoder.encode(descriptor, path);
            }
            // read_parquet() serves page frames, so the operator reads it, an INNER join's input that it
            // may hash in either orientation, as the serial join does, and a LEFT join's build.
            TestUtils.assertContains(assertParallelHashJoin("SELECT t.k, p.w FROM t JOIN read_parquet('d.parquet') p ON t.k = p.k", sqlExecutionContext),
                    "inputSwap: when the left input is smaller");
            assertParallelHashJoin("SELECT t.k, p.w FROM t LEFT JOIN read_parquet('d.parquet') p ON t.k = p.k", sqlExecutionContext);
        });
    }

    @Test
    public void testRejectedSettings() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k";
            assertParallelHashJoin(sql, sqlExecutionContext);
            // The operator is off.
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            assertQuery(sql).noLeakCheck().assertsPlanNotContaining("Async Hash Join");
            // No shared query worker runs it, even with the flag on.
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                context.setParallelHashJoinEnabled(true);
                assertQuery(sql).withContext(context).noLeakCheck().assertsPlanNotContaining("Async Hash Join");
            }
            // The compiler plans full-fat joins.
            sqlExecutionContext.setParallelHashJoinEnabled(true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNull(find(factory));
                } finally {
                    // The compiler goes back to the pool.
                    compiler.setFullFatJoins(false);
                }
            }
        });
    }

    @Test
    public void testSlaveFilterOfStageThatNeverSwapsRunsBeforePostJoinFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // An INNER join's ON conjunct over the build and the left input's key column runs over the
            // build's rows when the stage may swap its inputs. A stage that never swaps them, the first one
            // under an ORDER BY of the left input's timestamp and a later one of a stack, runs it over the
            // pairs ahead of the post-join WHERE that the stage absorbs.
            final String fixedSql = "SELECT t.v, d.w FROM t JOIN d ON t.k = d.k AND t.k = d.w::INT WHERE d.w + t.v > 5 ORDER BY t.ts";
            final String fixedPlan = assertParallelHashJoin(fixedSql, sqlExecutionContext);
            TestUtils.assertContains(fixedPlan, "postJoinFilter: (d.k=d.w::int and 5<d.w+t.v)");
            Assert.assertFalse(fixedPlan, fixedPlan.contains("inputSwap"));
            // t.k = d.k = d.w keeps the rows 1 to 3 of d, each joining the rows of t whose v leaves that
            // remainder of 5, and v + w > 5 drops t's first two rows.
            assertQuery(fixedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            v\tw
                            3\t3
                            6\t1
                            7\t2
                            8\t3
                            11\t1
                            12\t2
                            13\t3
                            16\t1
                            17\t2
                            18\t3
                            """);
            final String stackSql = "SELECT t.v, d.w, q.w FROM t JOIN d ON t.k = d.k JOIN q ON t.k = q.k AND t.k = q.w::INT WHERE q.w + d.w > t.v";
            final String stackPlan = assertParallelHashJoin(stackSql, sqlExecutionContext);
            TestUtils.assertContains(stackPlan, "stages: 2");
            TestUtils.assertContains(stackPlan, "postJoinFilter: (q.k=q.w::int and t.v<q.w+d.w)");
            // t.k = q.k = q.w keeps rows 1 and 2 of q. Key 1 pairs rows 1 and 5 of d with rows 1, 6, 11 and 16
            // of t, of which q.w + d.w, 2 or 6, exceeds v for row 1 twice; key 2 pairs rows 2 and 6 of d with
            // rows 2, 7, 12 and 17, of which 4 or 8 exceeds v for row 2 twice and for row 7 once.
            assertQuery("SELECT count() FROM (" + stackSql + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n5\n");
        });
    }

    @Test
    public void testUpdateFromKeepsOrdinaryPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE u AS (SELECT * FROM t)");
            execute("CREATE TABLE u2 AS (SELECT * FROM t)");
            // UPDATE reads the rows it updates by row id, which the operator does not serve.
            execute("UPDATE u SET v = d.w FROM d WHERE u.k = d.k");
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            execute("UPDATE u2 SET v = d.w FROM d WHERE u2.k = d.k");
            // u2, which the ordinary plan updated, gives the expected text, printed as the builder prints
            // u: assertSqlCursors() would pass timestamps of the same millisecond and array cells within a
            // tolerance, and run none of the builder's checks on u.
            assertQuery("SELECT * FROM u")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns(rows("SELECT * FROM u2"));
        });
    }

    private static void createTables() throws Exception {
        execute("""
                CREATE TABLE t AS (
                    SELECT
                        (x % 5)::INT k,
                        x v,
                        ('s' || (x % 3))::SYMBOL s,
                        rnd_bin(1, 4, 1) b,
                        ARRAY[x::DOUBLE] a,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(20)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("""
                CREATE TABLE d AS (
                    SELECT
                        (x % 4)::INT k,
                        x w,
                        ('s' || (x % 2))::SYMBOL s,
                        'v' || x v,
                        rnd_bin(1, 4, 1) b,
                        ARRAY[x::DOUBLE] a
                    FROM long_sequence(6)
                )
                """);
        execute("CREATE TABLE q AS (SELECT (x % 3)::INT k, x w, timestamp_sequence('2024-01-01', 600_000_000) qts FROM long_sequence(9)) TIMESTAMP(qts) PARTITION BY HOUR");
        execute("CREATE TABLE c (s SYMBOL INDEX TYPE POSTING INCLUDE (k, v), k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO c SELECT ('s' || (x % 3))::SYMBOL, (x % 4)::INT, x, timestamp_sequence('2024-01-01', 600_000_000) FROM long_sequence(12)");
        drainWalQueue();
    }

    private static String rows(String sql) throws Exception {
        final StringSink sink = new StringSink();
        printSql(sql, sink);
        return sink.toString();
    }
}
