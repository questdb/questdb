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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Hash joins and joins without an equality at the shapes of data that decide how their build side is laid out: a key that
 * most rows have, no rows at all, an input in time order. Each query runs in the drivers of 4 workers and on the thread of
 * the query, and its rows come from legacy, which runs {@code reference} where it has no plan for the query.
 */
public class BatchJoinTest extends AbstractCairoTest {
    // the kinds that return rows of p with rows of b
    private static final String[] JOINS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};

    @Test
    public void testBuildsThatHoldNoRow() throws Exception {
        // b has no row, no partition that its interval keeps, no row that its filter keeps, or only rows without a key; and
        // the segment that would collect it finds nothing to read, or reads all of it for nothing
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 40)::INT END k, x::VARCHAR s, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (x % 40)::INT k, x::VARCHAR s, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE none (v LONG, k INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String build : new String[]{"none", "(SELECT * FROM b WHERE ts IN '2030')", "(SELECT * FROM b WHERE v < 0)",
                    "(SELECT v, NULL::INT k, s, ts FROM b)"}) {
                final boolean isEmpty = !build.contains("NULL");
                for (String join : JOINS) {
                    final String keyed = "FROM p " + join + " " + build + " b ON p.k = b.k";
                    assertRows("SELECT p.id, p.s, b.v, b.s " + keyed, compiler, context);
                    assertRows("SELECT count(*) " + keyed, compiler, context);
                    assertRows("SELECT p.id, b.v " + keyed + " AND b.v > p.id", compiler, context);
                    assertRows("SELECT b.k, sum(p.id) s, count(b.v) c " + keyed + " GROUP BY b.k", compiler, context);
                    if (isEmpty) {
                        final String keyless = "FROM p " + join + " " + build + " b ON p.id < b.v";
                        assertRows("SELECT p.id, p.s, b.v, b.s " + keyless, compiler, context);
                        assertRows("SELECT count(*) " + keyless, compiler, context);
                    }
                }
                if (isEmpty) {
                    assertRows("SELECT p.id, b.v FROM p CROSS JOIN " + build + " b", compiler, context);
                    assertRows("SELECT count(*) FROM p CROSS JOIN " + build + " b", compiler, context);
                    assertRows("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM " + build + " b WHERE b.k = p.k)", "SELECT id FROM p WHERE id < 0", compiler, context);
                    assertRows("SELECT p.id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + build + " b WHERE b.k = p.k)", "SELECT id FROM p", compiler, context);
                    assertRows("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM " + build + " b WHERE b.v > p.id)", "SELECT id FROM p WHERE id < 0", compiler, context);
                    assertRows("SELECT p.id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + build + " b WHERE b.v > p.id)", "SELECT id FROM p", compiler, context);
                    // no value compares with that of a sub-query that finds none
                    assertRows("SELECT p.id FROM p WHERE p.id > (SELECT max(v) FROM " + build + " b)", "SELECT id FROM p WHERE id < 0", compiler, context);
                }
                // the empty side probes, and the other is the build
                for (String join : JOINS) {
                    assertRows("SELECT p.id, b.v FROM " + build + " b " + join + " p ON p.k = b.k", compiler, context);
                }
            }
        });
    }

    @Test
    public void testEitherInputIsBuilt() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 40 = 0 THEN NULL ELSE x % 900 END)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 1_300 END)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(7_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, (x * 3 % 1_000)::INT k FROM long_sequence(600))", context);
            for (String join : JOINS) {
                for (String condition : new String[]{"p.k = b.k", "p.k = b.k AND p.t < b.t", "p.k = b.k AND p.id % 3 = 0", "p.k = b.k AND b.v % 3 = 0", "p.id = b.v * 2 + 1 AND p.t > b.t",
                        "p.id > b.v * 700"}) {
                    for (String hint : new String[]{"/*+ leading(p b) */ ", "/*+ leading(b p) */ "}) {
                        final String joined = " FROM p " + join + " b ON " + condition;
                        assertRows("SELECT " + hint + "count(*)" + joined, compiler, context);
                        assertRows("SELECT " + hint + "p.id, p.t, b.v, b.t bt" + joined, compiler, context);
                        assertRows("SELECT " + hint + "p.k, count(*) c, sum(b.v) s, max(b.t) m" + joined + " GROUP BY p.k", compiler, context);
                    }
                    // the step behind another one builds the joined rows
                    assertRows("SELECT /*+ leading(c p b) */ count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.k = c.k " + join + " b ON " + condition, compiler, context);
                    assertRows("SELECT /*+ leading(b (p c)) */ count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.k = c.k " + join + " b ON " + condition, compiler, context);
                }
            }
        });
    }

    @Test
    public void testFilterBetweenARightJoinAndTheCrossJoinAfterIt() throws Exception {
        // the CROSS JOIN runs after the RIGHT or FULL one, which reads no row while the CROSS JOIN has none, and the driver
        // of both also evaluates the filter between them, which one thread alone can
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE f AS (SELECT x v, (x % 5)::INT k, (x % 3)::INT j FROM long_sequence(30))", context);
            for (String join : new String[]{"RIGHT JOIN", "FULL JOIN"}) {
                for (String cross : new String[]{"f", "(SELECT * FROM f WHERE v > 30)"}) {
                    final String joined = " FROM f a CROSS JOIN " + cross + " b " + join + " f c ON c.k = a.k WHERE ";
                    for (String filter : new String[]{"a.v >= (SELECT avg(v) FROM f)", "a.v >= (SELECT avg(v) FROM f) OR a.v IS NULL", "a.v >= (SELECT avg(v) FROM f) AND b.j = a.j", "a.v > 3 OR c.v > 4"}) {
                        assertRows("SELECT count(*), sum(a.v), sum(b.v), sum(c.v)" + joined + filter, compiler, context);
                        assertRows("SELECT a.v, b.v v1, c.v v2" + joined + filter, compiler, context);
                    }
                }
            }
        });
    }

    @Test
    public void testHeavyKeysMergeInMoreRounds() throws Exception {
        // more than half of 600_000 rows have one key, and a tenth another: a round of their own fills the room that the
        // rounds before made for them
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 100 < 55 THEN 7 WHEN x % 100 < 65 THEN 8 WHEN x % 1_000 = 999 THEN NULL "
                    + "ELSE x % 50_000 END)::INT k FROM long_sequence(600_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x = 50 THEN NULL ELSE x END)::INT k FROM long_sequence(100))", context);
            final AtomicInteger rounds = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, task, _) -> {
                // each round has a first task
                if (task == 0) {
                    rounds.incrementAndGet();
                }
            });
            try {
                final String textual = "(SELECT v, k, 'the key of ' || k s FROM b)";
                for (String join : JOINS) {
                    // the hint keeps b the build of an INNER or FULL join
                    final String hint = "/*+ leading(p b) */ ";
                    final String joined = " FROM p " + join + " b ON p.k = b.k";
                    rounds.set(0);
                    assertRows("SELECT " + hint + "p.id, count(*) c, sum(b.v) s, min(b.v) lo, max(b.v) hi" + joined + " GROUP BY p.id", compiler, context);
                    // of the drivers' run and of the serial one
                    Assert.assertTrue(join + ": " + rounds.get(), rounds.get() >= 4);
                    assertRows("SELECT " + hint + "count(*)" + joined, compiler, context);
                    // each of two rows of p tests the pairs of a heavy key
                    assertRows("SELECT " + hint + "p.id, count(*) c, sum(b.v) s" + joined + " AND b.v % 1_000 = p.id GROUP BY p.id", compiler, context);
                    assertRows("SELECT " + hint + "p.id, count(*) c, sum(b.v) s, min(b.s) t FROM p " + join + " " + textual + " b ON 'the key of ' || p.k = b.s GROUP BY p.id",
                            compiler, context);
                }
                final String keys = "(SELECT DISTINCT k FROM b)";
                assertRows("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k)", "SELECT p.id FROM p JOIN " + keys + " d ON p.k = d.k", compiler, context);
                assertRows("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.v > p.id * 60_000)",
                        "SELECT p.id FROM p JOIN (SELECT k, max(v) m FROM b GROUP BY k) d ON p.k = d.k WHERE d.m > p.id * 60_000", compiler, context);
                assertRows("SELECT count(*), sum(b.v) FROM b WHERE NOT EXISTS (SELECT 1 FROM p WHERE b.k = p.k)",
                        "SELECT count(*), sum(b.v) FROM b LEFT JOIN (SELECT k, id FROM p) d ON b.k = d.k WHERE d.id IS NULL", compiler, context);
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    /**
     * Others can tell for which pairs the engine calls a function that reads no rows ahead: under a LIMIT for none behind the
     * last row that comes out. Every tenth call passes, so a row takes ten of them, or fewer where it has no match.
     */
    @Test
    public void testLimitEndsTheObservedTestsOfPairs() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT 5 k FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE b AS (SELECT 5 k, x n FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x n FROM long_sequence(5_000))", context);
            // it reads both sides, so no scan evaluates it
            final String test = "CASE WHEN a.k < b.n + 5 THEN test_latched_counter() ELSE false END";
            try {
                for (String join : JOINS) {
                    for (String key : new String[]{"a.k = b.k AND ", ""}) {
                        // the step behind the join reads one row at a time
                        for (String after : new String[]{"", " JOIN c ON b.n = c.n"}) {
                            for (int limit : new int[]{1, 3, 200}) {
                                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                                    @Override
                                    public boolean onGet(Record rec, int count) {
                                        return count % 10 == 0;
                                    }
                                });
                                final String sql = "SELECT a.k, b.n FROM a " + join + " b ON " + key + test + after + " LIMIT " + limit;
                                Assert.assertEquals(sql, limit + 1, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                                final int tested = TestLatchedCounterFunctionFactory.getCount();
                                if (join.startsWith("RIGHT") || join.startsWith("FULL")) {
                                    // a row of b without a match may come out first
                                    Assert.assertTrue(sql + ": " + tested, tested > 0 && tested <= 10 * limit);
                                } else {
                                    Assert.assertEquals(sql, 10 * limit, tested);
                                }
                            }
                        }
                    }
                }
                // keyless LEFT and FULL joins with more probe rows than build rows must stop once unmatched probe rows satisfy LIMIT
                engine.execute("CREATE TABLE p AS (SELECT x k FROM long_sequence(20))", context);
                engine.execute("CREATE TABLE q AS (SELECT x n FROM long_sequence(5))", context);
                for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return false;
                        }
                    });
                    final String sql = "SELECT p.k, q.n FROM p " + join + " q ON p.k > 0 AND q.n > 0 AND test_latched_counter() LIMIT 3";
                    Assert.assertEquals(sql, 4, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                    final int tested = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertEquals(sql, 15, tested);
                }
                // keyed LEFT and FULL joins where unmatched probe rows precede matched rows (exercises ProbeDriver::needed_pairs with unpaired > 0)
                engine.execute("CREATE TABLE pm AS (SELECT (CASE WHEN x <= 3 THEN -x ELSE 5 END)::INT k, x id FROM long_sequence(10))", context);
                for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                    for (int limit : new int[]{2, 4}) {
                        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                            @Override
                            public boolean onGet(Record rec, int count) {
                                return count % 10 == 0;
                            }
                        });
                        final String sql = "SELECT pm.id, b.n FROM pm " + join + " b ON pm.k = b.k AND CASE WHEN pm.id < b.n + 5 THEN test_latched_counter() ELSE false END LIMIT " + limit;
                        Assert.assertEquals(sql, limit + 1, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                        final int tested = TestLatchedCounterFunctionFactory.getCount();
                        // first 3 probe rows have no key match (0 residual tests); row 4 needs 10 tests for its first match
                        final int expected = limit <= 3 ? 0 : 10 * (limit - 3);
                        Assert.assertEquals(sql, expected, tested);
                    }
                }
                // GROUP BY feeding keyless LEFT JOIN with observed residual must still stop at LIMIT
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        return false;
                    }
                });
                final String groupedLeft = "SELECT g.k, q.n FROM (SELECT k, count(*) c FROM p GROUP BY k) g LEFT JOIN q ON g.k > 0 AND q.n > 0 AND test_latched_counter() LIMIT 3";
                Assert.assertEquals(groupedLeft, 4, rows(groupedLeft, QueryEngine.BATCH, compiler, context).lines().count());
                Assert.assertEquals(groupedLeft, 15, TestLatchedCounterFunctionFactory.getCount());
                // keyed SEMI (EXISTS) and ANTI (NOT EXISTS) joins with observed residual must stop at LIMIT
                engine.execute("CREATE TABLE qm AS (SELECT (CASE WHEN x <= 5 THEN 1 ELSE 2 END)::INT k, x n FROM long_sequence(10))", context);
                for (String exists : new String[]{"EXISTS", "NOT EXISTS"}) {
                    // the residual reads both inputs and shares a key so decorrelation lifts it onto the Hash Semi/Anti Join step
                    final String sql = "SELECT p.k FROM p WHERE " + exists
                            + " (SELECT 1 FROM qm WHERE qm.k = (p.k % 2 + 1)::INT AND CASE WHEN p.k > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 2";
                    final String plan = rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertContains(plan, exists.equals("EXISTS") ? "Hash Semi Join" : "Hash Anti Join");
                    TestUtils.assertContains(plan, "test_latched_counter()");
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return exists.equals("EXISTS");
                        }
                    });
                    Assert.assertEquals(sql, 3, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                    final int expected = exists.equals("EXISTS") ? 2 : 10;
                    Assert.assertEquals(sql, expected, TestLatchedCounterFunctionFactory.getCount());
                }
                // stateful Hash SEMI/ANTI with leading unmatched probe rows and alternating pass/fail
                engine.execute("CREATE TABLE ps AS (SELECT (CASE WHEN x = 1 THEN 99 ELSE (x % 2 + 1) END)::INT k, x id FROM long_sequence(20))", context);
                {
                    final String semiSql = "SELECT ps.id FROM ps WHERE EXISTS ("
                            + "SELECT 1 FROM qm WHERE qm.k = ps.k AND CASE WHEN ps.id > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count == 2;
                        }
                    });
                    Assert.assertEquals(semiSql, "id\n2", rows(semiSql, QueryEngine.BATCH, compiler, context));
                    // row 1 (key=99) skipped with 0 tests; row 2 passes on its 2nd build row -> 2 tests total
                    Assert.assertEquals(semiSql, 2, TestLatchedCounterFunctionFactory.getCount());

                    final String antiSql = "SELECT ps.id FROM ps WHERE NOT EXISTS ("
                            + "SELECT 1 FROM qm WHERE qm.k = ps.k AND CASE WHEN ps.id > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return false;
                        }
                    });
                    Assert.assertEquals(antiSql, "id\n1", rows(antiSql, QueryEngine.BATCH, compiler, context));
                    // row 1 (key=99) has no key match -> decided with 0 residual tests
                    Assert.assertEquals(antiSql, 0, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed + volatile JOIN ON residual (kept on PhysicalJoinProbe by LEFT JOIN) must still limit tests under LIMIT
                {
                    final String sql = "SELECT a.k, b.n FROM a LEFT JOIN b ON a.k = b.k AND CASE WHEN a.k < b.n + 5 THEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 ELSE false END LIMIT 2";
                    final String plan = rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertContains(plan, "Hash Left Join");
                    TestUtils.assertContains(plan, "test_latched_counter()");
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count % 5 == 0;
                        }
                    });
                    Assert.assertEquals(sql, 3, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(sql, 10, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed step driving FULL JOIN (+ OUTER_CROSS) and observed UNNEST driving JOIN must stop at LIMIT
                {
                    engine.execute("CREATE TABLE d AS (SELECT x n FROM long_sequence(50))", context);
                    final String fullChain = "SELECT a.k, b.n, d.n dn FROM a JOIN b ON a.k = b.k AND CASE WHEN a.k < b.n + 5 THEN test_latched_counter() ELSE false END"
                            + " FULL JOIN c ON b.n = c.n LEFT JOIN d ON c.n = d.n LIMIT 2";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count % 10 == 0;
                        }
                    });
                    Assert.assertEquals(fullChain, 3, rows(fullChain, QueryEngine.BATCH, compiler, context).lines().count());
                    final int fullTested = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue(fullChain + ": " + fullTested, fullTested > 0 && fullTested <= 20);

                    final String unnestChain = "SELECT u.v, q.n FROM long_sequence(50) t,"
                            + " UNNEST(CASE WHEN test_latched_counter() THEN ARRAY[t.x::DOUBLE] END) u(v)"
                            + " JOIN q ON u.v::LONG = q.n LIMIT 1";
                    final String unnestPlan = rows("EXPLAIN " + unnestChain, QueryEngine.BATCH, compiler, context);
                    Assert.assertTrue(unnestPlan, unnestPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(unnestChain, 2, rows(unnestChain, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(unnestChain, 1, TestLatchedCounterFunctionFactory.getCount());

                    // BuildSide.SMALLER must not flip an observed driving projection on the smaller left side into a build,
                    // nor let an observed right side be probed in parallel ahead of LIMIT 1
                    final String observedSmallerLeftCross = "SELECT s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s CROSS JOIN c LIMIT 1";
                    final String leftCrossPlan = rows("EXPLAIN " + observedSmallerLeftCross, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertNotContains(leftCrossPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(leftCrossPlan, leftCrossPlan.lines().anyMatch(line -> line.contains("Cross Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedSmallerLeftCross, 2, rows(observedSmallerLeftCross, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(observedSmallerLeftCross, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedSmallerLeftOuter = "SELECT s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s LEFT JOIN c ON s.k = c.n LIMIT 1";
                    final String leftOuterPlan = rows("EXPLAIN " + observedSmallerLeftOuter, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertNotContains(leftOuterPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(leftOuterPlan, leftOuterPlan.lines().anyMatch(line -> line.contains("Hash Left Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedSmallerLeftOuter, 2, rows(observedSmallerLeftOuter, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(observedSmallerLeftOuter, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedInnerJoin = "SELECT /*+ leading(s c) */ s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s JOIN c ON s.k = c.n LIMIT 1";
                    final String innerPlan = rows("EXPLAIN " + observedInnerJoin, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertNotContains(innerPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(innerPlan, innerPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedInnerJoin, 2, rows(observedInnerJoin, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(observedInnerJoin, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedLargerRightCross = "SELECT q.n, s.n sn FROM q CROSS JOIN (SELECT CASE WHEN test_latched_counter() THEN n END n FROM d) s LIMIT 1";
                    final String rightCrossPlan = rows("EXPLAIN " + observedLargerRightCross, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertNotContains(rightCrossPlan, "builds the input that reports fewer rows");
                    final String observedLargerRightUnordered = "SELECT count(*) FROM q CROSS JOIN (SELECT CASE WHEN test_latched_counter() THEN n END n FROM d) s";
                    final String rightUnorderedPlan = rows("EXPLAIN " + observedLargerRightUnordered, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertNotContains(rightUnorderedPlan, "builds the input that reports fewer rows");

                    // Observed UNION ALL driving a JOIN must stay serial and stop at LIMIT 1
                    final String observedUnionJoin = "SELECT u.k, q.n FROM ("
                            + "SELECT CASE WHEN test_latched_counter() THEN k END k FROM p "
                            + "UNION ALL "
                            + "SELECT k FROM p"
                            + ") u JOIN q ON u.k = q.n LIMIT 1";
                    final String unionPlan = rows("EXPLAIN " + observedUnionJoin, QueryEngine.BATCH, compiler, context);
                    Assert.assertTrue(unionPlan, unionPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedUnionJoin, 2, rows(observedUnionJoin, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(observedUnionJoin, 1, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed + volatile in projection and UNNEST must stay row-by-row under LIMIT
                for (String sql : new String[]{
                        "SELECT CASE WHEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 THEN x END v FROM long_sequence(50) LIMIT 1",
                        "SELECT u.v FROM long_sequence(50) t, UNNEST(CASE WHEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 THEN ARRAY[t.x::DOUBLE] END) u(v) LIMIT 1"
                }) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(sql, 2, rows(sql, QueryEngine.BATCH, compiler, context).lines().count());
                    Assert.assertEquals(sql, 1, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    /**
     * The first row that a LIMIT needs ends the search for pairs: of the 400,000 of a row, one in 10,000 passes, which a driver
     * finds in the batch of pairs with the 10,000th at the latest. The row of a is with one driver; that of b, which a RIGHT or
     * INNER join may read instead, with each of the 5. Java tests the pairs, in a step with a key and without one.
     */
    @Test
    public void testLimitEndsTheTestsOfPairs() throws Exception {
        // the function counts its calls in this mode alone
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT 5 k, 1_000::TIMESTAMP ts FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE b AS (SELECT 5 k, (x % 10_000 = 0)::INT n FROM long_sequence(400_000))", context);
            try {
                for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                    for (String join : new String[]{"LEFT JOIN b ON a.k = b.k AND ", "LEFT JOIN b ON ", "RIGHT JOIN b ON a.k = b.k AND ", "JOIN b ON a.k = b.k AND "}) {
                        final String sql = "SELECT " + hint + "a.k, b.n FROM a " + join + "test_timestamp_counter(a.ts + b.n) > a.ts LIMIT 1";
                        TestTimestampCounterFactory.COUNTER.set(0);
                        TestUtils.assertEquals(sql, "k\tn\n5\t1", rows(sql, QueryEngine.BATCH, compiler, context));
                        final long tested = TestTimestampCounterFactory.COUNTER.get();
                        LOG.info().$(sql).$(" tested ").$(tested).$();
                        final int drivers = hint.isEmpty() && !join.startsWith("LEFT") ? 5 : 1;
                        Assert.assertTrue(sql + ": " + tested, tested > 0 && tested <= drivers * 12_288);
                    }
                }
            } finally {
                TestTimestampCounterFactory.COUNTER.set(0);
            }
        });
    }

    @Test
    public void testMergeStopsWhenTheQueryIsCancelled() throws Exception {
        // the breaker trips in the first task of each round in turn: the query ends with its error, and the same plan
        // returns its rows afterwards, for keys that lie close together, which have their place in the table, and for
        // others. p has morsels enough that a driver takes one after the last round
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT v, k, k * 1_000_003 far FROM (SELECT x v, CASE WHEN x % 10 < 6 THEN 7 ELSE x % 50_000 END k FROM long_sequence(600_000)))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, x k, x * 1_000_003 far FROM long_sequence(300_000))", context);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final AtomicInteger round = new AtomicInteger();
            final AtomicInteger cancelled = new AtomicInteger(-1);
            engine.getBatchTestHooks().setMergeObserver((_, task, _) -> {
                if (task == 0 && round.getAndIncrement() == cancelled.get()) {
                    breaker.cancel();
                }
            });
            ((SqlExecutionContextImpl) context).with(breaker);
            try {
                for (String key : new String[]{"k", "far"}) {
                    final String sql = "SELECT p.id % 10 g, count(*) c, sum(b.v) s FROM p LEFT JOIN b ON p.%1$s = b.%1$s GROUP BY g".replace("%1$s", key);
                    final String expected = rows(sql, QueryEngine.LEGACY, compiler, context);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // the drivers move rows to their partitions while they collect or in a round of its own, so
                        // executions can differ by a round: one that has no round i returns its rows
                        for (int i = 0; ; i++) {
                            round.set(0);
                            cancelled.set(i);
                            try {
                                TestUtils.assertEquals(expected, rows(factory, context));
                                Assert.assertTrue(sql + ": " + i, round.get() <= i && i >= 2);
                                break;
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                            }
                            breaker.reset();
                            cancelled.set(-1);
                            TestUtils.assertEquals(expected, rows(factory, context));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    /**
     * A RIGHT join builds its right input, as legacy does. Where a later INNER join gives it its keys, it builds the input
     * that reports fewer rows, if both tell their numbers. Four drivers read either input.
     */
    @Test
    public void testRightJoinBuildsTheSideThatLegacyBuilds() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 700 END)::INT k FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 40 = 0 THEN NULL ELSE x % 900 END)::INT k FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT (CASE WHEN x % 100 = 0 THEN NULL ELSE x END)::INT k FROM long_sequence(500))", context);
            // the inputs, and the tables that the plan reads first and second
            final String[][] joins = {
                    {"b RIGHT JOIN p", "b", "p"},
                    {"p RIGHT JOIN b", "p", "b"},
                    {"(SELECT * FROM b WHERE v % 3 = 0) b RIGHT JOIN p", "b", "p"},
                    {"b RIGHT JOIN (SELECT k, max(id) id FROM p GROUP BY k) p", "b", "p"},
                    {"b RIGHT JOIN (SELECT p.id, p.k FROM p JOIN p c ON p.id = c.id) p", "b", "p"},
            };
            for (int i = 0; i < joins.length; i++) {
                final String[] join = joins[i];
                final String sql = "SELECT b.v, p.id FROM " + join[0] + " ON ";
                assertPlan(sql + "b.k = p.k", "Hash Right Join", join[1], join[2], null, compiler, context);
                assertPlan(sql + "b.k = p.k AND b.v < p.id", "Hash Right Join", join[1], join[2], null, compiler, context);
                assertPlan(sql + "b.v < p.id JOIN c ON c.k = b.k AND c.k = p.k", "Hash Right Join", join[1], join[2],
                        i < 2 ? "builds the input that reports fewer rows" : null, compiler, context);
            }
        });
    }

    @Test
    public void testRowsKeepTheTimeOrderOfTheProbe() throws Exception {
        // builds below a batch of the kernel, of some, and of a row more than a window of it: a row of p meets the rows of
        // d in their order, and the next row of p follows
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (x % 300)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (int size : new int[]{1, 700, 2_049}) {
                engine.execute("CREATE TABLE d AS (SELECT x v, (x % 400)::INT k FROM long_sequence(" + size + "))", context);
                for (String join : new String[]{"CROSS JOIN d", "LEFT JOIN d ON p.id < d.v", "LEFT JOIN d ON p.id = d.v + 1_000_000", "JOIN d ON p.id > d.v * 10",
                        "LEFT JOIN d ON p.k = d.k", "LEFT JOIN d ON p.k = d.k AND d.v % 3 = p.id % 3"}) {
                    final String limit = size > 700 ? " WHERE p.id % 500 = 0" : size > 1 ? " WHERE p.id % 50 = 0" : "";
                    final String sql = "SELECT p.ts, p.id, d.v FROM p " + join + limit + " ORDER BY p.ts";
                    final String plan = rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context);
                    Assert.assertFalse(plan, plan.contains("Sort"));
                    // rows of one p may come in any order
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final String[] ids = text(factory, context).lines().skip(1).map(row -> row.substring(0, row.lastIndexOf('\t'))).toArray(String[]::new);
                        Assert.assertArrayEquals(sql, Arrays.stream(ids).sorted().toArray(), ids);
                    }
                    assertRows(sql, compiler, context);
                }
                engine.execute("DROP TABLE d", context);
            }
        });
    }

    @Test
    public void testStepsReadOnlyTheColumnsThatAreUsed() throws Exception {
        // a key, a column of an ON condition or of a later filter that nothing above reads leaves the rows of the join,
        // while the step that needs it still finds it
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (x % 50)::INT k, rnd_symbol('a', 'b', NULL) s, rnd_varchar(1, 20, 2) t, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (x % 70)::INT k, rnd_symbol('b', 'c', NULL) s, rnd_varchar(1, 20, 2) t, "
                    + "timestamp_sequence(0, 700_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, (x % 90)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(200))", context);
            for (String join : JOINS) {
                assertRows("SELECT count(*) FROM p " + join + " b ON p.k = b.k", compiler, context);
                assertRows("SELECT count(*) FROM p " + join + " b ON p.k = b.k AND p.t < b.t", compiler, context);
                assertRows("SELECT count(*) FROM p " + join + " b ON p.t < b.t AND p.id % 100 = 0", compiler, context);
                assertRows("SELECT b.t FROM p " + join + " b ON p.k = b.k", compiler, context);
                assertRows("SELECT p.t FROM p " + join + " b ON p.k = b.k AND p.s = b.s", compiler, context);
                assertRows("SELECT p.id FROM p " + join + " b ON p.k = b.k WHERE b.v > 200 OR b.t IS NULL", compiler, context);
                assertRows("SELECT count(*) FROM p " + join + " b ON p.k = b.k " + join + " c ON b.k = c.k AND c.t > p.t", compiler, context);
                assertRows("SELECT c.w FROM p " + join + " b ON p.k = b.k AND b.v > p.id " + join + " c ON p.k = c.k", compiler, context);
            }
            // a temporal step after a relational one, which reads the time and the key of p alone
            assertRows("SELECT count(*), sum(q.v) FROM p JOIN c ON p.k = c.k ASOF JOIN b q ON p.s = q.s", compiler, context);
            assertRows("SELECT p.t, q.v FROM p LEFT JOIN c ON p.k = c.k AND c.t > p.t ASOF JOIN b q", compiler, context);
            // a sub-query that two joins read, each other columns of it
            assertRows("WITH q AS (SELECT p.id, p.k, p.t, b.v, b.t bt FROM p JOIN b ON p.k = b.k) SELECT count(*), sum(x.id), max(y.bt) FROM q x JOIN (SELECT v, max(bt) bt FROM q GROUP BY v) y ON x.v = y.v",
                    compiler, context);
            assertRows("SELECT count(*) FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.t > p.t)",
                    "SELECT count(*) FROM (SELECT p.id FROM p JOIN b ON b.k = p.k AND b.t > p.t GROUP BY p.id)", compiler, context);
            assertRows("SELECT count(*) FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.t > p.t)",
                    "SELECT 3_000 - count(*) count FROM (SELECT p.id FROM p JOIN b ON b.k = p.k AND b.t > p.t GROUP BY p.id)", compiler, context);
        });
    }

    @Test
    public void testStepWithoutKeysBuildsTheSmallerInput() throws Exception {
        // an execution builds the input that reports fewer rows, unless a hint names the input or the consumer reads the
        // order of the rows
        final String note = "builds the input that reports fewer rows";
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE few AS (SELECT x * 1_000 v, (CASE WHEN x = 2 THEN NULL ELSE x END)::INT k, x::VARCHAR t FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE many AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 4 END)::INT k, x::VARCHAR t FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE none (v LONG, k INT, t VARCHAR)", context);
            final String filtered = "(SELECT * FROM many WHERE v % 7 = 0)";
            for (String master : new String[]{"few", "many", "none", filtered}) {
                for (String slave : new String[]{"few", "none", filtered, "many"}) {
                    if (!master.equals("few") && !master.equals("none") && !slave.equals("few") && !slave.equals("none")) {
                        continue;
                    }
                    final String product = "SELECT count(*) n, sum(a.v) x, sum(b.v) y, max(a.t) t, max(b.t) u FROM " + master + " a CROSS JOIN " + slave + " b";
                    assertRows(product, compiler, context);
                    for (String join : JOINS) {
                        final String joined = " FROM " + master + " a " + join + " " + slave + " b ON a.v > b.v + 500 AND (a.k <> b.k OR a.t > b.t)";
                        assertRows("SELECT count(*)" + joined, compiler, context);
                        assertRows("SELECT a.k, b.k kb, count(*) n, sum(a.v) x, sum(b.v) y, max(a.t) t, max(b.t) u" + joined + " GROUP BY a.k, b.k", compiler, context);
                        TestUtils.assertContains(rows("EXPLAIN SELECT count(*)" + joined, QueryEngine.BATCH, compiler, context), note);
                    }
                }
            }
            for (String sql : new String[]{
                    "SELECT /*+ leading(a b) */ count(*) n, sum(b.v) y FROM few a CROSS JOIN many b",
                    "SELECT /*+ leading(b a) */ count(*) n, sum(b.v) y FROM few a CROSS JOIN many b",
                    "SELECT a.v, b.v FROM few a CROSS JOIN many b",
                    "SELECT a.v, b.v FROM few a JOIN many b ON a.v > b.v LIMIT 10",
                    // the number of the rows is the product of the two sizes
                    "SELECT count(*) FROM few a CROSS JOIN many b"
            }) {
                TestUtils.assertNotContains(rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context), note);
            }
        });
    }

    @Test
    public void testSymbolKeysOfTwoTables() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // each table has texts that the other one lacks, in an order of its own, and NULL
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 11 = 0 THEN NULL ELSE 'k' || (x * 7 % 40) END)::SYMBOL s, ('t' || x % 5)::SYMBOL t, timestamp_sequence(0, 60_000_000) ts FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 13 = 0 THEN NULL ELSE 'k' || (x * 3 % 60) END)::SYMBOL s, ('t' || x % 7)::SYMBOL t FROM long_sequence(90))", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, ('t' || x)::SYMBOL t FROM long_sequence(3))", context);
            for (String p : new String[]{
                    "p",
                    "(SELECT * FROM p WHERE id % 3 = 0)",
                    "(SELECT t, s, id + 1 id FROM p WHERE id % 3 = 0)",
                    // the key of one table, and that of the other one
                    "(SELECT t s, id, s t FROM p)",
                    // rows of two scans, and keys that the query computes, have no dictionary of a table
                    "(SELECT id, s, t FROM p UNION ALL SELECT v, s, t FROM b)",
                    "(SELECT id, (s || '')::SYMBOL s, t FROM p)",
            }) {
                for (String join : JOINS) {
                    for (String hint : new String[]{"/*+ leading(p b) */ ", "/*+ leading(b p) */ "}) {
                        for (String condition : new String[]{"p.s = b.s", "p.s = b.s AND p.t = b.t", "p.t = b.t AND p.s = b.s AND p.id > b.v"}) {
                            final String joined = " FROM " + p + " p " + join + " b ON " + condition;
                            assertRows("SELECT " + hint + "count(*)" + joined, compiler, context);
                            assertRows("SELECT " + hint + "p.id, p.s, b.v, b.s bs" + joined, compiler, context);
                            assertRows("SELECT " + hint + "b.s, b.v, count(*) c, sum(p.id) i" + joined + " GROUP BY b.s, b.v", compiler, context);
                        }
                    }
                }
                assertRows("SELECT count(*) c, sum(p.id) i FROM " + p + " p WHERE EXISTS (SELECT 1 FROM b WHERE b.s = p.s)",
                        "SELECT count(*) c, sum(p.id) i FROM " + p + " p WHERE p.s IN (SELECT s FROM b) OR p.s IS NULL", compiler, context);
            }
            for (String join : JOINS) {
                // the drivers that probe read p behind the build of c, or c
                assertRows("SELECT count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.t = c.t " + join + " b ON p.s = b.s", compiler, context);
                assertRows("SELECT count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.t = c.t " + join + " b ON c.t = b.t", compiler, context);
            }
        });
    }

    @Test
    public void testSymbolKeysThatTablesGetBetweenExecutions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // room for all keys, as a table that gets more changes the metadata that the plans know
            engine.execute("CREATE TABLE p AS (SELECT x id, 'k' || x % 5 s, timestamp_sequence(0, 60_000_000) ts FROM long_sequence(2_000)), CAST(s AS SYMBOL CAPACITY 1024) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, 'k' || (x + 3) s FROM long_sequence(4)), CAST(s AS SYMBOL CAPACITY 1024)", context);
            final ObjList<String> queries = new ObjList<>();
            for (String join : JOINS) {
                queries.add("SELECT p.id, p.s, b.v, b.s bs FROM p " + join + " b ON p.s = b.s");
            }
            queries.add("SELECT b.v, count(*) c FROM p JOIN b ON p.s = b.s GROUP BY b.v");
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0, n = queries.size(); i < n; i++) {
                    factories.add(compiler.compile(queries.getQuick(i), context).getRecordCursorFactory());
                }
                for (int round = 0; round < 4; round++) {
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        TestUtils.assertEquals(queries.getQuick(i), rows(queries.getQuick(i), QueryEngine.LEGACY, compiler, context), rows(factories.getQuick(i), context));
                    }
                    // first the build gets a key that only the probing table has, then both get many, then NULL
                    switch (round) {
                        case 0 -> engine.execute("INSERT INTO b VALUES (100, 'k0')", context);
                        case 1 -> {
                            engine.execute("INSERT INTO p SELECT x, 'n' || x, timestamp_sequence('1970-01-03', 1_000_000) FROM long_sequence(300)", context);
                            engine.execute("INSERT INTO b SELECT x, 'n' || (400 - x) FROM long_sequence(300)", context);
                        }
                        default -> {
                            engine.execute("INSERT INTO p VALUES (-1, NULL, '1970-01-04')", context);
                            engine.execute("INSERT INTO b VALUES (-1, NULL)", context);
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                Misc.freeObjList(factories);
            }
        });
    }

    @Test
    public void testLargeSymbolJoinUsesBackingSymbolMapAcrossJoinKindsAndSides() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // > 4_096 distinct symbols, including empty string, 4-byte UTF-16 surrogates, duplicates, and NULLs
            engine.execute(
                    """
                            CREATE TABLE big_sym AS (
                                SELECT
                                    CASE
                                        WHEN x = 1 THEN ''
                                        WHEN x = 2 THEN '\uD83D\uDE80'
                                        WHEN x = 3 THEN '\uD83D\uDE00_mix'
                                        WHEN x % 500 = 0 THEN NULL
                                        ELSE 'sym_' || x
                                    END::SYMBOL s,
                                    x v
                                FROM long_sequence(5_000)
                            )""",
                    context
            );
            engine.execute(
                    "INSERT INTO big_sym VALUES ('sym_42', 10_042), ('\uD83D\uDE80', 10_002), ('', 10_001), (NULL, 10_000)",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE small_sym AS (
                                SELECT
                                    CASE
                                        WHEN x = 1 THEN ''
                                        WHEN x = 2 THEN '\uD83D\uDE80'
                                        WHEN x = 3 THEN '\uD83D\uDE00_mix'
                                        WHEN x = 4 THEN NULL
                                        WHEN x <= 100 THEN 'sym_' || (x * 40)
                                        ELSE 'only_small_' || x
                                    END::SYMBOL s,
                                    x u
                                FROM long_sequence(150)
                            )""",
                    context
            );

            // Both table orders exercise BuildSide.SMALLER (building big_sym as master OR slave)
            // across INNER, LEFT, RIGHT, and FULL joins.
            for (String join : JOINS) {
                assertRows(
                        "SELECT a.s, a.u, b.s, b.v FROM small_sym a " + join + " big_sym b ON a.s = b.s",
                        compiler,
                        context
                );
                assertRows(
                        "SELECT a.s, a.v, b.s, b.u FROM big_sym a " + join + " small_sym b ON a.s = b.s",
                        compiler,
                        context
                );
            }

            // > 65_536 distinct symbols: exercise BOTH sides of the `probeInputSize > 2L * symbolCount` flip
            engine.execute(
                    "CREATE TABLE huge_sym AS (SELECT ('h_' || x)::SYMBOL s, x v FROM long_sequence(70_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE probe_small AS (SELECT ('h_' || (x * 60))::SYMBOL s, x u FROM long_sequence(1_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE probe_large AS (SELECT ('h_' || ((x % 75_000) + 1))::SYMBOL s, x u FROM long_sequence(150_000))",
                    context
            );
            for (String join : JOINS) {
                assertRows(
                        "SELECT count(*) c, sum(a.u) su, sum(b.v) sv FROM probe_small a " + join + " huge_sym b ON a.s = b.s",
                        compiler,
                        context
                );
                assertRows(
                        "SELECT count(*) c, sum(a.u) su, sum(b.v) sv FROM probe_large a " + join + " huge_sym b ON a.s = b.s",
                        compiler,
                        context
                );
            }
        });
    }

    @Test
    public void testWideBuildRowsWithVarlenTypesAcrossKindsAndCursorReuse() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE p_wide AS (
                                SELECT
                                    CASE WHEN x % 17 = 0 THEN NULL ELSE x % 70 END k,
                                    x r,
                                    ('p_' || x)::VARCHAR tag
                                FROM long_sequence(120)
                            )""",
                    context
            );
            // 20 columns (> 128 B build row) covering VARCHAR, STRING, SYMBOL, BINARY, UUID, DECIMAL(38, 2), DOUBLE[], and LONGs
            engine.execute(
                    """
                            CREATE TABLE b_wide AS (
                                SELECT
                                    CASE WHEN x % 19 = 0 THEN NULL ELSE x % 80 END k,
                                    x r,
                                    CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE ('vc_\u03B1\u03B2_' || x) END::VARCHAR v1,
                                    CASE WHEN x % 8 = 0 THEN NULL WHEN x % 13 = 0 THEN '' ELSE ('str_\uD83D\uDE80_' || x) END::STRING s1,
                                    CASE WHEN x % 9 = 0 THEN NULL ELSE ('sym_' || (x % 30)) END::SYMBOL sym,
                                    CASE WHEN x % 6 = 0 THEN NULL ELSE rnd_uuid4() END u,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE (x * 123)::DECIMAL(38, 2) END d,
                                    CASE WHEN x % 10 = 0 THEN NULL ELSE rnd_bin(1, 16, 0) END bin,
                                    CASE WHEN x % 7 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 0.5)::DOUBLE] END arr,
                                    x + 1 c1, x + 2 c2, x + 3 c3, x + 4 c4, x + 5 c5,
                                    x + 6 c6, x + 7 c7, x + 8 c8, x + 9 c9, x + 10 c10, x + 11 c11
                                FROM long_sequence(90)
                            )""",
                    context
            );

            for (String join : JOINS) {
                final String sql = "SELECT p.k, p.r, p.tag, b.k bk, b.v1, b.s1, b.sym, b.u, b.d, b.bin, b.arr, "
                        + "b.c1, b.c2, b.c3, b.c4, b.c5, b.c6, b.c7, b.c8, b.c9, b.c10, b.c11 "
                        + "FROM p_wide p " + join + " b_wide b ON p.k = b.k";
                assertRows(sql, compiler, context);

                // Reuse the same compiled factory across two executions AND `cursor.toTop()`.
                final String expected = rows(sql, QueryEngine.LEGACY, compiler, context);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(sql + " pass 1", expected, rows(factory, context));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink sink1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink1);
                        final String[] p1 = sink1.toString().split("\n", 2);
                        TestUtils.assertEquals(sql + " pass 2", expected, p1[0] + "\n" + p1[1].lines().sorted().collect(Collectors.joining("\n")));
                        cursor.toTop();
                        final StringSink sink2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink2);
                        final String[] p2 = sink2.toString().split("\n", 2);
                        TestUtils.assertEquals(sql + " toTop", expected, p2[0] + "\n" + p2[1].lines().sorted().collect(Collectors.joining("\n")));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testImpliedKeyOuterJoinVolatileResidualNoDroppedRows() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final String[][] typeSpecs = {
                    {"INT", "null"},
                    {"VARCHAR", "null"},
                    {"BYTE", "0::BYTE"},
                    {"SHORT", "0::SHORT"},
                    {"CHAR", "0::CHAR"},
                    {"BOOLEAN", "false"},
            };
            final String[] joinTypes = {"LEFT", "RIGHT", "FULL"};
            final String[] onPredicates = {"rnd_boolean()", "rnd_int(0, 1, 0) = 1"};

            for (String joinType : joinTypes) {
                final String expectedOp = switch (joinType) {
                    case "LEFT" -> "Hash Left Join";
                    case "RIGHT" -> "Hash Right Join";
                    default -> "Hash Full Join";
                };
                for (String[] spec : typeSpecs) {
                    final String type = spec[0];
                    final String sentinel = spec[1];
                    engine.execute("DROP TABLE IF EXISTS ik_a", context);
                    engine.execute("DROP TABLE IF EXISTS ik_b", context);
                    engine.execute("CREATE TABLE ik_a (id INT, k " + type + ")", context);
                    engine.execute("CREATE TABLE ik_b (id INT, k " + type + ")", context);
                    if (joinType.equals("RIGHT")) {
                        engine.execute("INSERT INTO ik_a VALUES (1, " + sentinel + ")", context);
                        engine.execute("INSERT INTO ik_b SELECT x::INT, " + sentinel + " FROM long_sequence(100)", context);
                    } else {
                        engine.execute("INSERT INTO ik_a SELECT x::INT, " + sentinel + " FROM long_sequence(100)", context);
                        engine.execute("INSERT INTO ik_b VALUES (1, " + sentinel + ")", context);
                    }

                    for (String on : onPredicates) {
                        for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                            final String sql = "SELECT " + hint + "count() FROM ik_a a " + joinType + " JOIN ik_b b ON " + on + " WHERE a.k = b.k";
                            final String plan = rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context);
                            TestUtils.assertContains(plan, expectedOp);
                            final String out = rows(sql, QueryEngine.BATCH, compiler, context);
                            final long count = Long.parseLong(out.split("\n")[1].trim());
                            if (joinType.equals("FULL")) {
                                Assert.assertTrue(sql + " (" + type + ") dropped rows: " + count, count >= 100L);
                            } else {
                                Assert.assertEquals(sql + " (" + type + ") dropped rows", 100L, count);
                            }
                        }
                    }

                    // Alternating stateful residual: verify strictly 100 evaluations (zero double-evals) and zero dropped rows.
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return (count & 1) == 0;
                        }
                    });
                    final String counterSql = "SELECT /*+ parallel(1) */ count() FROM ik_a a " + joinType + " JOIN ik_b b ON test_latched_counter() WHERE a.k = b.k";
                    final long counterCount = Long.parseLong(rows(counterSql, QueryEngine.BATCH, compiler, context).split("\n")[1].trim());
                    Assert.assertEquals(counterSql + " (" + type + ") must evaluate each pair strictly once", 100, TestLatchedCounterFunctionFactory.getCount());
                    if (joinType.equals("FULL")) {
                        Assert.assertTrue(counterSql + " (" + type + ") dropped rows: " + counterCount, counterCount >= 100L);
                    } else {
                        Assert.assertEquals(counterSql + " (" + type + ") dropped rows", 100L, counterCount);
                    }
                }
            }
        });
    }

    private static void assertOnWorkers(JoinTest test) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("batch-join", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    // the drivers of a few rows show what those of many do
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        test.run(engine, compiler, context);
                    } finally {
                        // a query of the next test would call what this one leaves
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                },
                configuration,
                LOG
        ));
    }

    /**
     * Expects a plan with {@code operation} on four drivers, whose first two scans read {@code first} and {@code second},
     * with {@code note} or none, and the rows of legacy.
     */
    private static void assertPlan(String sql, String operation, String first, String second, @Nullable String note, SqlCompiler compiler,
                                   SqlExecutionContext context) throws Exception {
        assertRows(sql, compiler, context);
        final String plan = rows("EXPLAIN " + sql, QueryEngine.BATCH, compiler, context);
        Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains(operation) && line.endsWith(" 4 |")));
        int scan = -1;
        for (String table : new String[]{first, second}) {
            scan = plan.indexOf("Table Scan", scan + 1);
            Assert.assertTrue(plan, scan >= 0);
            TestUtils.assertContains(plan.substring(scan, plan.indexOf('\n', scan)), "| " + table + " ");
        }
        if (note != null) {
            TestUtils.assertContains(plan, note);
        } else {
            TestUtils.assertNotContains(plan, "builds the input that reports fewer rows");
        }
    }

    private static void assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        assertRows(sql, sql, compiler, context);
    }

    /**
     * Expects the rows of {@code reference} on legacy, in any order, from {@code sql} in the drivers and on one thread.
     */
    private static void assertRows(String sql, String reference, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String expected = rows(reference, QueryEngine.LEGACY, compiler, context);
        TestUtils.assertEquals(sql, expected, rows(sql, QueryEngine.BATCH, compiler, context));
        final String serial = sql.contains("/*+ ") ? sql.replace("/*+ ", "/*+ parallel(1) ") : sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
        TestUtils.assertEquals(serial, expected, rows(serial, QueryEngine.BATCH, compiler, context));
    }

    /**
     * The rows of {@code sql} under their header, sorted by their text but for the lines of a plan.
     */
    private static String rows(String sql, QueryEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return sql.startsWith("EXPLAIN ") ? text(factory, context) : rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final String[] lines = text(factory, context).split("\n", 2);
        return lines[0] + "\n" + lines[1].lines().sorted().collect(Collectors.joining("\n"));
    }

    private static String text(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface JoinTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
