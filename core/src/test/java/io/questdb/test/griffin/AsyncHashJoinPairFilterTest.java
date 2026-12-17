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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The parallel hash join with filters over its pairs: a LEFT join's ON residual, the part of its ON
 * condition beyond the keys, and the post-join WHERE conjuncts that the join's rows make resolvable,
 * which the planner absorbs into the join. Both run on the workers, for each pair of a probe row and
 * one of its matches, and the rows, their order, types and symbol tables match the ordinary plan of
 * the same SQL, whose filters run in its join and in a filter over the join. A filter that the
 * workers cannot run, and a post-join filter whose value is a runtime constant, keep the ordinary
 * plan's paths. A LEFT join's residual that reads the probe row alone, and, for a later stage of a
 * stack, the stages before it, runs once per such row whose key has a match, as the serial join runs
 * it, which test_latched_counter() counts in both plans.
 */
public class AsyncHashJoinPairFilterTest extends AbstractCairoTest {
    // A LEFT join of pa and pb under an ON residual that reads pa alone and holds for every row of pa,
    // see createLeftOnlyResidualTables().
    private static final String LEFT_ONLY_ALL = "SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 0 AND test_latched_counter()";
    // Its rows: each row of pa with its matches newest first, id 3 through the NULL keys, and id 4 with
    // NULLs, as no row of pb holds its key.
    private static final String LEFT_ONLY_ALL_ROWS = """
            id\tv
            1\t12
            1\t11
            1\t10
            2\t12
            2\t11
            2\t10
            3\t30
            4\tnull
            5\t21
            5\t20
            """;
    // The same join under a residual that holds for ids 4 and 5 alone, in the order of the ids.
    private static final String LEFT_ONLY_LATE = "SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 3 AND test_latched_counter() ORDER BY pa.id, pb.v";
    private static final String LEFT_ONLY_LATE_ROWS = """
            id\tv
            1\tnull
            2\tnull
            3\tnull
            4\tnull
            5\t20
            5\t21
            """;
    // ON residuals of t LEFT JOIN d ON t.k = d.k, each beyond the key.
    private static final String[] RESIDUALS = {
            // No pair passes, some do, and every pair does.
            "d.w < 0",
            "d.w > t.v",
            "d.w % 3 = 0",
            "d.w > 0",
            // SYMBOL columns of both inputs, whose dictionaries differ, and SYMBOL constants of each.
            "d.s <> t.sym",
            "d.s = 's2'",
            "t.sym IN ('s1', 's3') AND d.w % 2 = 0",
            // NULLs on both sides, and residuals that read the probe row alone, which run once per probe
            // row with a match: over INT, SYMBOL, STRING with NULLs, the designated TIMESTAMP and a
            // DECIMAL that a cast computes.
            "d.vch IS NULL OR t.str IS NULL",
            "t.v % 4 = 0",
            "t.sym IN ('s1', 's3')",
            "t.str ~ 'str[24]'",
            "t.ts > '2024-01-01T03:00:00.000000Z'",
            "(t.v * 10)::DECIMAL(5,0) > 100::DECIMAL(5,0)",
            // A regex, which is not thread safe, so that each worker runs a copy of its own.
            "d.vch ~ 'v[12]'",
    };
    // Post-join filters of t JOIN d ON t.k = d.k, each of which reads both inputs.
    private static final String[] INNER_POST_FILTERS = {
            "d.w < t.v",
            "d.w > t.v",
            "d.w + t.v > 1_000",
            "d.s = 's2' OR t.v < 10",
            "d.s <> t.sym",
            "d.vch ~ 'v[13]' OR t.str ~ 'str[24]'",
    };
    // Post-join filters of t LEFT JOIN d ON t.k = d.k.
    private static final String[] POST_FILTERS = {
            // The anti-join, which keeps the probe rows without a match.
            "d.w IS NULL",
            "d.w IS NOT NULL AND d.w < t.v",
            "coalesce(d.w, 0) + t.v > 40",
            "d.s = 's2' OR t.v < 10",
            "d.s = t.sym OR d.w IS NULL",
            "d.s <> t.sym AND t.v % 3 <> 0",
            "d.vch ~ 'v[13]' OR t.str ~ 'str[24]'",
    };

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @After
    public void restorePageFrameSizes() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @Test
    public void testAntiJoinOverLeftMisses() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The rows of t whose key d lacks: keys 5 and 6, since d's keys run from 0 to 4. A NULL key
            // of t matches d's NULL keys, as in the ordinary join, so it is no miss.
            final String sql = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL AND t.v < 30";
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tv\tw
                            5\t5\tnull
                            6\t6\tnull
                            5\t12\tnull
                            6\t13\tnull
                            5\t19\tnull
                            6\t20\tnull
                            5\t26\tnull
                            """);
            TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "postJoinFilter: d.w=null");
            // A residual that every pair fails turns every row into a miss, which the anti-join keeps.
            assertParallelHashJoin("SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w < 0 WHERE d.w IS NULL", sqlExecutionContext);
        });
    }

    @Test
    public void testHandComputedResiduals() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT k, x * 10 v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d (k INT, s STRING, w LONG)");
            execute("INSERT INTO d VALUES (1, 'one', 5), (2, 'two-a', 25), (2, 'two-b', 5), (2, 'two-c', 30), (3, 'three', 1)");
            // Some pairs fail: key 2's matches come newest first, and the one that fails drops out; key
            // 3's only match fails, so its row reads NULLs, as key 4's, which has no match.
            assertQuery("SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ts\tw
                            1\tone\t5
                            2\ttwo-c\t30
                            2\ttwo-a\t25
                            3\t\tnull
                            4\t\tnull
                            """);
            // Every pair fails: one row with NULLs per probe row.
            assertQuery("SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > 100")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ts\tw
                            1\t\tnull
                            2\t\tnull
                            3\t\tnull
                            4\t\tnull
                            """);
            // A post-join filter over a residual applies to the rows the residual leaves, NULL rows
            // included.
            assertQuery("SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 10 WHERE d.w IS NULL OR d.w > 26")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\ts\tw
                            2\ttwo-c\t30
                            3\t\tnull
                            4\t\tnull
                            """);
            for (String sql : new String[]{
                    "SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 10",
                    "SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > 100",
                    "SELECT t.k, d.s, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 10 WHERE d.w IS NULL OR d.w > 26",
            }) {
                assertParallelHashJoin(sql, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testLeftOnlyResidualAcrossExecutions() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            // A column that pt adds after its first five rows reads NULL in them, and 7 in the row of id
            // 6, which meets pb's rows of key 1. The residual over it holds for ids 1 to 5 and runs for
            // the four of them that meet a row; or holds for id 6 alone and runs for it alone.
            execute("CREATE TABLE pt AS (SELECT * FROM pa)");
            execute("ALTER TABLE pt ADD COLUMN c INT");
            execute("INSERT INTO pt VALUES (6, 1, 1, 'hit_6', 7)");
            final String columnTop = "SELECT pt.id, pb.v FROM pt LEFT JOIN pb ON pt.y = pb.k AND pt.c IS NULL AND test_latched_counter()";
            assertQuery(columnTop)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\t12
                            1\t11
                            1\t10
                            2\t12
                            2\t11
                            2\t10
                            3\t30
                            4\tnull
                            5\t21
                            5\t20
                            6\tnull
                            """);
            assertCalls(columnTop, 4);
            final String columnValue = "SELECT pt.id, pb.v FROM pt LEFT JOIN pb ON pt.y = pb.k AND pt.c > 0 AND test_latched_counter()";
            assertQuery(columnValue)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\tnull
                            6\t12
                            6\t11
                            6\t10
                            """);
            assertCalls(columnValue, 1);

            // One factory over a probe table that a TRUNCATE empties and an INSERT fills again: an empty
            // probe joins no row and runs no residual.
            execute("CREATE TABLE pz AS (SELECT * FROM pa)");
            final String truncated = "SELECT pz.id, pb.v FROM pz LEFT JOIN pb ON pz.y = pb.k AND pz.id > 0 AND test_latched_counter()";
            try (RecordCursorFactory factory = select(truncated)) {
                Assert.assertNotNull(find(factory));
                Assert.assertEquals(4, countCalls(factory));
                execute("TRUNCATE TABLE pz");
                Assert.assertEquals(0, countCalls(factory));
                Assert.assertEquals("", rows(result(factory, sqlExecutionContext)));
                execute("INSERT INTO pz SELECT * FROM pa");
                Assert.assertEquals(4, countCalls(factory));
                Assert.assertEquals(ordinary(truncated, sqlExecutionContext), result(factory, sqlExecutionContext));
            }

            // One factory runs the residual once per row of pa with a match in each execution, and reads
            // the rows that an insert into the build adds: id 4 then meets pb's row of key 3.
            try (RecordCursorFactory factory = select(LEFT_ONLY_ALL)) {
                Assert.assertNotNull(find(factory));
                for (int execution = 0; execution < 2; execution++) {
                    Assert.assertEquals(4, countCalls(factory));
                }
                execute("INSERT INTO pb VALUES (3, 31)");
                Assert.assertEquals(5, countCalls(factory));
                Assert.assertEquals(ordinary(LEFT_ONLY_ALL, sqlExecutionContext), result(factory, sqlExecutionContext));
            }
            assertQuery(LEFT_ONLY_ALL)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\t12
                            1\t11
                            1\t10
                            2\t12
                            2\t11
                            2\t10
                            3\t30
                            4\t31
                            5\t21
                            5\t20
                            """);
            assertCalls(LEFT_ONLY_ALL, 5);
        });
    }

    @Test
    public void testLeftOnlyResidualFailures() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            // The residual fails on the row of id 4, which meets no row of pb and two of pc: the operator
            // runs it only for a row with a match, as the serial join does, so the join with pb returns
            // its rows, and the join with pc fails, in either plan, with the residual's error.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    // Column 0 of the joined row is pa.id.
                    if (rec.getInt(0) == 4) {
                        throw CairoException.nonCritical().put("test failure at id 4");
                    }
                    return true;
                }
            });
            assertParallelHashJoin(LEFT_ONLY_ALL, sqlExecutionContext);
            final String failing = "SELECT pa.id, pc.w FROM pa LEFT JOIN pc ON pa.y = pc.k AND pa.id > 0 AND test_latched_counter()";
            final String expected = error(failing, false, sqlExecutionContext);
            TestUtils.assertContains(expected, "test failure at id 4");
            Assert.assertEquals(expected, error(failing, true, sqlExecutionContext));
            // The tables still answer, and the residual runs once per row with a match: ids 1, 2, 4 and
            // 5 meet rows of pc.
            TestLatchedCounterFunctionFactory.reset(null);
            assertCalls(LEFT_ONLY_ALL, 4);
            assertCalls(failing, 4);

            // A residual that cannot compute its value for the row of tq whose p is 10, as 10,000 does
            // not fit DECIMAL(4,0), fails only a join whose build holds that row's key: pb lacks key 3,
            // pc holds it.
            execute("CREATE TABLE tq (k INT, p LONG)");
            execute("INSERT INTO tq VALUES (1, 1), (2, 3), (3, 10)");
            final String poison = "(tq.p * 1000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            final String lacking = "SELECT tq.k, tq.p, pb.v FROM tq LEFT JOIN pb ON tq.k = pb.k AND " + poison;
            assertParallelHashJoin(lacking, sqlExecutionContext);
            assertQuery(lacking)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            k\tp\tv
                            1\t1\t12
                            1\t1\t11
                            1\t1\t10
                            2\t3\t21
                            2\t3\t20
                            3\t10\tnull
                            """);
            final String holding = "SELECT tq.k, tq.p, pc.w FROM tq LEFT JOIN pc ON tq.k = pc.k AND " + poison;
            final String castError = error(holding, false, sqlExecutionContext);
            TestUtils.assertContains(castError, "inconvertible value: 10000 [LONG -> DECIMAL(4,0)]");
            Assert.assertEquals(castError, error(holding, true, sqlExecutionContext));
            assertParallelHashJoin(lacking, sqlExecutionContext);
        });
    }

    @Test
    public void testLeftOnlyResidualInSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            createTables();
            final String join = "pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 3 AND test_latched_counter()";
            // GROUP BY over the join: the residual reads the probe, so the fused GROUP BY does not take
            // the join.
            final String groupBy = "SELECT pa.id, count(pb.v) c FROM " + join + " GROUP BY pa.id ORDER BY pa.id";
            assertQuery(groupBy)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tc
                            1\t0
                            2\t0
                            3\t0
                            4\t0
                            5\t2
                            """);
            assertCalls(groupBy, 1);
            // A CTE, and a sub-query under a WHERE over the build's column.
            final String cte = "WITH j AS (SELECT pa.id, pb.v FROM " + join + ") SELECT id, v FROM j ORDER BY id, v";
            assertQuery(cte).noLeakCheck().returns(LEFT_ONLY_LATE_ROWS);
            assertCalls(cte, 1);
            final String subQuery = "SELECT * FROM (SELECT pa.id, pb.v FROM " + join + ") WHERE v IS NULL OR v > 20";
            assertQuery(subQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\t21
                            """);
            assertCalls(subQuery, 1);
            // ORDER BY under a LIMIT and a negative LIMIT: the sort reads every row of the join.
            final String first = "SELECT pa.id, pb.v FROM " + join + " ORDER BY pa.id, pb.v LIMIT 3";
            assertQuery(first)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            """);
            assertCalls(first, 1);
            final String last = "SELECT pa.id, pb.v FROM " + join + " ORDER BY pa.id, pb.v LIMIT -2";
            assertQuery(last)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv
                            5\t20
                            5\t21
                            """);
            assertCalls(last, 1);
            // A LIMIT without ORDER BY, of the join's own query and over a sub-query, which reaches the
            // join: the operator returns the ordinary plan's first rows.
            for (String limited : new String[]{
                    LEFT_ONLY_ALL + " LIMIT 4",
                    "SELECT * FROM (" + LEFT_ONLY_ALL + ") LIMIT 4",
            }) {
                assertParallelHashJoin(limited, sqlExecutionContext);
                assertQuery(limited)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tv
                                1\t12
                                1\t11
                                1\t10
                                2\t12
                                """);
            }
            // Both branches of a UNION ALL, each a join of its own.
            final String unionAll = "SELECT pa.id, pb.v FROM " + join + " UNION ALL SELECT pa.id, pb.v FROM " + join;
            Assert.assertEquals(12, ordinaryRowCount(unionAll, sqlExecutionContext));
            assertCalls(unionAll, 2);
            // A LATERAL join's correlated condition over pa alone becomes the join's residual.
            final String lateral = "SELECT pa.id, l.v FROM pa LEFT JOIN LATERAL (SELECT pb.v FROM pb WHERE pb.k = pa.y AND pa.id > 3) l ORDER BY pa.id, l.v";
            TestUtils.assertContains(assertParallelHashJoin(lateral, sqlExecutionContext), "onFilter: 3<pa.id");
            assertQuery(lateral).noLeakCheck().returns(LEFT_ONLY_LATE_ROWS);
            // A probe filter over a SYMBOL column, which the operator runs before the join: t's rows of
            // s1 whose v is a multiple of 3 are those of v = 9, 21, 33, 45 and 57; the key of v = 33 is
            // 5, which d lacks, and those of v = 9 and v = 45 are NULL, which matches d's NULL keys.
            final String probeFiltered = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND t.v % 3 = 0 AND test_latched_counter() WHERE t.sym = 's1'";
            assertCalls(probeFiltered, 4);
            // EXPLAIN prints the residual as the residual of any LEFT join.
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            assertQuery(LEFT_ONLY_ALL)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pa
                                    Build
                                      joinType: left outer
                                      condition: pb.k=pa.y
                                      buildPayload: copied when the probe is large enough
                                      onFilter: (0<pa.id and test_latched_counter())
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: pb
                            """);
        });
    }

    @Test
    public void testLeftOnlyResidualOfFirstStageOfStack() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            // The first stage's residual reads pa alone, and its counter runs for id 5 alone: ids 1 to 3
            // meet rows of pb but fail pa.id > 3 first, and id 4 meets none. The stage hands the later
            // stage ids 1 to 4 with NULLs for pb, and id 5 with its two rows of pb, newest first; the later
            // stage joins each of them with pc's rows of its key, newest first: two for ids 1, 2 and 4,
            // none for id 3 and one for id 5.
            final String join = "pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 3 AND test_latched_counter() LEFT JOIN pc ON pc.k = pa.y";
            final String select = "SELECT pa.id, pb.v, pc.w FROM " + join;
            assertLaterStageCalls(select, 2, 9, 1);
            assertQuery(select)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv\tw
                            1\tnull\t101
                            1\tnull\t100
                            2\tnull\t101
                            2\tnull\t100
                            3\tnull\tnull
                            4\tnull\t301
                            4\tnull\t300
                            5\t21\t200
                            5\t20\t200
                            """);
            // A count, whose tasks count the later stage's chains rather than walk them.
            final String count = "SELECT count(*) FROM " + join;
            assertQuery(count)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            9
                            """);
            assertCalls(count, 1);
            // A residual of the later stage over pb's column alone runs once per row of the first stage
            // that meets pc: it fails over the NULLs of ids 1, 2 and 4 before it calls the counter, and
            // holds for id 5's two rows, which add two calls to the first stage's one.
            final String both = select + " AND pb.v > 0 AND test_latched_counter()";
            assertLaterStageCalls(both, 2, 6, 3);
            assertQuery(both)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv\tw
                            1\tnull\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\tnull\tnull
                            5\t21\t200
                            5\t20\t200
                            """);
        });
    }

    @Test
    public void testLeftOnlyResidualOfLaterStage() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            // A later stage's residual that reads the probe row and the stages before it alone holds the
            // same value for each of the stage's pairs of one of their rows, so it runs once per such row
            // whose key has a match. pa LEFT JOIN pb yields ten rows: three for each of ids 1 and 2, one
            // for each of ids 3 and 4, and two for id 5; their keys meet two rows of pc for ids 1, 2 and
            // 4, none for id 3 and one for id 5.
            // Over pb's column: the nine rows that meet pc but id 4's, whose pb.v is NULL.
            assertLaterStageCalls(
                    "SELECT pa.id, pb.v, pc.w FROM pa LEFT JOIN pb ON pa.y = pb.k LEFT JOIN pc ON pc.k = pa.y AND pb.v > 0 AND test_latched_counter()",
                    2,
                    16,
                    8
            );
            // Over pa's column: the nine rows that meet pc.
            assertLaterStageCalls(
                    "SELECT pa.id, pb.v, pc.w FROM pa LEFT JOIN pb ON pa.y = pb.k LEFT JOIN pc ON pc.k = pa.y AND pa.id > 0 AND test_latched_counter()",
                    2,
                    17,
                    9
            );
            // Over pb's and pc's columns in a third stage: the first two stages yield 17 rows, of which
            // 16 meet pd, and id 4's two read a NULL pb.v.
            assertLaterStageCalls(
                    "SELECT pa.id, pb.v, pc.w, pd.w dw FROM pa LEFT JOIN pb ON pa.y = pb.k LEFT JOIN pc ON pc.k = pa.y"
                            + " LEFT JOIN pd ON pd.k = pa.y AND pb.v + pc.w > 100 AND test_latched_counter()",
                    3,
                    29,
                    14
            );
            // An INNER first join that swaps its inputs, as pa is the smaller one: the second stage's
            // residual reads pa's column off the first stage's build. pa JOIN big yields eight rows,
            // each of which meets pc.
            final String swapped = "SELECT pa.id, big.z, pc.w FROM pa JOIN big ON pa.y = big.k LEFT JOIN pc ON pc.k = pa.y AND pa.id > 0 AND test_latched_counter()";
            assertLaterStageCalls(swapped, 2, 14, 8);
            try (RecordCursorFactory factory = select(swapped)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(find(factory).getAtom().isSwapped());
                }
            }
        });
    }

    @Test
    public void testLeftOnlyResidualOverParquetProbe() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // t's first six hourly partitions in Parquet: a probe task decodes the columns that the
            // residual reads before it joins a frame.
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T06:00:00.000000Z'");
            for (String residual : new String[]{"t.str ~ 'str[24]'", "t.v % 4 = 0", "t.sym IN ('s1', 's3')"}) {
                for (String build : new String[]{"d", "u"}) {
                    final String sql = "SELECT t.k, t.v, t.str, d.w FROM t LEFT JOIN " + build + " d ON t.k = d.k AND " + residual + " AND test_latched_counter()";
                    assertCalls(sql, countCalls(sql, false));
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                        Assert.assertEquals(sql, 6, find(factory).getAtom().getParquetProbeFrameCount());
                    }
                }
            }
        });
    }

    @Test
    public void testLeftOnlyResidualRunsOncePerMasterRow() throws Exception {
        assertMemoryLeak(() -> {
            createLeftOnlyResidualTables();
            // An ON residual that reads the probe row alone holds the same value for each of the row's
            // pairs, so the operator runs it once per probe row whose key has a match, as the serial join
            // does: the row joins its matches unfiltered when the residual holds, and reads NULLs without
            // a walk of them when it fails. pa's ids 1, 2, 3 and 5 meet rows of pb, and id 4, which meets
            // none, never runs the residual.
            assertQuery(LEFT_ONLY_ALL).noLeakCheck().noRandomAccess().returns(LEFT_ONLY_ALL_ROWS);
            assertCalls(LEFT_ONLY_ALL, 4);
            // The residual fails for ids 1 to 3, which read NULLs, and holds for id 5.
            assertQuery(LEFT_ONLY_LATE).noLeakCheck().returns(LEFT_ONLY_LATE_ROWS);
            assertCalls(LEFT_ONLY_LATE, 1);
            // A regex, which is not thread safe, so that a worker runs a copy of its own: ids 1, 3 and 4
            // hold 'hit_', and id 4 meets no row.
            final String regex = "SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.y = pb.k AND pa.s ~ '^hit_' AND test_latched_counter() ORDER BY pa.id, pb.v";
            assertQuery(regex)
                    .noLeakCheck()
                    .returns("""
                            id\tv
                            1\t10
                            1\t11
                            1\t12
                            2\tnull
                            3\t30
                            4\tnull
                            5\tnull
                            """);
            assertCalls(regex, 2);
            // A count, whose tasks count the rows rather than write them.
            final String count = "SELECT count(*) FROM pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 3 AND test_latched_counter()";
            assertQuery(count)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            6
                            """);
            assertCalls(count, 1);
            // A build of one row per key, whose lookup positions the payload itself: id 3's NULL key meets
            // no row of pu.
            final String unique = "SELECT pa.id, pu.v FROM pa LEFT JOIN pu ON pa.y = pu.k AND pa.id <> 2 AND test_latched_counter()";
            assertQuery(unique)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\t10
                            2\tnull
                            3\tnull
                            4\t30
                            5\t20
                            """);
            assertCalls(unique, 3);
            // An empty build: no row meets a match, so none runs the residual.
            final String empty = "SELECT pa.id, pe.v FROM pa LEFT JOIN pe ON pa.y = pe.k AND pa.id > 0 AND test_latched_counter()";
            assertQuery(empty)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\tnull
                            """);
            assertCalls(empty, 0);
            // A post-join filter runs over the NULLs of a row whose residual fails, as over a pair.
            final String postFiltered = "SELECT pa.id, pb.v FROM pa LEFT JOIN pb ON pa.y = pb.k AND pa.id > 3 AND test_latched_counter() WHERE pb.v IS NULL OR pb.v > 20";
            TestUtils.assertContains(assertParallelHashJoin(postFiltered, sqlExecutionContext), "postJoinFilter: ");
            assertQuery(postFiltered)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tv
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\t21
                            """);
            assertCalls(postFiltered, 1);
            // The shared stepper template, and the stage's hidden copy from the first task.
            for (boolean isCopy : new boolean[]{false, true}) {
                useSteppers(isCopy);
                try {
                    assertCalls(LEFT_ONLY_ALL, 4);
                    assertStepperRuns(LEFT_ONLY_ALL, sqlExecutionContext, isCopy);
                } finally {
                    restoreSteppers();
                }
            }
            // Frames of one row, of three and of the default size, under the tasks' default cap of tuples
            // and under a cap of one tuple, which a task lifts to its frame's rows: a frame's
            // continuation resumes at a probe row's boundary, so each row runs the residual once.
            for (boolean isCapped : new boolean[]{false, true}) {
                if (isCapped) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
                }
                for (int frameRows : new int[]{1, 3, 0}) {
                    if (frameRows > 0) {
                        sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                    } else {
                        sqlExecutionContext.restoreToDefaultPageFrameSizes();
                    }
                    assertCalls(LEFT_ONLY_ALL, 4);
                    assertCalls(LEFT_ONLY_LATE, 1);
                    try (RecordCursorFactory factory = select(LEFT_ONLY_ALL)) {
                        Assert.assertEquals(4, countCalls(factory));
                        // Ids 1 and 2 meet three rows each, which reach the cap of a frame of three
                        // rows, or of the default size, which holds pa's five rows.
                        Assert.assertEquals(isCapped && frameRows != 1, find(factory).getAtom().getContinuationCount() > 0);
                    }
                }
            }
        });
    }

    @Test
    public void testPostFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (int frameRows : new int[]{1, 3, 1_000_000}) {
                sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                for (String filter : POST_FILTERS) {
                    assertPairFilter("SELECT t.k, t.v, t.sym, t.str, d.w, d.s, d.vch FROM t LEFT JOIN d ON t.k = d.k WHERE " + filter);
                    // A unique build, whose lookups position the payload themselves.
                    assertPairFilter("SELECT t.k, t.v, t.sym, t.str, d.w, d.s, d.vch FROM t LEFT JOIN u d ON t.k = d.k WHERE " + filter);
                }
                // An INNER join of a filtered probe, whose ordinary plan does not swap, with filters that
                // read both inputs: the optimiser pushes a filter of the build alone into the build.
                for (String filter : INNER_POST_FILTERS) {
                    assertPairFilter("SELECT t.k, t.v, t.sym, d.w, d.s FROM t JOIN d ON t.k = d.k WHERE t.v > 2 AND (" + filter + ")");
                    assertPairFilter("SELECT t.k, t.v, t.sym, d.w, d.s FROM t JOIN u d ON t.k = d.k WHERE t.v > 2 AND (" + filter + ")");
                }
                // A post-join filter under the ON residual of the same join.
                assertPairFilter("SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = 0 WHERE d.w IS NULL OR t.v > 30");
            }
        });
    }

    @Test
    public void testProjectionsUnderFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(3, 3);
            // Projections name the scans' columns in another order, some twice, so the filters' columns
            // map onto other frame columns, on both sides, the SYMBOL ones' symbol tables included.
            for (String sql : new String[]{
                    "SELECT t2.*, d2.* FROM (SELECT v, sym, k, ts, sym sym2 FROM t) t2 LEFT JOIN (SELECT vch, s, w, k FROM d) d2 ON t2.k = d2.k AND d2.s <> t2.sym2",
                    "SELECT t2.*, d2.* FROM (SELECT v, sym, k, ts FROM t WHERE v > 5) t2 LEFT JOIN (SELECT vch, s, w, k FROM d WHERE w > 3) d2 ON t2.k = d2.k WHERE d2.w IS NULL OR d2.s = t2.sym OR d2.vch ~ 'v[12]'",
                    "SELECT t2.*, d2.* FROM (SELECT v, sym, k, ts FROM t WHERE v > 5) t2 JOIN (SELECT vch, s, w, k FROM d) d2 ON t2.k = d2.k WHERE d2.s <> t2.sym AND d2.w < t2.v",
            }) {
                assertPairFilter(sql);
            }
        });
    }

    @Test
    public void testResiduals() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (int frameRows : new int[]{1, 3, 1_000_000}) {
                sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                for (String residual : RESIDUALS) {
                    final String on = " AND (" + residual + ")";
                    assertPairFilter("SELECT t.k, t.v, t.sym, t.str, d.w, d.s, d.vch FROM t LEFT JOIN d ON t.k = d.k" + on);
                    // A unique build, a SYMBOL key and a staged key.
                    assertPairFilter("SELECT t.k, t.v, t.sym, d.w, d.s, d.vch FROM t LEFT JOIN u d ON t.k = d.k" + on);
                    assertPairFilter("SELECT t.k, t.v, t.sym, d.w, d.s FROM t LEFT JOIN d ON t.sym = d.s" + on);
                    assertPairFilter("SELECT t.k, t.v, t.sym, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND t.sym = d.s" + on);
                    // A backward probe scan.
                    assertPairFilter("SELECT t.k, t.v, t.ts, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k" + on + " ORDER BY t.ts DESC");
                }
            }
        });
    }

    @Test
    public void testThrowingResidualAndPostFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // p * 1000 does not fit DECIMAL(4,0) for the one row with p = 10, whose key d holds, so a
            // filter that casts it fails on that row's pairs, in a frame between frames that pass.
            execute("CREATE TABLE tp AS (SELECT (x % 7)::INT k, CASE WHEN x = 46 THEN 10 ELSE x % 10 END p, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String poison = "(tp.p * 1000)::DECIMAL(4,0) > d.w::DECIMAL(4,0)";
            final String[] queries = {
                    "SELECT tp.k, tp.p, d.w FROM tp LEFT JOIN d ON tp.k = d.k AND " + poison,
                    "SELECT tp.k, tp.p, d.w FROM tp LEFT JOIN d ON tp.k = d.k WHERE " + poison,
                    "SELECT tp.k, tp.p, d.w FROM tp JOIN d ON tp.k = d.k WHERE tp.p >= 0 AND " + poison,
                    "SELECT tp.k, tp.p, d.w FROM tp LEFT JOIN u d ON tp.k = d.k AND " + poison,
            };
            sqlExecutionContext.changePageFrameSizes(3, 3);
            for (String sql : queries) {
                final String expected = error(sql, false, sqlExecutionContext);
                TestUtils.assertContains(expected, "inconvertible value: 10000 [LONG -> DECIMAL(4,0)]");
                Assert.assertEquals(sql, expected, error(sql, true, sqlExecutionContext));
            }
            // The tables still work, and so does the join with a filter that passes the row.
            final String safe = "(tp.p * 100)::DECIMAL(4,0) > d.w::DECIMAL(4,0)";
            assertParallelHashJoin("SELECT tp.k, tp.p, d.w FROM tp LEFT JOIN d ON tp.k = d.k AND " + safe, sqlExecutionContext);
            assertParallelHashJoin("SELECT tp.k, tp.p, d.w FROM tp LEFT JOIN d ON tp.k = d.k WHERE " + safe, sqlExecutionContext);
        });
    }

    @Test
    public void testRuntimeConstantAndUnsafeFiltersKeepTheirPaths() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE flag AS (SELECT true b FROM long_sequence(1))");
            // A whole post-join filter whose value is a runtime constant gates the join's output.
            final String gated = "SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE (SELECT b FROM flag LIMIT 1)";
            final String gatedPlan = assertParallelHashJoin(gated, sqlExecutionContext);
            Assert.assertFalse(gatedPlan, gatedPlan.contains("postJoinFilter"));
            try (RecordCursorFactory factory = select(gated)) {
                Assert.assertTrue(hasFactory(factory, RuntimeConstGateRecordCursorFactory.class));
            }
            // A post-join filter whose value may change within an execution runs over the join's rows,
            // in a filter of its own.
            final String unstable = "SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w > 2 OR systimestamp() < t.ts";
            final String unstablePlan = assertParallelHashJoin(unstable, sqlExecutionContext);
            Assert.assertFalse(unstablePlan, unstablePlan.contains("postJoinFilter"));
            TestUtils.assertContains(unstablePlan, "Filter filter: ");
            // An ON residual whose value may change within an execution keeps the ordinary plan.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k AND (d.w > 2 OR systimestamp() < t.ts)", sqlExecutionContext);
            // So do filters that cannot run in parallel, as a cast to SYMBOL, which makes a dictionary
            // of its own as it runs.
            assertOrdinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w::SYMBOL <> '3'", sqlExecutionContext);
            final String serialPlan = assertParallelHashJoin("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w::SYMBOL <> '3'", sqlExecutionContext);
            Assert.assertFalse(serialPlan, serialPlan.contains("postJoinFilter"));
            TestUtils.assertContains(serialPlan, "Filter filter: d.w::symbol!='3'");
        });
    }

    @Test
    public void testCompileUnderMemoryLimitLeaksNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The residual and the post-join filter are regexes, which have worker copies, and the
            // join is constructed twice, the second time with the post-join filter. A native memory
            // limit just above what the process holds fails the compile at each of its allocations in
            // turn; every failure releases what the compile took, as assertMemoryLeak checks, and the
            // first limit that admits the compile plans the operator.
            final String sql = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.vch ~ 'v[1-3]' WHERE d.w IS NULL OR t.str ~ 'str[12]'";
            final String expected = ordinary(sql, sqlExecutionContext);
            int failures = 0;
            for (long extra = 0; ; extra += 64) {
                RecordCursorFactory factory = null;
                try {
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + extra);
                    factory = select(sql);
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                    failures++;
                    continue;
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                try {
                    TestUtils.assertContains(plan(factory, sqlExecutionContext), "postJoinFilter: ");
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                } finally {
                    factory.close();
                }
                break;
            }
            Assert.assertTrue(failures > 0);
            assertParallelHashJoin(sql, sqlExecutionContext);
        });
    }

    @Test
    public void testConstructionFailureReleasesFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The residual and the post-join filter are regexes, which have worker copies. Both
            // accumulate on the spec so the factory constructs only once: failing the first
            // construction releases the spec and filters cleanly, and failing after 1 construction
            // succeeds (confirming only a single factory construction occurred).
            final String residual = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.vch ~ 'v[1-3]'";
            final String postFilter = residual + " WHERE d.w IS NULL OR t.str ~ 'str[12]'";
            for (String sql : new String[]{residual, postFilter}) {
                AsyncHashJoinRecordCursorFactory.setConstructorFailureForTesting(CairoException.nonCritical().put("injected construction failure"), 0);
                try {
                    assertExceptionNoLeakCheck(sql, 0, "injected construction failure");
                } finally {
                    AsyncHashJoinRecordCursorFactory.setConstructorFailureForTesting(null);
                }
                AsyncHashJoinRecordCursorFactory.setConstructorFailureForTesting(CairoException.nonCritical().put("injected construction failure"), 1);
                try {
                    assertParallelHashJoin(sql, sqlExecutionContext);
                } finally {
                    AsyncHashJoinRecordCursorFactory.setConstructorFailureForTesting(null);
                }
            }
        });
    }

    @Test
    public void testOrderByOverPostFilteredJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The serial filter over a join answers followedOrderByAdvice() with false, without asking
            // the join, and the operator that absorbed it answers so too; a parent that asks then
            // plans its sort as over the serial filter, which keeps the scan direction of the join.
            final String[] orderBys = {"t.ts DESC", "t.ts", "d.w, t.v", "t.v DESC"};
            for (String orderBy : orderBys) {
                for (String sql : new String[]{
                        "SELECT t.k, t.v, t.ts, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL OR d.w < t.v ORDER BY " + orderBy,
                        "SELECT t.k, t.v, t.ts, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > 3 WHERE d.w IS NULL OR d.w < t.v ORDER BY " + orderBy,
                        "SELECT t.k, t.v, t.ts, d.w FROM t JOIN d ON t.k = d.k WHERE t.v > 3 AND d.w < t.v ORDER BY " + orderBy,
                }) {
                    final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                    final String ordinaryPlan = ordinaryPlan(sql, sqlExecutionContext);
                    Assert.assertEquals(sql + '\n' + plan + '\n' + ordinaryPlan, ordinaryPlan.contains("Sort"), plan.contains("Sort"));
                }
            }
            // The left input scans backward and follows the advice, which the join without a post-join
            // filter reports, and the join with one does not.
            try (RecordCursorFactory factory = select("SELECT t.k, t.ts, d.w FROM t LEFT JOIN d ON t.k = d.k ORDER BY t.ts DESC")) {
                Assert.assertTrue(find(factory).followedOrderByAdvice());
            }
            try (RecordCursorFactory factory = select("SELECT t.k, t.ts, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL ORDER BY t.ts DESC")) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertFalse(join.followedOrderByAdvice());
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, join.getScanDirection());
            }
        });
    }

    @Test
    public void testPlanInsideScalarSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The join's plan prints inside an aggregate of the outer GROUP BY, which prints its
            // functions over its base metadata: the join prints its filters against the joined rows
            // and gives the plan sink back its metadata and mode, so the text that follows the
            // sub-query's plan reads as in the ordinary plan.
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            final String sql = "SELECT t.k, sum(CASE WHEN t.v > (SELECT max(d.w) FROM t t2 LEFT JOIN d ON t2.k = d.k WHERE d.w IS NULL OR d.s <> t2.sym) THEN t.v ELSE 0 END) s FROM t ORDER BY 1";
            final String plan = planText(sql);
            TestUtils.assertContains(plan, "postJoinFilter: (d.w=null or d.s!=t2.sym)");
            final String ordinaryPlan = ordinaryPlan(sql, sqlExecutionContext);
            final String tail = ordinaryPlan.substring(ordinaryPlan.lastIndexOf("Frame forward scan on: d") + "Frame forward scan on: d".length());
            Assert.assertTrue(ordinaryPlan, tail.startsWith(",v,0]))]"));
            Assert.assertTrue(plan, plan.endsWith(tail));
            // So with an ON residual, whose ordinary plan cannot print in this place: its join resolves
            // the residual's columns through a base factory that it does not have.
            final String residualPlan = planText(
                    "SELECT t.k, sum(CASE WHEN t.v > (SELECT max(d.w) FROM t t2 LEFT JOIN d ON t2.k = d.k AND d.w > t2.v WHERE d.w IS NULL OR d.s <> t2.sym) THEN t.v ELSE 0 END) s FROM t ORDER BY 1"
            );
            TestUtils.assertContains(residualPlan, "onFilter: t2.v<d.w");
            TestUtils.assertContains(residualPlan, "postJoinFilter: (d.w=null or d.s!=t2.sym)");
            Assert.assertTrue(residualPlan, residualPlan.endsWith(tail));
        });
    }

    @Test
    public void testPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            // The ON residual and the post-join filter print on the stage's Build node, against the
            // joined rows, as the ordinary plan prints its join's filter and the filter over it.
            assertQuery("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v WHERE d.w IS NULL OR d.s <> t.sym")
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
                                      buildPayload: copied when the probe is large enough
                                      onFilter: t.v<d.w
                                      postJoinFilter: (d.w=null or d.s!=t.sym)
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
            // With the probe's and the build's stolen filters, under an INNER join.
            assertQuery("SELECT t.k, d2.w FROM t JOIN (SELECT * FROM d WHERE w > 3) d2 ON t.k = d2.k WHERE t.v > 2 AND d2.w < t.v")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                  filter: 2<v
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                    Build
                                      joinType: inner
                                      condition: d2.k=t.k
                                      buildPayload: copied when the probe is large enough
                                      postJoinFilter: d2.w<t.v
                                      buildFilter: 3<w
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: d
                            """);
            // The ordinary plan of the same SQL prints the same filters.
            final String ordinaryPlan = ordinaryPlan("SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v WHERE d.w IS NULL OR d.s <> t.sym", sqlExecutionContext);
            TestUtils.assertContains(ordinaryPlan, "filter: (d.w=null or d.s!=t.sym)");
            TestUtils.assertContains(ordinaryPlan, "filter: t.v<d.w");
        });
    }

    @Test
    public void testSharedStepperTemplate() throws Exception {
        assertMemoryLeak(() -> {
            // A JVM that cannot define hidden classes hands every stage the shared stepper template,
            // whose loops over a stage's matches run here, under residuals and post-join filters, with
            // unique and repeated keys, INT, SYMBOL and staged keys, and both scan directions.
            useSteppers(false);
            try {
                createTables();
                sqlExecutionContext.changePageFrameSizes(3, 3);
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
                for (String build : new String[]{"d", "u"}) {
                    for (String on : new String[]{"t.k = d.k", "t.sym = d.s", "t.k = d.k AND t.sym = d.s"}) {
                        for (String sql : new String[]{
                                // A stage without filters, whose chains the consumer walks.
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on,
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " AND d.w % 3 = 0",
                                // A residual over the probe row alone, which runs once per probe row
                                // with a match.
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " AND t.v % 4 = 0",
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " AND t.v % 4 = 0 ORDER BY t.ts DESC",
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " WHERE d.w < t.v",
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " AND d.w % 3 = 0 ORDER BY t.ts DESC",
                                "SELECT t.k, t.v, d.w FROM t LEFT JOIN " + build + " d ON " + on + " WHERE d.w IS NULL OR d.w < t.v",
                                "SELECT t.k, t.v, d.w FROM t JOIN " + build + " d ON " + on + " WHERE t.v > 3 AND d.w < t.v",
                                "SELECT t.k, t.v, d.w FROM t JOIN " + build + " d ON " + on + " WHERE t.v > 3 AND d.w < t.v ORDER BY t.ts DESC",
                        }) {
                            assertParallelHashJoin(sql, sqlExecutionContext);
                            try (RecordCursorFactory factory = select(sql)) {
                                Assert.assertFalse(find(factory).getStepperClass(0).isHidden());
                            }
                        }
                    }
                }
            } finally {
                restoreSteppers();
            }
        });
    }

    @Test
    public void testToTopMidStream() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(2, 3);
            for (String sql : new String[]{
                    "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND d.vch ~ 'v[1-3]' WHERE d.w IS NULL OR d.w > t.v",
                    "SELECT t.k, t.v, d.w, d.s FROM t JOIN d ON t.k = d.k WHERE t.v > 3 AND d.s <> t.sym",
            }) {
                final String expected = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertNotNull(find(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // toTop() before the first read, after a few rows, and after the last row each
                        // read the whole result again, as the filters go back to the top too.
                        for (int stop : new int[]{0, 1, 5, 9, Integer.MAX_VALUE}) {
                            final String rows = printRows(cursor, factory.getMetadata(), stop);
                            Assert.assertTrue(sql + '\n' + rows, expected.startsWith(rows));
                            cursor.toTop();
                        }
                        Assert.assertEquals(expected, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                    }
                }
            }
        });
    }

    @Test
    public void testRuntimeConstantResidual() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The ordinary plan runs an ON residual whose value is a runtime constant per pair, as it
            // runs any residual, and so do the workers; a bind variable takes each execution's value.
            final String sql = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND (d.w > 10 OR $1)";
            for (boolean value : new boolean[]{false, true}) {
                bindVariableService.clear();
                bindVariableService.setBoolean(0, value);
                TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "onFilter: ");
            }
            bindVariableService.clear();
            bindVariableService.setLong(0, 15);
            final String postFilter = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL OR d.w > $1";
            TestUtils.assertContains(assertParallelHashJoin(postFilter, sqlExecutionContext), "postJoinFilter: ");
            // One factory runs each execution with that execution's values, in its residual and its
            // post-join filter.
            final String both = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > $1 WHERE d.w IS NULL OR d.w < t.v + $2";
            try (RecordCursorFactory factory = select(both)) {
                Assert.assertNotNull(find(factory));
                for (long[] values : new long[][]{{5, 0}, {20, 10}, {-1, 100}}) {
                    bindVariableService.clear();
                    bindVariableService.setLong(0, values[0]);
                    bindVariableService.setLong(1, values[1]);
                    Assert.assertEquals(ordinary(both, sqlExecutionContext), result(factory, sqlExecutionContext));
                }
            }
        });
    }

    /**
     * The tables of the joins under residuals that read their probe rows alone: pa, the probe, and the
     * builds of its joins on pa.y. pb repeats keys 1 and 2 and holds a NULL key, which matches pa's
     * NULL key: ids 1 and 2 meet three rows of pb each, id 3 one, id 4 none and id 5 two. pc and its
     * copy pd hold keys 1 and 3 twice and key 2 once, none NULL: ids 1, 2 and 4 meet two rows each, id
     * 3 none and id 5 one. pu holds one row per key, pe no row, and big two rows of each of pa's keys
     * and four of a key that pa lacks.
     */
    static void createLeftOnlyResidualTables() throws SqlException {
        execute("CREATE TABLE pa (id INT, x INT, y INT, s VARCHAR)");
        execute("INSERT INTO pa VALUES (1, 1, 1, 'hit_1'), (2, 2, 1, 'miss_2'), (3, null, null, 'hit_3'), (4, 3, 3, 'hit_4'), (5, 2, 2, 'miss_5')");
        execute("CREATE TABLE pb (k INT, v INT)");
        execute("INSERT INTO pb VALUES (1, 10), (1, 11), (1, 12), (2, 20), (2, 21), (null, 30)");
        execute("CREATE TABLE pc (k INT, w INT)");
        execute("INSERT INTO pc VALUES (1, 100), (1, 101), (2, 200), (3, 300), (3, 301)");
        execute("CREATE TABLE pd AS (SELECT * FROM pc)");
        execute("CREATE TABLE pu (k INT, v INT)");
        execute("INSERT INTO pu VALUES (1, 10), (2, 20), (3, 30)");
        execute("CREATE TABLE pe (k INT, v INT)");
        execute("CREATE TABLE big (k INT, z INT)");
        execute("INSERT INTO big VALUES (1, 1), (1, 2), (2, 3), (2, 4), (3, 5), (3, 6), (9, 7), (9, 8), (9, 9), (9, 10)");
    }

    // Asserts that the operator returns the ordinary plan's rows, in order, and that one execution of
    // either plan runs test_latched_counter() the given number of times.
    private static void assertCalls(String sql, int expectedCalls) throws SqlException {
        assertParallelHashJoin(sql, sqlExecutionContext);
        Assert.assertEquals(sql, expectedCalls, countCalls(sql, false));
        Assert.assertEquals(sql, expectedCalls, countCalls(sql, true));
    }

    // Asserts the stack's stage count, the ordinary plan's row count and the calls of the residual; see
    // assertCalls().
    private static void assertLaterStageCalls(String sql, int stageCount, long expectedRows, int expectedCalls) throws SqlException {
        TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "stages: " + stageCount);
        Assert.assertEquals(sql, expectedRows, ordinaryRowCount(sql, sqlExecutionContext));
        assertCalls(sql, expectedCalls);
    }

    // Compiles the query with the operator on or off, and returns the calls of test_latched_counter() in
    // one execution, see countCalls(RecordCursorFactory).
    private static int countCalls(String sql, boolean isParallel) throws SqlException {
        sqlExecutionContext.setParallelHashJoinEnabled(isParallel);
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(sql, isParallel, findAll(factory, sqlExecutionContext).size() > 0);
            return countCalls(factory);
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(true);
        }
    }

    // Reads every row of one execution of the factory, and returns how many times test_latched_counter()
    // ran in it.
    private static int countCalls(RecordCursorFactory factory) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
        }
        return TestLatchedCounterFunctionFactory.getCount();
    }

    private static void assertPairFilter(String sql) throws SqlException {
        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
            sqlExecutionContext.setJitMode(jitMode);
            final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
            Assert.assertTrue(sql + '\n' + plan, plan.contains("onFilter: ") || plan.contains("postJoinFilter: "));
        }
    }

    private static void createTables() throws Exception {
        execute("""
                CREATE TABLE t AS (
                    SELECT
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x % 7)::INT END k,
                        x v,
                        ('s' || (x % 4))::SYMBOL sym,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || (x % 6) END str,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(60)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        // d repeats its keys and inserts its symbols in another order than t, so equal texts have
        // different keys; u holds one row per key, and per SYMBOL.
        execute("""
                CREATE TABLE d AS (
                    SELECT
                        CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 5)::INT END k,
                        x w,
                        ('s' || (5 - x % 5))::SYMBOL s,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE 'v' || x END::VARCHAR vch,
                        timestamp_sequence('2023-12-31', 600_000_000) dts
                    FROM long_sequence(40)
                ) TIMESTAMP(dts) PARTITION BY HOUR
                """);
        execute("""
                CREATE TABLE u AS (
                    SELECT
                        (x % 6)::INT k,
                        x * 7 w,
                        ('s' || (6 - x))::SYMBOL s,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE 'v' || x END::VARCHAR vch
                    FROM long_sequence(6)
                )
                """);
    }

    private static String planText(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            return plan(factory, sqlExecutionContext);
        }
    }

    // Up to the given number of the cursor's next rows, as CursorPrinter prints them.
    private static String printRows(RecordCursor cursor, RecordMetadata metadata, int maxRows) {
        final StringSink sink = new StringSink();
        for (int rows = 0; rows < maxRows && cursor.hasNext(); rows++) {
            CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
        }
        return sink.toString();
    }

    private static boolean hasFactory(RecordCursorFactory factory, Class<?> type) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (type.isInstance(current)) {
                return true;
            }
        }
        return false;
    }
}
