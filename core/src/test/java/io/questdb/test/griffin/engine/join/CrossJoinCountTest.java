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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A count over a CROSS JOIN multiplies the row counts of its sides, so it runs each side's filter over that side's
 * rows at most once. {@code counted(x)} returns {@code x} and counts its evaluations, which a filter makes once per row
 * it scans.
 */
public class CrossJoinCountTest extends AbstractCairoTest {
    // t0 holds 10_000 rows over 7 daily partitions, and c = 1 on the 100 rows x = 1, 101, 201, ...
    private static final long T0_ROWS = 10_000;
    private static final AtomicLong evaluationCount = new AtomicLong();

    @Test
    public void testCountFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT count(*) FROM (SELECT * FROM t0 WHERE counted(c) = 1) CROSS JOIN t1";
            assertQuery(query).noLeakCheck().assertsPlan(
                    """
                            Count
                                Cross Join
                                    SelectedRecord
                                        Async Filter workers: 1
                                          filter: counted(c)=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t1
                            """
            );
            assertCount(query, 100 * 10, T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t0 WHERE c = 1", "SELECT count(*) FROM t1");
        });
    }

    @Test
    public void testCountFilteredMasterAndSlave() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT count(*) FROM (SELECT * FROM t0 WHERE counted(c) = 1) a CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 2) b";
            assertQuery(query).noLeakCheck().assertsPlan(
                    """
                            Count
                                Cross Join
                                    SelectedRecord
                                        Async Filter workers: 1
                                          filter: counted(c)=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                    Materialize
                                        SelectedRecord
                                            Async Filter workers: 1
                                              filter: counted(c)=2
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                            """
            );
            assertCount(query, 100 * 100, 2 * T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t0 WHERE c = 1", "SELECT count(*) FROM t0 WHERE c = 2");
        });
    }

    @Test
    public void testCountFilteredSlave() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT count(*) FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
            assertQuery(query).noLeakCheck().assertsPlan(
                    """
                            Count
                                Cross Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t1
                                    Materialize
                                        SelectedRecord
                                            Async Filter workers: 1
                                              filter: counted(c)=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                            """
            );
            assertCount(query, 10 * 100, T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t1", "SELECT count(*) FROM t0 WHERE c = 1");
        });
    }

    @Test
    public void testCountFilteredSlaveEmptyMaster() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT count(*) FROM (SELECT * FROM t1 WHERE k > 100) CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
            assertCount(query, 0, T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t1 WHERE k > 100", "SELECT count(*) FROM t0 WHERE c = 1");
        });
    }

    @Test
    public void testCountFilteredSlaveWithNoMatches() throws Exception {
        assertWithCounted(() -> {
            // the slave keeps no row, so the count reads no master row
            final String query = "SELECT count(*) FROM (SELECT * FROM t0 WHERE counted(c) = 1) a CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = -1) b";
            assertQuery(query).noLeakCheck().assertsPlan(
                    """
                            Count
                                Cross Join
                                    SelectedRecord
                                        Async Filter workers: 1
                                          filter: counted(c)=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                    Materialize
                                        SelectedRecord
                                            Async Filter workers: 1
                                              filter: counted(c)=-1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                            """
            );
            assertCount(query, 0, T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t0 WHERE c = 1", "SELECT count(*) FROM t0 WHERE c = -1");
        });
    }

    @Test
    public void testCountRightJoinTurnedInnerOverCrossJoin() throws Exception {
        assertWithCounted(() -> {
            // the WHERE clause rejects the NULL t0 rows that the RIGHT JOIN adds, so the join is INNER, and the CROSS
            // step with the filtered t0 joins last
            final String query = "SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE counted(t0.c) = 1";
            assertQuery(query).noLeakCheck().assertsPlan(
                    """
                            Count
                                Cross Join
                                    Hash Join Light
                                      condition: t2.k=t1.k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                    Materialize
                                        Async Filter workers: 1
                                          filter: counted(c)=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                            """
            );
            // t1 and t2 share the keys 0..9
            assertCount(query, 100 * 10, T0_ROWS);
            assertOracle(query, "SELECT count(*) FROM t0 WHERE c = 1", "SELECT count(*) FROM t1 JOIN t2 ON t2.k = t1.k");
        });
    }

    @Test
    public void testCountWithLimitSerialFilter() throws Exception {
        assertWithCounted(() -> assertCountWithLimitSerialFilter(true));
    }

    @Test
    public void testCountWithLimitSerialFilterUncachedSlave() throws Exception {
        // the count reads no column of the slave, so its copy holds no bytes and no budget stops it; an unstable
        // filter keeps the slave uncached instead
        assertWithCounted(() -> assertCountWithLimitSerialFilter(false));
    }

    @Test
    public void testEmptiedSlaveJoinCachesOnlyFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            // the LEFT join emits each row of its master once, NULL-extended, so only a filter in that master
            // makes its rewind compute rows again
            String query = "SELECT * FROM t1 CROSS JOIN (SELECT t0.c, t2.k FROM t0 LEFT JOIN t2 ON t0.c = t2.k AND 1 = 0)";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Empty table");
            assertQuery(query).noLeakCheck().assertsPlanNotContaining("Materialize");
            assertEvaluations(query, 10 * T0_ROWS, 0);
            query = "SELECT * FROM t1 CROSS JOIN (SELECT f.c, t2.k FROM (SELECT * FROM t0 WHERE counted(c) = 1) f LEFT JOIN t2 ON f.c = t2.k AND 1 = 0)";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, T0_ROWS);
        });
    }

    @Test
    public void testFilteredSlaveEmpty() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = -1)";
            assertQuery(query).noLeakCheck().withPlanContaining("Materialize").noRandomAccess().returns("k\tc\tts\n");
            assertEvaluations(query, 0, T0_ROWS);
        });
    }

    @Test
    public void testFilteredSlaveFiltersOncePerExecution() throws Exception {
        assertWithCounted(() -> {
            // the WHERE clause rejects the NULL t0 rows that the RIGHT JOIN adds, so both spellings join the CROSS step
            // with the filtered t0 last, and its copy spares each pair of t1 and t2 a pass of the filter over t0
            for (String join : new String[]{"RIGHT JOIN", "JOIN"}) {
                final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 " + join + " t2 ON t2.k = t1.k WHERE counted(t0.c) = 1";
                assertQuery(query).noLeakCheck().assertsPlan(
                        """
                                SelectedRecord
                                    Cross Join
                                        Hash Join Light
                                          condition: t2.k=t1.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                        Materialize
                                            Async Filter workers: 1
                                              filter: counted(c)=1
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                                """
                );
                // the 10 pairs of t1 and t2 join the 100 rows of t0 with c = 1
                assertEvaluations(query, 10 * 100, T0_ROWS);
                assertSqlCursors(
                        "SELECT t1.k, a.n, a.lo, a.hi FROM t1 CROSS JOIN (SELECT count(*) n, min(ts) lo, max(ts) hi FROM t0 WHERE c = 1) a ORDER BY t1.k",
                        "SELECT t1.k, count(*) n, min(t0.ts) lo, max(t0.ts) hi FROM t0 CROSS JOIN t1 " + join + " t2 ON t2.k = t1.k "
                                + "WHERE t0.c = 1 GROUP BY t1.k ORDER BY t1.k"
                );
            }
        });
    }

    @Test
    public void testFilterOverLimitedSlave() throws Exception {
        assertWithCounted(() -> {
            // the filter cannot go under the LIMIT, so it filters the rows the LIMIT passes on, once per execution
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM (SELECT * FROM t0 LIMIT 500) WHERE counted(c) = 1)";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize", "Filter filter: counted(c)=1", "Limit value: 500");
            // x = 1, 101, 201, 301 and 401 of the first 500 rows of t0 have c = 1, and each joins the 10 rows of t1
            assertEvaluations(query, 10 * 5, 500);
        });
    }

    @Test
    public void testFilteredSlaveJitModes() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c = 1";
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertQuery(query).noLeakCheck().assertsPlan(
                            """
                                    SelectedRecord
                                        Cross Join
                                            Hash Join Light
                                              condition: t2.k=t1.k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t2
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t1
                                            Materialize
                                                Async %sFilter workers: 1
                                                  filter: c=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t0
                                    """.formatted(jitMode == SqlJitMode.JIT_MODE_ENABLED ? "JIT " : "")
                    );
                    assertSqlCursors(
                            "SELECT t1.k, t0.ts FROM t1 CROSS JOIN (SELECT ts FROM t0 WHERE c = 1) t0 ORDER BY t1.k, t0.ts",
                            "SELECT * FROM (" + query + ") ORDER BY k, ts"
                    );
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testFilteredSlaveLimitSerialFilter() throws Exception {
        // a serial filter evaluates the rows a cursor reads and no other
        assertWithCounted(() -> {
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
                // the copy fills as the first master row reads the slave, so LIMIT 3 filters t0 up to x = 201
                assertQuery(query + " LIMIT 3").noLeakCheck().withPlanContaining("Materialize").noRandomAccess().returns(
                        """
                                k\tc\tts
                                0\t1\t2024-01-01T00:00:00.000000Z
                                0\t1\t2024-01-01T01:40:00.000000Z
                                0\t1\t2024-01-01T03:20:00.000000Z
                                """
                );
                assertEvaluations(query + " LIMIT 3", 3, 201);
                // the first master row filters the whole of t0, and the second reads 5 rows of the copy
                assertEvaluations(query + " LIMIT 105", 105, T0_ROWS);
                // sizing the join fills the copy, and the last 3 rows come from it
                assertQuery(query + " LIMIT -3").noLeakCheck().noRandomAccess().expectSize().returns(
                        """
                                k\tc\tts
                                9\t1\t2024-01-07T17:40:00.000000Z
                                9\t1\t2024-01-07T19:20:00.000000Z
                                9\t1\t2024-01-07T21:00:00.000000Z
                                """
                );
                assertEvaluations(query + " LIMIT -3", 3, T0_ROWS);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testFilteredSlaveOfNestedLoopLeftJoin() throws Exception {
        assertWithCounted(() -> {
            // the master, t1 alone, repeats no value of t1.k, so the step keeps no memo and caches its filtered slave
            final String query = "SELECT t1.k, s.ts FROM t1 LEFT JOIN (SELECT * FROM t0 WHERE counted(c) = 1) s ON t1.k < s.c";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Nested Loop Left Join", "Materialize");
            // k = 0 joins the 100 rows of t0 with c = 1, and the 9 other rows of t1 join none
            assertEvaluations(query, 100 + 9, T0_ROWS);
            assertQuery("SELECT count(*), count(s.ts) FROM t1 LEFT JOIN (SELECT * FROM t0 WHERE c = 1) s ON t1.k < s.c")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\tcount1\n109\t100\n");
            // a memo of the match filter reads the slave rows back by row id, so the slave stays uncached
            final String memoized = "SELECT t2.k, s.ts FROM t2 JOIN t1 ON t2.k = t1.k LEFT JOIN (SELECT * FROM t0 WHERE counted(c) = 1) s ON t1.k % 2 < s.c";
            assertQuery(memoized).noLeakCheck().assertsPlanContaining("memoKeys");
            assertQuery(memoized).noLeakCheck().assertsPlanNotContaining("Materialize");
        });
    }

    @Test
    public void testFilteredSlavePastJoinBudget() throws Exception {
        setJoinBudgetBelowOneRow();
        assertWithCounted(() -> {
            // the copy releases the rows it holds at the budget and streams t0, so each pass over t0 filters it again
            final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE counted(t0.c) = 1";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, 10 * T0_ROWS);
            assertSqlCursors(
                    "SELECT t1.k, t0.ts FROM t1 CROSS JOIN (SELECT ts FROM t0 WHERE c = 1) t0 ORDER BY t1.k, t0.ts",
                    "SELECT * FROM (" + query.replace("counted(t0.c)", "t0.c") + ") ORDER BY k, ts"
            );
        });
    }

    @Test
    public void testIndexedSlave() throws Exception {
        assertWithCounted(() -> {
            execute("CREATE TABLE t3 AS (SELECT ('s' || (x % 3))::SYMBOL s, x v FROM long_sequence(99)), INDEX(s)");
            // an index read that consumes the whole WHERE keeps no filter, and one with a residual filters the rows it
            // reads on every rewind
            final String byIndex = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t3 WHERE s = 's1')";
            assertQuery(byIndex).noLeakCheck().assertsPlanContaining("Index forward scan on: s");
            assertQuery(byIndex).noLeakCheck().assertsPlanNotContaining("Materialize");
            final String withResidual = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t3 WHERE s = 's1' AND v > 50)";
            assertQuery(withResidual).noLeakCheck().assertsPlanContaining("Materialize", "Index forward scan on: s");
            // t3 holds the 16 rows of s1 above 50, x = 52, 55, ..., 97, which each of the 10 rows of t1 joins
            assertQuery("SELECT count(*), sum(v) FROM (" + withResidual + ")").noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n160\t11920\n");
        });
    }

    @Test
    public void testPlainSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // a scan reads its rows again on a rewind, and an interval scan that consumes the whole WHERE keeps no filter
            for (String slave : new String[]{"t0", "(SELECT c FROM t0)", "(SELECT * FROM t0 WHERE ts IN '2024-01-02')"}) {
                assertQuery("SELECT * FROM t1 CROSS JOIN " + slave).noLeakCheck().assertsPlanContaining("Cross Join");
                assertQuery("SELECT * FROM t1 CROSS JOIN " + slave).noLeakCheck().assertsPlanNotContaining("Materialize");
            }
        });
    }

    @Test
    public void testRowlessSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // a slave that holds no row rewinds for free: an empty catalogue, an empty interval, or a join of an empty
            // input that no step NULL-extends
            final String emptyT0 = "(SELECT * FROM t0 WHERE 1 = 2)";
            final String emptyInterval = "(SELECT * FROM t0 WHERE ts IN '2024-01-02' AND ts IN '2024-01-03')";
            for (String slave : new String[]{
                    "(SELECT rngtypid FROM pg_range() WHERE counted(rngtypid) = 1)",
                    "(SELECT r.rngtypid, t2.k FROM pg_range() r JOIN t2 ON r.rngtypid = t2.k WHERE counted(t2.k) = 1)",
                    "(SELECT c FROM t0 WHERE ts IN '2024-01-02' AND ts IN '2024-01-03' AND counted(c) = 1)",
                    "(SELECT f.c, t2.k FROM " + emptyInterval + " f JOIN t2 ON f.c = t2.k)",
                    "(SELECT f.c, t2.k FROM " + emptyT0 + " f JOIN t2 ON f.c = t2.k WHERE counted(t2.k) = 1)",
                    "(SELECT f.c, t2.k FROM " + emptyT0 + " f LEFT JOIN t2 ON f.c = t2.k WHERE counted(t2.k) = 1)"
            }) {
                final String query = "SELECT * FROM t1 CROSS JOIN " + slave;
                assertQuery(query).noLeakCheck().assertsPlanContaining("Empty table");
                assertQuery(query).noLeakCheck().assertsPlanNotContaining("Materialize");
                assertEvaluations(query, 0, 0);
            }
            // a RIGHT join emits the rows of its slave without a master row
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT f.c, t2.k FROM " + emptyT0 + " f RIGHT JOIN t2 ON f.c = t2.k WHERE counted(t2.k) >= 0)";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 20, 20);
        });
    }

    @Test
    public void testSizeAfterPartialIteration() throws Exception {
        assertWithCounted(() -> assertSizeAfterPartialIteration(true));
    }

    @Test
    public void testSizeAfterPartialIterationPastJoinBudget() throws Exception {
        setJoinBudgetBelowOneRow();
        assertWithCounted(() -> assertSizeAfterPartialIteration(false));
    }

    @Test
    public void testSizeAfterSkipSerialFilter() throws Exception {
        assertWithCounted(() -> assertSizeAfterSkipSerialFilter(true));
    }

    @Test
    public void testSizeAfterSkipSerialFilterPastJoinBudget() throws Exception {
        setJoinBudgetBelowOneRow();
        assertWithCounted(() -> assertSizeAfterSkipSerialFilter(false));
    }

    @Test
    public void testStableWithinExecutionFilterCachesSlave() throws Exception {
        assertWithCounted(() -> {
            // now() keeps its value for the execution, and the copy holds the rows of one execution
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1 AND ts <> now())";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, T0_ROWS);
        });
    }

    @Test
    public void testUncopyableSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // no copy holds the STRING array current_schemas() returns, so each master row reads the filtered t0 again
            final String query = "SELECT t1.k, s.ts, s.r FROM t1 CROSS JOIN (SELECT ts, current_schemas(true) r FROM t0 WHERE c = 1 LIMIT 2) s "
                    + "WHERE t1.k < 2";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Cross Join", "functions: [ts,current_schemas()]");
            assertQuery(query).noLeakCheck().assertsPlanNotContaining("Materialize");
            // t1.k = 0 and 1 each join the first two rows of t0 with c = 1, x = 1 and 101
            assertQuery(query).noLeakCheck().noRandomAccess().returns(
                    """
                            k\tts\tr
                            0\t2024-01-01T00:00:00.000000Z\t{public}
                            0\t2024-01-01T01:40:00.000000Z\t{public}
                            1\t2024-01-01T00:00:00.000000Z\t{public}
                            1\t2024-01-01T01:40:00.000000Z\t{public}
                            """
            );
        });
    }

    @Test
    public void testUnstableFilteredSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // each evaluation of the filter may keep other rows, so each master row filters t0 again
            for (String unstable : new String[]{"rnd_double() >= 0", "ts < systimestamp()"}) {
                final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1 AND " + unstable + ")";
                assertQuery(query).noLeakCheck().assertsPlanNotContaining("Materialize");
                assertEvaluations(query, 10 * 100, 10 * T0_ROWS);
            }
        });
    }

    private void assertCountWithLimitSerialFilter(boolean isCached) throws Exception {
        // a serial filter evaluates the rows a cursor reads and no other, so the evaluations pin the rows each step of
        // a LIMIT reads; a cached slave fills its copy the first time the join sizes it and replays it from then on
        sqlExecutionContext.setParallelFilterEnabled(false);
        try {
            final String slaveFilter = isCached ? "counted(c) = 1" : "counted(c) = 1 AND rnd_double() >= 0";
            final String filteredSlave = "SELECT count(*) FROM (SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE " + slaveFilter + ") ";
            if (isCached) {
                assertQuery(filteredSlave + "LIMIT 7)").noLeakCheck().assertsPlanContaining("Materialize");
            } else {
                assertQuery(filteredSlave + "LIMIT 7)").noLeakCheck().assertsPlanNotContaining("Materialize");
            }
            final String filteredMaster = "SELECT count(*) FROM (SELECT * FROM (SELECT * FROM t0 WHERE counted(c) = 1) CROSS JOIN t1 ";
            // the skip sizes the slave in one pass, then skips 7 slave rows, up to x = 601
            assertCount(filteredSlave + "LIMIT 7)", 7, isCached ? T0_ROWS : T0_ROWS + 601);
            // the first master row, x = 1, joins the 10 rows of t1
            assertCount(filteredMaster + "LIMIT 7)", 7, 1);
            // the skip of 250 sizes the slave, skips 2 master rows and 50 slave rows, up to x = 4_901, and the 10
            // rows the LIMIT takes reach x = 5_901
            assertCount(filteredSlave + "LIMIT 250, 260)", 10, isCached ? T0_ROWS : T0_ROWS + 5_901);
            // the skip of 250 skips 25 master rows and reads the 26th, x = 2_501
            assertCount(filteredMaster + "LIMIT 250, 260)", 10, 2_501);
            // sizing the join counts the slave in one pass; after the rewind, the skip of 693 rows sizes the slave
            // again, skips 6 master rows and 93 slave rows, up to x = 9_201
            assertCount(filteredSlave + "LIMIT -7)", 7, isCached ? T0_ROWS : 2 * T0_ROWS + 9_201);
            assertQuery(filteredMaster + "LIMIT -7)").noLeakCheck().noRandomAccess().expectSize().returns("count\n7\n");
            assertQuery(filteredSlave + "LIMIT -5_000)").noLeakCheck().noRandomAccess().expectSize().returns("count\n1000\n");
        } finally {
            sqlExecutionContext.setParallelFilterEnabled(true);
        }
    }

    // Drains the query twice and checks, for each run, the rows it returns and the evaluations of counted() it makes.
    private static void assertEvaluations(String query, long expectedRows, long expectedEvaluations) throws Exception {
        try (RecordCursorFactory factory = select(query)) {
            for (int run = 0; run < 2; run++) {
                evaluationCount.set(0);
                long rows = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rows++;
                    }
                }
                Assert.assertEquals(query, expectedRows, rows);
                Assert.assertEquals(query, expectedEvaluations, evaluationCount.get());
            }
        }
    }

    private void assertSizeAfterPartialIteration(boolean isCached) throws Exception {
        final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
        assertQuery(query).noLeakCheck().assertsPlanContaining("Materialize");
        final long total = 10 * 100;
        final RecordCursor.Counter counter = new RecordCursor.Counter();
        try (RecordCursorFactory factory = select(query)) {
            // stops inside the first master row, at its end, inside a later master row and at the last row
            for (long rowsRead : new long[]{0, 1, 99, 100, 101, 250, 999, 1000}) {
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (long i = 0; i < rowsRead; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals("rows read: " + rowsRead, total - rowsRead, counter.get());
                    Assert.assertFalse(cursor.hasNext());
                    // each master row the read reaches makes a pass over the slave, and the count finishes the last
                    // pass; a cached slave makes one pass, which fills its copy
                    final long passes = isCached || rowsRead == 0 ? 1 : (rowsRead - 1) / 100 + 1;
                    Assert.assertEquals("rows read: " + rowsRead, passes * T0_ROWS, evaluationCount.get());

                    cursor.toTop();
                    evaluationCount.set(0);
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(total, counter.get());
                    // the copy, once full, serves every later pass
                    Assert.assertEquals(isCached ? 0 : T0_ROWS, evaluationCount.get());
                }
            }
        }
    }

    private static void assertSizeAfterSkipSerialFilter(boolean isCached) throws Exception {
        sqlExecutionContext.setParallelFilterEnabled(false);
        try {
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            try (RecordCursorFactory factory = select(query)) {
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    counter.set(250);
                    cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, counter.get());
                    // the skip sizes the slave in one pass, skips 2 master rows and 50 slave rows, up to x = 4_901; a
                    // cached slave skips them in the copy the sizing filled
                    Assert.assertEquals(isCached ? T0_ROWS : T0_ROWS + 4_901, evaluationCount.get());
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(1000 - 250, counter.get());
                    // the count reuses the size the skip took and finishes the slave pass the skip began
                    Assert.assertEquals(isCached ? T0_ROWS : 2 * T0_ROWS, evaluationCount.get());
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        } finally {
            sqlExecutionContext.setParallelFilterEnabled(true);
        }
    }

    private static void assertCount(String query, long expectedCount, long expectedEvaluations) throws Exception {
        try (RecordCursorFactory factory = select(query)) {
            for (int run = 0; run < 2; run++) {
                evaluationCount.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(query, expectedCount, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(query, expectedEvaluations, evaluationCount.get());
            }
        }
    }

    // the count of the join is the product of the counts of its sides
    private static void assertOracle(String query, String masterCount, String slaveCount) throws Exception {
        assertSqlCursors(
                "SELECT a.count * b.count count FROM (" + masterCount + ") a CROSS JOIN (" + slaveCount + ") b",
                query.replace("counted(c)", "c").replace("counted(t0.c)", "t0.c")
        );
    }

    private static void assertWithCounted(TestUtils.LeakProneCode code) throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t0 AS (
                        SELECT (x % 100)::INT c, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE t1 AS (SELECT (x - 1)::INT k FROM long_sequence(10))");
            execute("CREATE TABLE t2 AS (SELECT (x - 1)::INT k FROM long_sequence(20))");
            final ObjList<FunctionFactoryDescriptor> counted = new ObjList<>();
            counted.add(new FunctionFactoryDescriptor(new CountedFunctionFactory()));
            Assert.assertNull(engine.getFunctionFactoryCache().getFactories().get("counted"));
            engine.getFunctionFactoryCache().getFactories().put("counted", counted);
            try {
                code.run();
            } finally {
                TableFunctionTestUtils.unregister(engine, "counted");
            }
        });
    }

    // A copy of the slave holds no row within this budget, so it releases its rows and streams the slave.
    private static void setJoinBudgetBelowOneRow() {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 16L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 16L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
    }

    private static class CountedFunction extends LongFunction implements UnaryFunction {
        private final Function arg;

        private CountedFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            evaluationCount.incrementAndGet();
            return arg.getLong(rec);
        }

        @Override
        public String getName() {
            return "counted";
        }
    }

    private static class CountedFunctionFactory implements FunctionFactory {
        @Override
        public Constness getConstness() {
            return Constness.ARGUMENTS;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.LONG;
        }

        @Override
        public String getSignature() {
            return "counted(L)";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext executionContext
        ) {
            return new CountedFunction(args.getQuick(0));
        }
    }
}
