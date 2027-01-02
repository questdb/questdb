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
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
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
    // the 100 rows of t0 with c = 1, through a filter that is not stable within the execution
    private static final String UNSTABLE_T0 = "(SELECT * FROM t0 WHERE counted(c) = 1 AND rnd_double() >= 0)";
    private static final AtomicLong evaluationCount = new AtomicLong();

    @Test
    public void testCachedSlaveCopiedFromSecondMasterRow() throws Exception {
        assertWithCounted(() -> {
            for (int masterRows = 0; masterRows < 4; masterRows++) {
                final String master = "(SELECT * FROM t1 WHERE k < " + masterRows + ")";
                final String query = "SELECT * FROM " + master + " CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
                assertQuery(query).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = 1")
                        .assertsPlanContaining("Materialize");
                // the first master row streams the slave, the second copies it and later rows replay the copy
                assertEvaluations(query, masterRows * 100L, isBatchEngine() ? T0_ROWS : Math.min(masterRows, 2) * T0_ROWS);
                if (!isBatchEngine()) {
                    // Batch stores materialized Cross Join build rows in native pipeline memory rather than legacy NATIVE_RECORD_CHAIN.
                    try (
                            RecordCursorFactory factory = select(query);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final long copyBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.assertEquals("master rows: " + masterRows, masterRows > 1, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > copyBytes);
                    }
                }
                // an unstable filter keeps the slave uncached
                assertSqlCursors("SELECT * FROM " + master + " CROSS JOIN " + UNSTABLE_T0.replace("counted(c)", "c"), query.replace("counted(c)", "c"));
            }
        });
    }

    @Test
    public void testCachedSlaveWithinValuePage() throws Exception {
        // A copy holds at most a value page, however many pages the join budget allows. Each of the 100 slave rows takes
        // 12 bytes, or at least 28 with its text, so the rows of the first pass can tell that the copy cannot fit.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 256);
        assertWithCounted(() -> {
            final String fixedSlave = "(SELECT * FROM t0 WHERE counted(c) = 1)";
            final String textSlave = "(SELECT c, ts, ts::VARCHAR v FROM t0 WHERE counted(c) = 1)";
            assertCopyWithinValuePage(fixedSlave, 2_048, true, true);
            // 1_200 bytes overflow the page before the copy starts
            assertCopyWithinValuePage(fixedSlave, 1_024, false, false);
            assertCopyWithinValuePage(textSlave, 16_384, true, true);
            // 2_800 bytes fit the page, which the text overflows as the copy reads it
            assertCopyWithinValuePage(textSlave, 4_096, true, false);
        });
    }

    @Test
    public void testCountFilteredMaster() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT count(*) FROM (SELECT * FROM t0 WHERE counted(c) = 1) CROSS JOIN t1";
            assertQuery(query).noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Group By         |       |       1 |
                            |  1 | └─Cross Join     |       |       1 |
                            |  2 |   ├─Projection   |       |       1 |
                            |* 3 |   │ └─Table Scan | t0    |       1 |
                            |  4 |   └─Build        |       |       1 |
                            |  5 |     └─Table Scan | t1    |       1 |
                            -------------------------------------------
                            
                              0 - values: [count()]
                              2 - columns: []
                              3 - filter: counted(c) = 1
                            """)
                    .assertsPlan(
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
            assertQuery(query).noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Group By             |       |       1 |
                            |  1 | └─Cross Join         |       |       1 |
                            |  2 |   ├─Projection       |       |       1 |
                            |* 3 |   │ └─Table Scan     | t0    |       1 |
                            |  4 |   └─Build            |       |       1 |
                            |  5 |     └─Projection     |       |       1 |
                            |* 6 |       └─Filter       |       |       1 |
                            |  7 |         └─Table Scan | t0    |       1 |
                            -----------------------------------------------
                            
                              0 - values: [count()]
                              2 - columns: []
                              3 - filter: counted(c) = 1
                              5 - columns: []
                              6 - filter: counted(c) = 2
                            """)
                    .assertsPlan(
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
            assertQuery(query).noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Group By             |       |       1 |
                            |  1 | └─Cross Join         |       |       1 |
                            |  2 |   ├─Table Scan       | t1    |       1 |
                            |  3 |   └─Build            |       |       1 |
                            |  4 |     └─Projection     |       |       1 |
                            |* 5 |       └─Filter       |       |       1 |
                            |  6 |         └─Table Scan | t0    |       1 |
                            -----------------------------------------------
                            
                              0 - values: [count()]
                              4 - columns: []
                              5 - filter: counted(c) = 1
                            """)
                    .assertsPlan(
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
            assertQuery(query).noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Group By             |       |       1 |
                            |  1 | └─Cross Join         |       |       1 |
                            |  2 |   ├─Projection       |       |       1 |
                            |* 3 |   │ └─Table Scan     | t0    |       1 |
                            |  4 |   └─Build            |       |       1 |
                            |  5 |     └─Projection     |       |       1 |
                            |* 6 |       └─Filter       |       |       1 |
                            |  7 |         └─Table Scan | t0    |       1 |
                            -----------------------------------------------
                            
                              0 - values: [count()]
                              2 - columns: []
                              3 - filter: counted(c) = 1
                              5 - columns: []
                              6 - filter: counted(c) = -1
                            """)
                    .assertsPlan(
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
            // Batch optimization gap: batch does not treat host UDF counted(t0.c) as null-rejecting
            // for outer-join reduction or push it below the cross join, unlike built-in t0.c = 1.
            assertQuery(query).noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Group By            |       |       1 |
                            |* 1 | └─Filter            |       |       1 |
                            |* 2 |   └─Hash Right Join |       |       1 |
                            |  3 |     ├─Cross Join    |       |       1 |
                            |  4 |     │ ├─Table Scan  | t0    |       1 |
                            |  5 |     │ └─Table Scan  | t1    |       1 |
                            |  6 |     └─Hash Build    |       |       1 |
                            |  7 |       └─Table Scan  | t2    |       1 |
                            ----------------------------------------------
                            
                              0 - values: [count()]
                              1 - filter: counted(t0.c) = 1
                              2 - condition: t1.k = t2.k
                            
                            Note
                              - operation 3 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .assertsPlan(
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
            // t1 and t2 share the keys 0..9; batch keeps Hash Right Join (10_000 * 10 + 10 unmatched t2 rows)
            assertCount(query, 100 * 10, isBatchEngine() ? 10 * T0_ROWS + 10 : T0_ROWS);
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
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Hash Left Join", "Empty Scan")
                    .assertsPlanContaining("Empty table");
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Empty Scan")
                    .assertsPlanNotContaining("Materialize");
            assertEvaluations(query, 10 * T0_ROWS, 0);
            query = "SELECT * FROM t1 CROSS JOIN (SELECT f.c, t2.k FROM (SELECT * FROM t0 WHERE counted(c) = 1) f LEFT JOIN t2 ON f.c = t2.k AND 1 = 0)";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = 1")
                    .assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
        });
    }

    @Test
    public void testFilteredSlaveEmpty() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = -1)";
            assertQuery(query).noLeakCheck()
                    .withPlanContaining("Materialize")
                    .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = -1")
                    .noRandomAccess().returns("k\tc\tts\n");
            assertEvaluations(query, 0, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
        });
    }

    @Test
    public void testFilteredSlaveFiltersOncePerExecution() throws Exception {
        assertWithCounted(() -> {
            // the WHERE clause rejects the NULL t0 rows that the RIGHT JOIN adds, so both spellings join the CROSS step
            // with the filtered t0 last, and its copy spares each pair of t1 and t2 a pass of the filter over t0
            for (String join : new String[]{"RIGHT JOIN", "JOIN"}) {
                final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 " + join + " t2 ON t2.k = t1.k WHERE counted(t0.c) = 1";
                // Batch optimization gap: batch does not push host UDF counted(t0.c) = 1 below Cross Join or Hash Right Join.
                assertQuery(query).noLeakCheck()
                        .withBatchPlan(join.equals("RIGHT JOIN")
                                ? """
                                -----------------------------------------------
                                | Id | Operation            | Table | Workers |
                                -----------------------------------------------
                                |  0 | Projection           |       |       1 |
                                |* 1 | └─Filter             |       |       1 |
                                |* 2 |   └─Hash Right Join  |       |       1 |
                                |  3 |     ├─Cross Join     |       |       1 |
                                |  4 |     │ ├─Table Scan   | t0    |       1 |
                                |  5 |     │ └─Build        |       |       1 |
                                |  6 |     │   └─Table Scan | t1    |       1 |
                                |  7 |     └─Hash Build     |       |       1 |
                                |  8 |       └─Table Scan   | t2    |       1 |
                                -----------------------------------------------
                                
                                  0 - columns: [t1.k, t0.ts]
                                  1 - filter: counted(t0.c) = 1
                                  2 - condition: t1.k = t2.k
                                """
                                : """
                                -----------------------------------------------
                                | Id | Operation            | Table | Workers |
                                -----------------------------------------------
                                |  0 | Projection           |       |       1 |
                                |* 1 | └─Filter             |       |       1 |
                                |  2 |   └─Cross Join       |       |       1 |
                                |* 3 |     ├─Hash Join      |       |       1 |
                                |  4 |     │ ├─Table Scan   | t2    |       1 |
                                |  5 |     │ └─Hash Build   |       |       1 |
                                |  6 |     │   └─Table Scan | t1    |       1 |
                                |  7 |     └─Build          |       |       1 |
                                |  8 |       └─Table Scan   | t0    |       1 |
                                -----------------------------------------------
                                
                                  0 - columns: [t1.k, t0.ts]
                                  1 - filter: counted(t0.c) = 1
                                  3 - condition: t1.k = t2.k
                                """)
                        .assertsPlan(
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
                assertEvaluations(query, 10 * 100, isBatchEngine() ? (join.equals("RIGHT JOIN") ? 10 * T0_ROWS + 10 : 10 * T0_ROWS) : 2 * T0_ROWS);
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
            // the filter cannot go under the LIMIT, so it filters the rows the LIMIT passes on, on the first pass and
            // on the second, which fills the copy
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM (SELECT * FROM t0 LIMIT 500) WHERE counted(c) = 1)";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Build", "Filter", "Limit", "limit: 500", "filter: counted(c) = 1")
                    .assertsPlanContaining("Materialize", "Filter filter: counted(c)=1", "Limit value: 500");
            // x = 1, 101, 201, 301 and 401 of the first 500 rows of t0 have c = 1, and each joins the 10 rows of t1
            assertEvaluations(query, 10 * 5, isBatchEngine() ? 500 : 2 * 500);
        });
    }

    @Test
    public void testFilteredSlaveJitModes() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c = 1";
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertQuery(query).noLeakCheck()
                            .withBatchPlan("""
                                    ---------------------------------------------
                                    | Id | Operation          | Table | Workers |
                                    ---------------------------------------------
                                    |  0 | Projection         |       |       1 |
                                    |  1 | └─Cross Join       |       |       1 |
                                    |* 2 |   ├─Hash Join      |       |       1 |
                                    |  3 |   │ ├─Table Scan   | t2    |       1 |
                                    |  4 |   │ └─Hash Build   |       |       1 |
                                    |  5 |   │   └─Table Scan | t1    |       1 |
                                    |  6 |   └─Build          |       |       1 |
                                    |* 7 |     └─Table Scan   | t0    |       1 |
                                    ---------------------------------------------
                                    
                                      0 - columns: [t1.k, t0.ts]
                                      2 - condition: t1.k = t2.k
                                      7 - filter: t0.c = 1
                                    """)
                            .assertsPlan(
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
                assertQuery(query + " LIMIT 3").noLeakCheck()
                        .withPlanContaining("Materialize")
                        .withBatchPlanContaining("Limit", "Cross Join", "Build", "filter: counted(c) = 1")
                        .noRandomAccess().returns(
                                """
                                        k\tc\tts
                                        0\t1\t2024-01-01T00:00:00.000000Z
                                        0\t1\t2024-01-01T01:40:00.000000Z
                                        0\t1\t2024-01-01T03:20:00.000000Z
                                        """
                        );
                // Batch Build materializes the filtered right input once up front (T0_ROWS) instead of streaming 201 rows.
                assertEvaluations(query + " LIMIT 3", 3, isBatchEngine() ? T0_ROWS : 201);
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
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Build", "filter: counted(c) = 1")
                    .assertsPlanContaining("Nested Loop Left Join", "Materialize");
            // k = 0 joins the 100 rows of t0 with c = 1, and the 9 other rows of t1 join none
            assertEvaluations(query, 100 + 9, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
            assertQuery("SELECT count(*), count(s.ts) FROM t1 LEFT JOIN (SELECT * FROM t0 WHERE c = 1) s ON t1.k < s.c")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\tcount1\n109\t100\n");
            // a master that repeats the values of t1.k keeps no memo over a filtered slave either: the copy gives the
            // memo no row ids, so the step caches the slave and filters t0 twice, the second time to fill the copy
            final String repeating = "SELECT t2.k, s.ts FROM t2 JOIN t1 ON t2.k = t1.k LEFT JOIN (SELECT * FROM t0 WHERE counted(c) = 1) s ON t1.k % 2 < s.c";
            assertQuery(repeating).noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Build", "filter: counted(c) = 1")
                    .assertsPlanContaining("Nested Loop Left Join", "Materialize");
            assertQuery(repeating).noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Build")
                    .assertsPlanNotContaining("memoKeys");
            // the 5 even k of t1 join the 100 rows of t0 with c = 1, and the 5 odd ones join none
            assertEvaluations(repeating, 5 * 100 + 5, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
            assertQuery("SELECT count(*), count(ts) FROM (" + repeating.replace("counted(c)", "c") + ")")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\tcount1\n505\t500\n");
        });
    }

    @Test
    public void testFilteredSlavePastJoinBudget() throws Exception {
        setJoinBudgetBelowOneRow();
        assertWithCounted(() -> {
            // the copy releases the rows it holds at the budget and streams t0, so each pass over t0 filters it again
            final String query = "SELECT t1.k, t0.ts FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k WHERE counted(t0.c) = 1";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "Cross Join", "filter: counted(t0.c) = 1")
                    .assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, isBatchEngine() ? 10 * T0_ROWS + 10 : 10 * T0_ROWS);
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
            assertQuery(byIndex).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Frame Scan", "filter: s = 's1'")
                    .assertsPlanContaining("Index forward scan on: s");
            assertQuery(byIndex).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Frame Scan")
                    .assertsPlanNotContaining("Materialize");
            final String withResidual = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t3 WHERE s = 's1' AND v > 50)";
            assertQuery(withResidual).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Frame Scan", "key filter: s = 's1'", "filter: v > 50")
                    .assertsPlanContaining("Materialize", "Index forward scan on: s");
            // t3 holds the 16 rows of s1 above 50, x = 52, 55, ..., 97, which each of the 10 rows of t1 joins
            assertQuery("SELECT count(*), sum(v) FROM (" + withResidual + ")").noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n160\t11920\n");
        });
    }

    @Test
    public void testLastRowsOfJoinOverSampleBySlaveReadOnce() throws Exception {
        assertWithCounted(() -> {
            execute("CREATE TABLE trades AS (SELECT timestamp_sequence('2024-01-01', 300_000_000) ts,"
                    + " (CASE WHEN x % 10 = 5 THEN 'RARE' ELSE 'A' END)::SYMBOL sym, x px"
                    + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes AS (SELECT timestamp_sequence('2024-01-01', 300_000_000) ts,"
                    + " (CASE WHEN x % 3 = 0 THEN 'RARE' WHEN x % 3 = 1 THEN 'A' ELSE 'B' END)::SYMBOL sym, x::DOUBLE bid"
                    + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                // the LIMIT counts the rows of the filtered join and reads them again from a copy of them, as the legacy
                // planner does: the master filter evaluates counted() once for each of the 1_000 trades
                final String join = "SELECT t.ts, t.px, q.b FROM trades t ASOF JOIN (SELECT ts, sym, avg(bid) b FROM quotes SAMPLE BY 15m) q"
                        + " ON (sym) WHERE counted(t.px) > 0 AND q.b > 0";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = compiler.compile(join + " LIMIT -10", sqlExecutionContext).getRecordCursorFactory()) {
                            final String plan = planText(factory);
                            Assert.assertTrue(plan, isBatchEngine()
                                    ? plan.startsWith("Limit workers: 1\n  limit: -10\n")
                                    : plan.startsWith("Limit value: -10\n    Materialize\n"));
                            final long rowCount = count(join);
                            for (int run = 0; run < 2; run++) {
                                evaluationCount.set(0);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    println(factory, cursor);
                                }
                                Assert.assertEquals(1_000, evaluationCount.get());
                                assertRowsOracle(join, "LIMIT " + (rowCount - 10) + ", " + rowCount);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testLastRowsOfJoinWithBindBounds() throws Exception {
        assertWithCounted(() -> {
            // a serial filter that is not stable within the execution has no last rows to read first
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                final String join = "SELECT f.ts, t2.k FROM " + UNSTABLE_T0 + " f JOIN t2 ON f.c = t2.k";
                // the LIMIT counts the rows, reading the 10_000 rows of t0, and then reads t0 again up to the last joined
                // row, x = 9_901, as the legacy planner does
                final long countedRead = isBatchEngine() ? T0_ROWS : T0_ROWS + 9_901;
                for (boolean isFullFat : new boolean[]{false, true}) {
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        compiler.setFullFatJoins(isFullFat);
                        bindVariableService.clear();
                        bindVariableService.setLong(0, -3);
                        try (RecordCursorFactory factory = compiler.compile(join + " LIMIT $1", sqlExecutionContext).getRecordCursorFactory()) {
                            assertBoundRows(factory, join, -3, "LIMIT 97, 100", countedRead);
                            assertBoundRows(factory, join, -5, "LIMIT 95, 100", countedRead);
                            // the first rows stop the serial filter at the master row of the second one, x = 101;
                            // batch processes partition-sized frames (1_440 rows in partition 1).
                            assertBoundRows(factory, join, 2, "LIMIT 0, 2", isBatchEngine() ? 1_440 : 101);
                            assertBoundRows(factory, join, -150, "LIMIT 0, 100", countedRead);
                            // a NULL LIMIT keeps every row, which it counts and reads again as well
                            assertBoundRows(factory, join, Numbers.LONG_NULL, "", countedRead);
                            assertBoundRows(factory, join, -3, "LIMIT 97, 100", countedRead);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testLastRowsOverFullFatHashJoinSlaveReadAsLightOne() throws Exception {
        assertWithCounted(() -> {
            // the master has no size, so the join leaves the size of its slave, which a full-fat hash join counts
            // over its master, unasked, as the light hash join, which has no size, does
            final String query = "SELECT * FROM (SELECT * FROM t1 WHERE k >= 0) m CROSS JOIN (SELECT f.ts, t2.k FROM (SELECT * FROM t0 WHERE counted(c) = 1) f JOIN t2 ON f.c = t2.k) s LIMIT -3";
            final long[] evaluations = new long[2];
            for (int i = 0; i < 2; i++) {
                final boolean isFullFat = i == 1;
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(isFullFat);
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        final String plan = planText(factory);
                        Assert.assertEquals(plan, isBatchEngine() || !isFullFat, plan.contains(isBatchEngine() ? "Hash Join workers:" : "Hash Join Light"));
                        for (int run = 0; run < 2; run++) {
                            evaluationCount.set(0);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                println(factory, cursor);
                            }
                            // t1 holds k = 0..9, and the last rows of t0 with c = 1 stand at minutes 9_700, 9_800 and 9_900
                            TestUtils.assertEquals("""
                                    k\tts\tk1
                                    9\t2024-01-07T17:40:00.000000Z\t1
                                    9\t2024-01-07T19:20:00.000000Z\t1
                                    9\t2024-01-07T21:00:00.000000Z\t1
                                    """, sink);
                            if (run == 0) {
                                evaluations[i] = evaluationCount.get();
                            } else {
                                Assert.assertEquals(query, evaluations[i], evaluationCount.get());
                            }
                        }
                    }
                }
            }
            Assert.assertEquals(query, evaluations[0], evaluations[1]);
        });
    }

    @Test
    public void testOneRowMasterReadsSlaveUncached() throws Exception {
        assertWithCounted(() -> {
            final String slave = "(SELECT c, ts, ts::VARCHAR v FROM t0 WHERE counted(c) = 1) s";
            // masters of at most one row: the join reads the slave once per pass, so the plan copies none of it
            for (String master : new String[]{
                    "(SELECT min(k) k FROM t1)",
                    "(SELECT k FROM t1 LIMIT 1)",
                    "(SELECT k FROM t1 WHERE k >= 0 ORDER BY k LIMIT 1)",
                    "(SELECT k FROM t1 WHERE k >= 0 ORDER BY k LIMIT -1)"
            }) {
                final boolean isLast = master.contains("LIMIT -1");
                final String cross = "SELECT * FROM " + master + " m CROSS JOIN " + slave;
                final String left = "SELECT * FROM " + master + " m LEFT JOIN " + slave + " ON m.k < s.c";
                assertQuery(cross).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build")
                        .assertsPlanContaining("Cross Join");
                assertQuery(cross).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build")
                        .assertsPlanNotContaining("Materialize");
                assertQuery(left).noLeakCheck()
                        .withBatchPlanContaining("Nested Loop Left Join", "Build")
                        .assertsPlanContaining("Nested Loop Left Join");
                assertQuery(left).noLeakCheck()
                        .withBatchPlanContaining("Nested Loop Left Join", "Build")
                        .assertsPlanNotContaining("Materialize");
                // the join reads the 100 slave rows once, filtering t0 once
                assertEvaluations(cross, 100, T0_ROWS);
                assertEvaluations(left, isLast ? 1 : 100, T0_ROWS);
            }
            // the LEFT JOIN of the master of k = 9 keeps its row with no slave row
            assertQuery("SELECT * FROM (SELECT k FROM t1 WHERE k >= 0 ORDER BY k LIMIT -1) m LEFT JOIN " + slave + " ON m.k < s.c")
                    .noLeakCheck().noRandomAccess().returns("k\tc\tts\tv\n9\tnull\t\t\n");
            for (String master : new String[]{"(SELECT min(k) k FROM t1)", "(SELECT k FROM t1 LIMIT 1)"}) {
                for (String join : new String[]{" m CROSS JOIN " + slave, " m LEFT JOIN " + slave + " ON m.k < s.c"}) {
                    assertQuery("SELECT count(*), sum(k), sum(c), min(ts), max(ts), sum(length(v)) FROM (SELECT * FROM " + master + join + ")")
                            .noLeakCheck().noRandomAccess().expectSize().returns(
                                    "count\tsum\tsum1\tmin\tmax\tsum2\n100\t0\t100\t2024-01-01T00:00:00.000000Z\t2024-01-07T21:00:00.000000Z\t2700\n"
                            );
                }
            }
            // a master of two rows reads the slave again, so the plan copies it
            assertQuery("SELECT * FROM (SELECT k FROM t1 LIMIT 2) m CROSS JOIN " + slave).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build")
                    .assertsPlanContaining("Materialize");
            assertQuery("SELECT * FROM (SELECT k FROM t1 LIMIT 2) m LEFT JOIN " + slave + " ON m.k < s.c").noLeakCheck()
                    .withBatchPlanContaining("Nested Loop Left Join", "Build")
                    .assertsPlanContaining("Materialize");
            assertEvaluations("SELECT * FROM (SELECT k FROM t1 LIMIT 2) m CROSS JOIN " + slave, 200, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
        });
    }

    @Test
    public void testPlainSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // a scan reads its rows again on a rewind, and an interval scan that consumes the whole WHERE keeps no filter
            for (String slave : new String[]{"t0", "(SELECT c FROM t0)", "(SELECT * FROM t0 WHERE ts IN '2024-01-02')"}) {
                assertQuery("SELECT * FROM t1 CROSS JOIN " + slave).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build")
                        .assertsPlanContaining("Cross Join");
                assertQuery("SELECT * FROM t1 CROSS JOIN " + slave).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build")
                        .assertsPlanNotContaining("Materialize");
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
                final String batchLeaf = slave.contains("pg_range") ? "Function Scan" : "Empty Scan";
                assertQuery(query).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", batchLeaf)
                        .assertsPlanContaining("Empty table");
                assertQuery(query).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", batchLeaf)
                        .assertsPlanNotContaining("Materialize");
                assertEvaluations(query, 0, 0);
            }
            // a RIGHT join emits the rows of its slave without a master row
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT f.c, t2.k FROM " + emptyT0 + " f RIGHT JOIN t2 ON f.c = t2.k WHERE counted(t2.k) >= 0)";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Hash Right Join", "Empty Scan")
                    .assertsPlanContaining("Materialize");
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
        assertWithCounted(() -> assertSizeAfterSkipSerialFilter());
    }

    @Test
    public void testSizeAfterSkipSerialFilterPastJoinBudget() throws Exception {
        setJoinBudgetBelowOneRow();
        assertWithCounted(() -> assertSizeAfterSkipSerialFilter());
    }

    @Test
    public void testStableWithinExecutionFilterCachesSlave() throws Exception {
        assertWithCounted(() -> {
            // now() keeps its value for the execution, and the copy holds the rows of one execution
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1 AND ts <> now())";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Interval Scan")
                    .assertsPlanContaining("Materialize");
            assertEvaluations(query, 10 * 100, isBatchEngine() ? T0_ROWS : 2 * T0_ROWS);
        });
    }

    @Test
    public void testUncopyableSlaveStaysUncached() throws Exception {
        assertWithCounted(() -> {
            // no copy holds the STRING array current_schemas() returns, so each master row reads the filtered t0 again
            final String query = "SELECT t1.k, s.ts, s.r FROM t1 CROSS JOIN (SELECT ts, current_schemas(true) r FROM t0 WHERE c = 1 LIMIT 2) s "
                    + "WHERE t1.k < 2";
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "current_schemas(true) AS r")
                    .assertsPlanContaining("Cross Join", "functions: [ts,current_schemas()]");
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "Limit")
                    .assertsPlanNotContaining("Materialize");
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
                assertQuery(query).noLeakCheck()
                        .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = 1 AND " + unstable)
                        .assertsPlanNotContaining("Materialize");
                // Batch Build materializes the uncorrelated derived right input once (T0_ROWS) instead of once per master row.
                assertEvaluations(query, 10 * 100, isBatchEngine() ? T0_ROWS : 10 * T0_ROWS);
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
                assertQuery(filteredSlave + "LIMIT 7)").noLeakCheck()
                        .withBatchPlanContaining("Limit", "Cross Join", "Build")
                        .assertsPlanContaining("Materialize");
            } else {
                assertQuery(filteredSlave + "LIMIT 7)").noLeakCheck()
                        .withBatchPlanContaining("Limit", "Cross Join", "Build")
                        .assertsPlanNotContaining("Materialize");
            }
            final String filteredMaster = "SELECT count(*) FROM (SELECT * FROM (SELECT * FROM t0 WHERE counted(c) = 1) CROSS JOIN t1 ";
            // the skip sizes the slave in one pass, then skips 7 slave rows, up to x = 601
            assertCount(filteredSlave + "LIMIT 7)", 7, isBatchEngine() || isCached ? T0_ROWS : T0_ROWS + 601);
            // the first master row, x = 1, joins the 10 rows of t1; batch scans one daily frame (1_440 rows)
            assertCount(filteredMaster + "LIMIT 7)", 7, isBatchEngine() ? 1_440 : 1);
            // the skip of 250 sizes the slave, skips 2 master rows and 50 slave rows, up to x = 4_901, and the 10
            // rows the LIMIT takes reach x = 5_901
            assertCount(filteredSlave + "LIMIT 250, 260)", 10, isBatchEngine() || isCached ? T0_ROWS : T0_ROWS + 5_901);
            // the skip of 250 skips 25 master rows and reads the 26th, x = 2_501; batch scans two daily frames (2_880 rows)
            assertCount(filteredMaster + "LIMIT 250, 260)", 10, isBatchEngine() ? 2_880 : 2_501);
            // sizing the join counts the slave in one pass; after the rewind, the skip of 693 rows sizes the slave
            // again, skips 6 master rows and 93 slave rows, up to x = 9_201
            assertCount(filteredSlave + "LIMIT -7)", 7, isBatchEngine() || isCached ? T0_ROWS : 2 * T0_ROWS + 9_201);
            assertQuery(filteredMaster + "LIMIT -7)").noLeakCheck().noRandomAccess().expectSize().returns("count\n7\n");
            assertQuery(filteredSlave + "LIMIT -5_000)").noLeakCheck().noRandomAccess().expectSize().returns("count\n1000\n");
        } finally {
            sqlExecutionContext.setParallelFilterEnabled(true);
        }
    }

    // Reads the bound query with the LIMIT bound, and checks its rows against the join with the positive bounds that
    // select them, and its evaluations of counted().
    private static void assertBoundRows(RecordCursorFactory factory, String join, long limit, String referenceLimit, long expectedEvaluations) throws Exception {
        bindVariableService.setLong(0, limit);
        evaluationCount.set(0);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        Assert.assertEquals("LIMIT " + limit, expectedEvaluations, evaluationCount.get());
        assertRowsOracle(join, referenceLimit);
    }

    // The rows the read of a join left in the sink are those the join without counted() returns under the LIMIT.
    private static void assertRowsOracle(String join, String limit) throws Exception {
        final String rows = sink.toString();
        printSql(join.replace("counted(m.k)", "m.k").replace("counted(c)", "c") + " " + limit);
        TestUtils.assertEquals(sink, rows);
    }

    private static long count(String join) throws Exception {
        printSql("SELECT count(*) FROM (" + join + ")");
        final String text = sink.toString();
        return Long.parseLong(text.substring(text.indexOf('\n') + 1).trim());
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

    private void assertCopyWithinValuePage(String slave, long pageSize, boolean isCopyStarted, boolean isCopyHeld) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, pageSize);
        for (int masterRows = 0; masterRows < 4; masterRows++) {
            final String master = "(SELECT * FROM t1 WHERE k < " + masterRows + ")";
            final String query = "SELECT * FROM " + master + " CROSS JOIN " + slave;
            final String label = slave + ", page: " + pageSize + ", master rows: " + masterRows;
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = 1")
                    .assertsPlanContaining("Materialize");
            assertEvaluations(query, masterRows * 100L, isBatchEngine() ? T0_ROWS : (isCopyHeld ? Math.min(masterRows, 2) : masterRows) * T0_ROWS);
            if (!isBatchEngine()) {
                // Batch stores materialized Cross Join build rows in native pipeline memory rather than legacy NATIVE_RECORD_CHAIN.
                try (
                        RecordCursorFactory factory = select(query);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final long copyBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
                    // the second master row copies the slave as it reads it
                    for (int i = 0; i < 120 && cursor.hasNext(); i++) {
                    }
                    Assert.assertEquals(label, isCopyStarted && masterRows > 1, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > copyBytes);
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.assertEquals(label, isCopyHeld && masterRows > 1, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > copyBytes);
                }
            }
            assertSqlCursors(
                    "SELECT * FROM " + master + " CROSS JOIN " + slave.replace("counted(c) = 1", "c = 1 AND rnd_double() >= 0"),
                    query.replace("counted(c)", "c")
            );
        }
    }

    private void assertSizeAfterPartialIteration(boolean isCached) throws Exception {
        final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
        assertQuery(query).noLeakCheck()
                .withBatchPlanContaining("Cross Join", "Build", "filter: counted(c) = 1")
                .assertsPlanContaining("Materialize");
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
                    // pass; a cached slave makes at most two, the second of which fills its copy
                    final long passes = rowsRead == 0 ? 1 : Math.min((rowsRead - 1) / 100 + 1, isCached ? 2 : Long.MAX_VALUE);
                    Assert.assertEquals("rows read: " + rowsRead, isBatchEngine() ? T0_ROWS : passes * T0_ROWS, evaluationCount.get());

                    cursor.toTop();
                    evaluationCount.set(0);
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(total, counter.get());
                    // the copy, once full, serves every later pass; a read within the first master row leaves the
                    // slave uncopied, and the rewind starts the copy
                    Assert.assertEquals(isBatchEngine() ? T0_ROWS : (isCached && rowsRead > 100 ? 0 : T0_ROWS), evaluationCount.get());
                }
            }
        }
    }

    private static void assertSizeAfterSkipSerialFilter() throws Exception {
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
                    // cached slave streams the sizing pass and copies the rows the skip reads after the rewind
                    Assert.assertEquals(isBatchEngine() ? T0_ROWS : T0_ROWS + 4_901, evaluationCount.get());
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(1000 - 250, counter.get());
                    // the count reuses the size the skip took and finishes the slave pass the skip began
                    Assert.assertEquals(isBatchEngine() ? T0_ROWS : 2 * T0_ROWS, evaluationCount.get());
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

    // A copy of the slave holds no row within this budget, so the join reads the slave again for each master row.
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

    private static class CountedFunctionFactory implements HostFunctionFactory {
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
        public boolean isNullPropagating() {
            return true;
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
