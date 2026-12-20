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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The choice between the ordinary hash join and the parallel one under a LIMIT that may be negative.
 * The ordinary plan reads the last rows of the first table alone, see
 * {@code LimitPlan.Application.MASTER_SUFFIX}, through a {@code Last Rows} read or a filter that stops
 * at the rows the LIMIT needs, where the parallel hash join would join every row of the table. So a
 * negative LIMIT that those rows serve, and a LIMIT whose value only the execution knows, keep the
 * ordinary plan. Every other LIMIT keeps the parallel hash join. The expected rows are the last lines
 * of the same query without its LIMIT.
 */
public class AsyncHashJoinTailLimitTest extends AbstractCairoTest {
    private static final String INNER = "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k";
    private static final String LEFT = "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @Test
    public void testBindVariableLimitReadsTheTail() throws Exception {
        // One compiled query serves every value of the variable, any of which may be negative, so the
        // query keeps the ordinary plan, which reads the last rows of the first table for a negative one.
        assertMemoryLeak(() -> {
            createTables();
            final String[] all = lines(INNER);
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            assertOrdinaryPlan(INNER + " LIMIT $1", sqlExecutionContext);
            try (RecordCursorFactory factory = select(INNER + " LIMIT $1")) {
                Assert.assertNull(find(factory));
                TestUtils.assertContains(plan(factory, sqlExecutionContext), "Last Rows");
                for (int lo : new int[]{-3, 4, -10, 0, -3}) {
                    bindVariableService.setLong(0, lo);
                    final String expected = lo < 0 ? slice(all, all.length + lo, all.length) : slice(all, 0, lo);
                    // A positive LIMIT takes the first rows of a join whose size is unknown.
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize(lo <= 0)
                            .returns("id\tk\n" + expected);
                }
            }
            // an expression over the variable, whose value the compilation knows no better
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            for (String limit : new String[]{"-$1", "-6 + $1", "-3, $1 - 3"}) {
                assertQuery(INNER + " LIMIT " + limit)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Last Rows")
                        .returns("id\tk\n" + slice(all, all.length - 3, all.length));
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testBindVariableLimitReachesTheParallelJoinAndReadsNoTail() throws Exception {
        // A LIMIT whose bound the compilation does not know reads the last rows of the first table of a join
        // that it reaches through operators that read one row of their input per row they return, and keeps
        // the ordinary plan there. It reaches the parallel join of each branch of a UNION ALL, and reads no
        // tail of it: a positive LIMIT narrows the join's first window, and a zero or negative one leaves it
        // unbounded.
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{
                    LEFT,
                    "SELECT * FROM (" + INNER + ")",
                    "WITH j AS (" + INNER + ") SELECT * FROM j",
                    "SELECT t.id + 1 y, w.k FROM t JOIN w ON t.k = w.k",
                    INNER + " WHERE now() > '2020-01-01'::TIMESTAMP",
                    // the ASOF and LT joins whose master is the hash join
                    "SELECT t.id, w.k, q.v FROM t JOIN w ON t.k = w.k ASOF JOIN q",
                    "SELECT t.id, w.k, q.v FROM t JOIN w ON t.k = w.k ASOF JOIN q ON t.k = q.v",
                    "SELECT t.id, w.k, q.v FROM t JOIN w ON t.k = w.k LT JOIN q",
                    "SELECT t.id, w.k, q.v FROM t JOIN w ON t.k = w.k ASOF JOIN (SELECT * FROM q WHERE v > 0) q",
                    "SELECT t.id, w.k, q.v FROM t LEFT JOIN w ON t.k = w.k ASOF JOIN q",
            }) {
                final String[] all = lines(sql);
                final String limited = sql + " LIMIT $1";
                for (int lo : new int[]{-3, 3, -7, 0}) {
                    bindVariableService.clear();
                    bindVariableService.setLong(0, lo);
                    assertOrdinaryPlan(limited, sqlExecutionContext);
                    assertQuery(limited)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .expectSize(lo <= 0)
                            .withPlanContaining("Last Rows")
                            .returns(header(sql) + (lo < 0 ? slice(all, all.length + lo, all.length) : slice(all, 0, lo)));
                }
            }
            for (String sql : new String[]{
                    INNER + " UNION ALL SELECT id, k FROM t",
                    "SELECT id, k FROM t UNION ALL " + INNER,
            }) {
                final String[] all = lines(sql);
                final String header = header(sql);
                final String limited = sql + " LIMIT $1";
                bindVariableService.clear();
                bindVariableService.setLong(0, -3);
                try (RecordCursorFactory factory = select(limited)) {
                    Assert.assertTrue(limited, findAll(factory, sqlExecutionContext).size() > 0);
                    for (int lo : new int[]{-3, 3, -7, 0}) {
                        bindVariableService.setLong(0, lo);
                        final String label = limited + ", $1 = " + lo;
                        final String expected = lo < 0 ? slice(all, all.length + lo, all.length) : slice(all, 0, lo);
                        AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting();
                        assertFactory(factory)
                                .withContext(sqlExecutionContext)
                                .noRandomAccess()
                                .expectSize(lo <= 0)
                                .returns(header + expected);
                        // The first window of the last execution, whose rows the assertion read.
                        Assert.assertEquals(label, lo > 0 ? lo : Long.MAX_VALUE, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                        // The plan shows the LIMIT's value only while a cursor of the factory is open.
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            final String plan = plan(factory, sqlExecutionContext);
                            TestUtils.assertContains(label, plan, "[" + lo + "]");
                            TestUtils.assertNotContains(label, plan, "Last Rows");
                        }
                    }
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testFanOutLimitOfAScanBelowTheJoin() throws Exception {
        // The LIMIT counts the rows that UNNEST makes of each row of the filtered scan, which reads back from
        // its end until it has enough of them. A parallel join would take the filter over and drop that LIMIT,
        // so a join over such a scan keeps the ordinary plan.
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE ta (id INT, k INT, x INT, s STRING, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta SELECT x::INT, (x % 13)::INT, (x % 7)::INT, 'n' || x, ARRAY[x::DOUBLE, (x + 1)::DOUBLE], (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(100)");
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String filter : new String[]{"ta.x > 1", "ta.x > 1 AND ta.s ~ '^n'"}) {
                        final String sql = "SELECT ta.id, a.v, w.k FROM ta LEFT JOIN w ON w.k = ta.id CROSS JOIN UNNEST(ta.arr) a(v) WHERE " + filter;
                        final String[] all = lines(sql);
                        assertOrdinaryPlan(sql + " LIMIT -3", sqlExecutionContext);
                        assertQuery(sql + " LIMIT -3")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("fan-out limit: 3")
                                .returns("id\tv\tk\n" + slice(all, all.length - 3, all.length));
                        bindVariableService.clear();
                        bindVariableService.setLong(0, -5);
                        assertQuery(sql + " LIMIT $1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("id\tv\tk\n" + slice(all, all.length - 5, all.length));
                        bindVariableService.clear();
                        // no LIMIT, no fan-out limit
                        assertParallelHashJoin(sql, sqlExecutionContext);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testLimitAtTheMaximumNegativeLimit() throws Exception {
        // The ordinary plan reads at most cairo.sql.max.negative.limit last rows of the first table.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 5);
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{INNER, LEFT}) {
                assertReadsTail(sql, -4, 0);
                assertReadsTail(sql, -5, 0);
                assertReadsTail(sql, -5, -4);
                assertKeepsParallel(sql, -6, 0);
                assertKeepsParallel(sql, -6, -4);
            }
        });
    }

    @Test
    public void testMalformedLimitsFailAsWithTheOrdinaryPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String limit : new String[]{"'abc'", "x", "true", "NULL", "NULL, -3", "-3, 5", "-3, 'abc'", "-", "-'abc'", "-3, -'abc'"}) {
                final String sql = INNER + " LIMIT " + limit;
                sqlExecutionContext.setParallelHashJoinEnabled(false);
                final String expected = failure(sql);
                sqlExecutionContext.setParallelHashJoinEnabled(true);
                Assert.assertEquals(sql, expected, failure(sql));
            }
        });
    }

    @Test
    public void testNegativeLimitPlans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery(INNER + " LIMIT -3")
                    .noLeakCheck()
                    .assertsPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Hash Join Light
                                      condition: w.k=t.k
                                        Last Rows
                                          limit: 3
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: w
                            """);
            assertQuery(LEFT + " LIMIT 3")
                    .noLeakCheck()
                    .assertsPlanContaining("Async Hash Join workers:", "Frame forward scan on: t");
        });
    }

    @Test
    public void testNegativeLimitReadsTheTailAfterAnInsert() throws Exception {
        // A query that runs again after new rows arrive reads the new tail. Row 501 of t has key 7, which
        // w holds twice.
        assertMemoryLeak(() -> {
            createTables();
            final String limited = INNER + " LIMIT -3";
            try (RecordCursorFactory factory = select(limited)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertContains(limited + ", before the INSERT", plan(factory, sqlExecutionContext), "Last Rows");
                    TestUtils.drainCursor(cursor);
                }
                // The INSERT lands between the two executions of the held factory, and between the reads
                // of the builder's own factory before and after it.
                assertQuery(limited)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .mutateWith("INSERT INTO t VALUES (501, 7, 4, (501 * 3_600_000_000)::TIMESTAMP)")
                        .returns(
                                """
                                        id\tk
                                        499\t5
                                        500\t6
                                        500\t6
                                        """,
                                """
                                        id\tk
                                        500\t6
                                        501\t7
                                        501\t7
                                        """
                        );
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertContains(limited + ", after the INSERT", plan(factory, sqlExecutionContext), "Last Rows");
                }
            }
        });
    }

    @Test
    public void testNegativeLimitsLongerThanTheResult() throws Exception {
        // The join has fewer rows than the LIMIT asks for, or none, so the ordinary plan reads the first
        // table back to its first row. t.x is below 7, and rows 499 and 500 of t have keys 5 and 6, which
        // w holds twice each.
        assertMemoryLeak(() -> {
            createTables();
            assertReadsTail(INNER + " WHERE t.x > 100 LIMIT -3", "");
            assertReadsTail(INNER + " WHERE t.id > 498 LIMIT -7", """
                    499\t5
                    499\t5
                    500\t6
                    500\t6
                    """);
        });
    }

    @Test
    public void testNegativeLimitsThatNeedEveryRow() throws Exception {
        // A sort, an aggregate, a window function or a join that loses the first table's order reads every
        // row before the LIMIT does, and an ORDER BY in the scan's order alone does not.
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{
                    INNER + " ORDER BY t.id DESC, w.k",
                    INNER + " ORDER BY t.ts, t.id",
                    INNER + " ORDER BY w.ts, t.ts",
                    "SELECT DISTINCT t.id, w.k FROM t JOIN w ON t.k = w.k ORDER BY t.id, w.k",
                    "SELECT t.id, row_number() OVER () r FROM t JOIN w ON t.k = w.k",
                    "SELECT t.x, w.k, count() n FROM t JOIN w ON t.k = w.k AND t.id + w.k > 0 ORDER BY t.x, w.k",
                    "SELECT t.id, w.k, u.k uk FROM t LEFT JOIN w ON t.k = w.k RIGHT JOIN u ON t.k = u.k",
                    "SELECT t.id, w.k, u.k uk FROM t LEFT JOIN w ON t.k = w.k FULL JOIN u ON t.k = u.k",
                    "SELECT t.id, w.k, w2.k k2 FROM t LEFT JOIN w ON t.k = w.k LT JOIN w w2 ON t.k = w2.k",
                    INNER + " UNION ALL SELECT id, k FROM t",
                    "SELECT id, k FROM t UNION ALL " + INNER,
                    "SELECT * FROM (" + INNER + " LIMIT 100)",
                    INNER + " ORDER BY t.id",
                    "SELECT t.id + 1 y, w.k FROM t JOIN w ON t.k = w.k ORDER BY y, k",
                    "SELECT -t.id y FROM t JOIN w ON t.k = w.k ORDER BY y",
                    // the first table has no order of its own
                    "SELECT n.id, w.k FROM n JOIN w ON n.k = w.k ORDER BY n.id",
                    "SELECT t.ts, sum(w.k) s FROM t JOIN w ON t.k = w.k AND t.id + w.k > 0 SAMPLE BY 1d FILL(LINEAR)",
                    // the lateral join reads the sub-query a second time, for the keys of its rows
                    "SELECT j.id, j.k, l.n FROM (" + INNER + ") j LEFT JOIN LATERAL (SELECT count() n FROM u WHERE u.k = j.k) l",
                    "SELECT u.k, j.id FROM u LEFT JOIN (" + LEFT + ") j ON j.k = u.k",
                    "WITH j AS (" + INNER + ") SELECT a.id, b.k FROM j a JOIN j b ON a.id = b.id",
            }) {
                assertKeepsParallel(sql, -3, 0);
                assertKeepsParallel(sql, -7, -2);
            }
        });
    }

    @Test
    public void testNegativeLimitsThatReadTheTail() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v AS (" + INNER + ")");
            for (String sql : new String[]{
                    INNER,
                    LEFT,
                    INNER + " WHERE t.x > 1",
                    "SELECT t.id, w.k FROM t JOIN w ON t.k = w.k AND t.x + w.k > 5",
                    "SELECT t.id, w.k FROM t LEFT JOIN w ON t.k = w.k AND w.k > t.x",
                    LEFT + " WHERE t.x > 1 AND w.k > 5",
                    "SELECT t.id, w.k FROM t JOIN (SELECT * FROM w WHERE k > 3) w ON t.k = w.k",
                    "SELECT t.id, w.k FROM (SELECT * FROM t WHERE ts > '1970-01-05') t JOIN w ON t.k = w.k",
                    "SELECT t.id + 1 y, w.k FROM t JOIN w ON t.k = w.k",
                    INNER + " ORDER BY t.ts",
                    INNER + " ORDER BY t.ts DESC",
                    INNER + " WHERE t.x > 1 ORDER BY t.ts DESC",
                    "SELECT * FROM (SELECT t.ts, t.id, w.k FROM t JOIN w ON t.k = w.k ORDER BY t.ts) ORDER BY ts",
                    "SELECT n.id, w.k FROM n JOIN w ON n.k = w.k",
                    "SELECT t.ts z, t.id + 1 y, w.k FROM t LEFT JOIN w ON t.k = w.k ORDER BY z",
                    "SELECT * FROM (SELECT t.ts, t.id, w.k FROM t JOIN w ON t.k = w.k) ORDER BY ts",
                    "SELECT * FROM (" + INNER + ") WHERE id > 2",
                    "WITH j AS (" + INNER + ") SELECT * FROM j",
                    "SELECT * FROM v",
                    "SELECT t.id, w.k, u.k uk FROM t JOIN w ON t.k = w.k JOIN u ON t.k = u.k",
                    "SELECT t.id, w.k, u.k uk FROM t LEFT JOIN w ON t.k = w.k LEFT JOIN u ON t.k = u.k",
                    "SELECT t.id, w.k, q.v FROM t LEFT JOIN w ON t.k = w.k ASOF JOIN q",
                    "SELECT t.id, w.k, q.v FROM t LEFT JOIN w ON t.k = w.k LT JOIN q",
                    "SELECT t.id, w.k, u.k uk FROM t LEFT JOIN w ON t.k = w.k CROSS JOIN u",
                    "SELECT t.id, w.k, q.v FROM t ASOF JOIN q JOIN w ON t.k = w.k",
            }) {
                assertReadsTail(sql, -1, 0);
                assertReadsTail(sql, -3, 0);
                assertReadsTail(sql, -7, -2);
            }
            // A join over the hash join of a sub-query, whose keys are not the first table's, reads every
            // row of the hash join.
            final String nested = "SELECT a.id, a.k, u.k uk FROM (" + INNER + ") a JOIN u ON a.k = u.k";
            assertKeepsParallel(nested, -3, 0);
            assertKeepsParallel(nested, -7, -2);
        });
    }

    @Test
    public void testNegativeLimitsThatReadTheTailWithTheJitOff() throws Exception {
        // Without the JIT, the async filter of the first table runs in Java, and stops at the rows that the
        // LIMIT needs, from the table's end.
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try {
                for (String sql : new String[]{INNER + " WHERE t.x > 1", INNER + " WHERE t.x > 1 ORDER BY t.ts DESC"}) {
                    assertQuery(sql + " LIMIT -3")
                            .noLeakCheck()
                            .assertsPlanContaining("Async Filter workers:");
                    assertReadsTail(sql, -1, 0);
                    assertReadsTail(sql, -3, 0);
                    assertReadsTail(sql, -7, -2);
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testNegativeLimitsWithOtherBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The factory puts two negative bounds in order, and folds the literals of a bound.
            for (String limit : new String[]{"-7, -2", "-2, -7", "-(5 + 2), 1 - 3"}) {
                final String[] all = lines(INNER);
                assertReadsTail(INNER + " LIMIT " + limit, slice(all, all.length - 7, all.length - 2));
            }
            // These skip a number of rows from the first one, or read more last rows than the ordinary
            // plan reads alone.
            for (String limit : new String[]{"3", "2, -3", "0, -1", "-20_000"}) {
                assertParallelHashJoin(INNER + " LIMIT " + limit, sqlExecutionContext);
            }
            // This one takes no row from the last ones, which the ordinary plan reads alone.
            assertOrdinaryPlan(INNER + " LIMIT -3, -3", sqlExecutionContext);
        });
    }

    // The list of queries mixes sorted, timestamped and plain results, whose random access and
    // designated timestamp the assertion takes from the factory.
    private void assertKeepsParallel(String sql, int lo, int hi) throws Exception {
        final String limited = sql + limit(lo, hi);
        assertParallelHashJoin(limited, sqlExecutionContext);
        final String[] all = lines(sql);
        assertQuery(limited)
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .expectSize()
                .returns(header(sql) + slice(all, all.length + lo, all.length + hi));
    }

    private void assertReadsTail(String sql, int lo, int hi) throws Exception {
        final String[] all = lines(sql);
        assertReadsTail(sql + limit(lo, hi), slice(all, all.length + lo, all.length + hi));
    }

    // The ordinary plan reads the tail: the master scan of its join stops at the rows that the LIMIT
    // needs, from the table's end, which its plan shows as a limit of a Last Rows read or of a filter.
    // The assertion takes the random access and the designated timestamp from the factory, as in
    // assertKeepsParallel().
    private void assertReadsTail(String limited, String expected) throws Exception {
        assertOrdinaryPlan(limited, sqlExecutionContext);
        assertQuery(limited)
                .noLeakCheck()
                .inferTimestamp()
                .inferRandomAccess()
                .expectSize()
                .withPlanContaining("limit: ")
                .returns(header(limited) + expected);
        // Later executions of the same factory read the tail too: the second follows an execution that
        // read every row, and the third one that read no row.
        try (RecordCursorFactory factory = select(limited)) {
            for (int execution = 1; execution <= 3; execution++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (execution != 2) {
                        Assert.assertEquals(limited + ", execution " + execution, expected, print(cursor, factory));
                    }
                }
            }
        }
    }

    // t has 500 rows, more than w and u, so that no INNER join swaps its inputs.
    private void createTables() throws SqlException {
        execute("CREATE TABLE t (id INT, k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE w (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE q (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE u (k INT)");
        execute("CREATE TABLE n (id INT, k INT)");
        execute("INSERT INTO n SELECT x::INT, (x % 13)::INT FROM long_sequence(100)");
        // k is NULL in every 11th row, and has no match in w where it is 0
        execute("INSERT INTO t SELECT x::INT, CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 13)::INT END, (x % 7)::INT, (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(500)");
        // two rows of each of ten keys, and a NULL key
        execute("INSERT INTO w SELECT (1 + x % 10)::INT, x::TIMESTAMP FROM long_sequence(20)");
        execute("INSERT INTO w VALUES (NULL, 21::TIMESTAMP)");
        execute("INSERT INTO q SELECT (x % 3)::INT, (x * 7_200_000_000)::TIMESTAMP FROM long_sequence(250)");
        execute("INSERT INTO u SELECT x::INT FROM long_sequence(12)");
    }

    // The position and message of the error that the query fails with, in its compilation or execution.
    private String failure(String sql) {
        try {
            read(sql);
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        } catch (ImplicitCastException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        }
        Assert.fail("expected the query to fail: " + sql);
        return null;
    }

    // The column names of the ordinary plan, the header of its rows.
    private String header(String sql) throws SqlException {
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = select(sql)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(true);
        }
    }

    private String limit(int lo, int hi) {
        return " LIMIT " + lo + (hi == 0 ? "" : ", " + hi);
    }

    // The rows of the ordinary plan.
    private String[] lines(String sql) throws SqlException {
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        try {
            final String[] lines = read(sql).split("\n");
            Assert.assertTrue(sql, lines.length > 10);
            return lines;
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(true);
        }
    }

    private String print(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink rows = new StringSink();
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
        }
        return rows.toString();
    }

    private String read(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            return print(cursor, factory);
        }
    }

    private String slice(String[] lines, int lo, int hi) {
        final StringSink rows = new StringSink();
        for (int i = lo; i < hi; i++) {
            rows.put(lines[i]).put('\n');
        }
        return rows.toString();
    }
}
