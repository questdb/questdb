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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The parallel hash join over an input that knows before its first frame that it has no rows, such as a
 * scan behind a false runtime constant, see {@link RecordCursor#isKnownEmpty()}. A join that the input
 * empties builds no hash table and reads no row of its other inputs. The filter of the other input
 * counts the rows that an execution reads. A bind variable opens and closes the gate, so that one
 * compiled query executes both ways.
 */
public class AsyncHashJoinKnownEmptyTest extends AbstractCairoTest {
    private static final int B_ROWS = 6;
    private static final String COUNTED_B = "(SELECT * FROM b WHERE test_latched_counter()) b";
    private static final String GATED_A = "(SELECT * FROM a WHERE $1 = 1) a";
    private static final String GATED_C = "(SELECT * FROM c WHERE $1 = 1) c";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @After
    public void tearDownCounter() {
        TestLatchedCounterFunctionFactory.reset(null);
        bindVariableService.clear();
    }

    @Test
    public void testEmptyBuildOfInnerJoinReadsNoProbe() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertGated("SELECT b.v, a.x FROM " + COUNTED_B + " JOIN " + GATED_A + " ON b.k = a.k", 0, """
                    v\tx
                    """, """
                    v\tx
                    10\t1
                    20\t2
                    """);
        });
    }

    @Test
    public void testEmptyBuildOfLaterInnerJoinReadsNoInput() throws Exception {
        // The INNER join with c empties the stack, whichever stage it is, and an outer join after it.
        assertMemoryLeak(() -> {
            createTables();
            final String opened = """
                    x\tv\ty
                    1\t10\t100
                    3\tnull\t300
                    """;
            assertGated("SELECT a.x, b.v, c.y FROM a LEFT JOIN " + COUNTED_B + " ON a.k = b.k JOIN " + GATED_C + " ON a.k = c.k", 0, "x\tv\ty\n", opened);
            // Without the filter on a, the INNER join could swap its inputs and would keep the ordinary plan.
            assertGated("SELECT a.x, b.v, c.y FROM (SELECT * FROM a WHERE x > 0) a JOIN " + GATED_C + " ON a.k = c.k LEFT JOIN " + COUNTED_B + " ON a.k = b.k", 0, "x\tv\ty\n", opened);
        });
    }

    @Test
    public void testEmptyBuildOfLeftJoinKeepsTheRows() throws Exception {
        // A LEFT join returns the rows of its left input with no match, so it reads the other inputs.
        assertMemoryLeak(() -> {
            createTables();
            assertGated("SELECT b.v, a.x FROM " + COUNTED_B + " LEFT JOIN " + GATED_A + " ON b.k = a.k", B_ROWS, """
                    v\tx
                    10\tnull
                    20\tnull
                    40\tnull
                    50\tnull
                    60\tnull
                    70\tnull
                    """, """
                    v\tx
                    10\t1
                    20\t2
                    40\tnull
                    50\tnull
                    60\tnull
                    70\tnull
                    """);
            assertGated("SELECT a.x, b.v, c.y FROM a LEFT JOIN " + GATED_C + " ON a.k = c.k LEFT JOIN " + COUNTED_B + " ON a.k = b.k", B_ROWS, """
                    x\tv\ty
                    1\t10\tnull
                    2\t20\tnull
                    3\tnull\tnull
                    """, """
                    x\tv\ty
                    1\t10\t100
                    2\t20\tnull
                    3\tnull\t300
                    """);
        });
    }

    @Test
    public void testEmptyJoinReadsNoRowOfItsParentsOtherInput() throws Exception {
        // The join's cursor is known to be empty too, which spares a CROSS join its left input.
        assertMemoryLeak(() -> {
            createTables();
            // With the gate open, b's filter runs b.v < 20 ahead of the counter, which then counts b's one row below 20.
            assertGated("SELECT b.v, j.x, j.y FROM " + COUNTED_B + " CROSS JOIN (SELECT a.x, c.y FROM " + GATED_A + " LEFT JOIN c ON a.k = c.k) j WHERE b.v < 20", 0, 1, """
                    v\tx\ty
                    """, """
                    v\tx\ty
                    10\t1\t100
                    10\t2\tnull
                    10\t3\t300
                    """);
        });
    }

    @Test
    public void testEmptyProbeBuildsNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String opened = """
                    x\tv
                    1\t10
                    2\t20
                    3\tnull
                    """;
            assertGated("SELECT a.x, b.v FROM " + GATED_A + " LEFT JOIN " + COUNTED_B + " ON a.k = b.k", 0, "x\tv\n", opened);
            // an ON condition that reads both tables
            assertGated("SELECT a.x, b.v FROM " + GATED_A + " LEFT JOIN " + COUNTED_B + " ON a.k = b.k AND b.v > a.x", 0, "x\tv\n", opened);
            // a projection between the gate and the join
            assertGated("SELECT a.z x, b.v FROM (SELECT x z, k j FROM a WHERE $1 = 1) a LEFT JOIN " + COUNTED_B + " ON a.j = b.k", 0, "x\tv\n", opened);
            assertGated("SELECT a.x, b.v FROM (SELECT * FROM a WHERE ts >= '1970' AND $1 = 1) a JOIN " + COUNTED_B + " ON a.k = b.k", 0, "x\tv\n", """
                    x\tv
                    1\t10
                    2\t20
                    """);
        });
    }

    @Test
    public void testPageFrameCursorsOfGatedScansKnowThatTheyAreEmpty() throws Exception {
        // The root, a column projection, and the NULL columns of a WINDOW join that matches no row each hand
        // out their own cursor over the gate's.
        assertMemoryLeak(() -> {
            createTables();
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            for (String sql : new String[]{
                    "SELECT * FROM a WHERE $1 = 1",
                    "SELECT x, k FROM a WHERE $1 = 1",
                    "SELECT k, x, k k2 FROM a WHERE $1 = 1",
                    "SELECT a.x, a.ts, sum(b.v) s FROM " + GATED_A + " WINDOW JOIN b ON (0 = 1) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW",
            }) {
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertTrue(sql, factory.supportsPageFrameCursor());
                    for (int gate : new int[]{0, 1, 0}) {
                        bindVariableService.setInt(0, gate);
                        try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
                            Assert.assertEquals(sql, gate == 0, cursor.isKnownEmpty());
                            Assert.assertEquals(sql, gate == 0, cursor.next() == null);
                        }
                    }
                }
            }
        });
    }

    // Executes the query with the gate shut, open and shut again, under the operator and under the ordinary plan, and
    // asserts the rows, and the rows of b that an execution with the gate shut reads.
    private void assertGated(String sql, int shutReads, String shutRows, String openRows) throws Exception {
        assertGated(sql, shutReads, B_ROWS, shutRows, openRows);
    }

    private void assertGated(String sql, int shutReads, int openReads, String shutRows, String openRows) throws Exception {
        for (boolean isParallel : new boolean[]{false, true}) {
            final String label = sql + (isParallel ? " [parallel]" : " [ordinary]");
            sqlExecutionContext.setParallelHashJoinEnabled(isParallel);
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(label, isParallel, plan(factory, sqlExecutionContext).contains("Hash Join workers:"));
                assertExecution(label, factory, 0, shutReads, shutRows);
                assertExecution(label, factory, 1, openReads, openRows);
                assertExecution(label, factory, 0, shutReads, shutRows);
            }
        }
    }

    private void assertExecution(String label, RecordCursorFactory factory, int gate, int reads, String rows) throws SqlException {
        bindVariableService.setInt(0, gate);
        TestLatchedCounterFunctionFactory.reset(null);
        final long rowCount = rows.lines().count() - 1;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            TestUtils.assertEquals(label, rows, sink);
            Assert.assertEquals(label, reads, TestLatchedCounterFunctionFactory.getCount());
            // neither does a rewound cursor, nor a count of its rows
            if (reads == 0) {
                cursor.toTop();
                Assert.assertFalse(label, cursor.hasNext());
                cursor.toTop();
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(label, rowCount, counter.get());
                Assert.assertEquals(label, 0, TestLatchedCounterFunctionFactory.getCount());
            }
        }
        // a count alone, without a read before it
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
            Assert.assertEquals(label, rowCount, counter.get());
            Assert.assertEquals(label, reads, TestLatchedCounterFunctionFactory.getCount());
        }
    }

    private void createTables() throws SqlException {
        execute("CREATE TABLE a (x INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (v INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE c (y INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO a VALUES (1, 1, 0::TIMESTAMP), (2, 2, 1::TIMESTAMP), (3, 3, 2::TIMESTAMP)");
        execute("INSERT INTO b VALUES (10, 1, 0::TIMESTAMP), (20, 2, 1::TIMESTAMP), (40, 4, 3::TIMESTAMP), (50, 5, 4::TIMESTAMP), (60, NULL, 5::TIMESTAMP), (70, 7, 6::TIMESTAMP)");
        execute("INSERT INTO c VALUES (100, 1, 0::TIMESTAMP), (300, 3, 1::TIMESTAMP), (900, 9, 2::TIMESTAMP)");
    }
}
