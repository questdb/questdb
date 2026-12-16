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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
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
        // a serial filter evaluates the rows a cursor reads and no other, so the evaluations pin the rows each step of
        // a LIMIT reads
        assertWithCounted(() -> {
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                final String filteredSlave = "SELECT count(*) FROM (SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1) ";
                final String filteredMaster = "SELECT count(*) FROM (SELECT * FROM (SELECT * FROM t0 WHERE counted(c) = 1) CROSS JOIN t1 ";
                // the skip sizes the slave in one pass, then skips 7 slave rows, up to x = 601
                assertCount(filteredSlave + "LIMIT 7)", 7, T0_ROWS + 601);
                // the first master row, x = 1, joins the 10 rows of t1
                assertCount(filteredMaster + "LIMIT 7)", 7, 1);
                // the skip of 250 sizes the slave, skips 2 master rows and 50 slave rows, up to x = 4_901, and the 10
                // rows the LIMIT takes reach x = 5_901
                assertCount(filteredSlave + "LIMIT 250, 260)", 10, T0_ROWS + 5_901);
                // the skip of 250 skips 25 master rows and reads the 26th, x = 2_501
                assertCount(filteredMaster + "LIMIT 250, 260)", 10, 2_501);
                // sizing the join counts the slave in one pass; after the rewind, the skip of 693 rows sizes the slave
                // again, skips 6 master rows and 93 slave rows, up to x = 9_201
                assertCount(filteredSlave + "LIMIT -7)", 7, 2 * T0_ROWS + 9_201);
                assertQuery(filteredMaster + "LIMIT -7)").noLeakCheck().noRandomAccess().expectSize().returns("count\n7\n");
                assertQuery(filteredSlave + "LIMIT -5_000)").noLeakCheck().noRandomAccess().expectSize().returns("count\n1000\n");
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
    }

    @Test
    public void testSizeAfterPartialIteration() throws Exception {
        assertWithCounted(() -> {
            final String query = "SELECT * FROM t1 CROSS JOIN (SELECT * FROM t0 WHERE counted(c) = 1)";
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
                        // each master row the read reaches makes a pass over the slave, and the count finishes the
                        // last pass
                        final long passes = rowsRead == 0 ? 1 : (rowsRead - 1) / 100 + 1;
                        Assert.assertEquals("rows read: " + rowsRead, passes * T0_ROWS, evaluationCount.get());

                        cursor.toTop();
                        evaluationCount.set(0);
                        counter.clear();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(total, counter.get());
                        Assert.assertEquals(T0_ROWS, evaluationCount.get());
                    }
                }
            }
        });
    }

    @Test
    public void testSizeAfterSkipSerialFilter() throws Exception {
        assertWithCounted(() -> {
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
                        // the skip sizes the slave in one pass, skips 2 master rows and 50 slave rows, up to x = 4_901
                        Assert.assertEquals(T0_ROWS + 4_901, evaluationCount.get());
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(1000 - 250, counter.get());
                        // the count reuses the size the skip took and finishes the slave pass the skip began
                        Assert.assertEquals(2 * T0_ROWS, evaluationCount.get());
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
        });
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
