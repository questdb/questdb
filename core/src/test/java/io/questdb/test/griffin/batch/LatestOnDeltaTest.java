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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * LATEST ON over a partition with a delta, whose index a single thread at a time reads, so that the driver reads the rows of
 * the keys as it claims a frame.
 */
public class LatestOnDeltaTest extends AbstractCairoTest {
    private static final int KEYS = 5;
    private static final int ROWS = 20_000;
    private static final AtomicInteger cursorCount = new AtomicInteger();
    private static final AtomicInteger rowCount = new AtomicInteger();
    private static volatile boolean hasDelta;
    // runs once the index has returned this many rows, unless it is 0
    private static volatile int cancelAt;
    private static volatile Runnable cancel;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                return hasDelta ? new DeltaStates(new KeyIndex()) : super.newPartitionFrameStateFactory(tableToken);
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCancellationBetweenTheRowsOfAKey() throws Exception {
        assertMemoryLeak(() -> withDelta(engine, sqlExecutionContext, () -> {
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            cancel = breaker::cancel;
            // no row of the key passes
            try (RecordCursorFactory factory = select("SELECT * FROM d WHERE k = 'k1' AND x % " + KEYS + " = 2 LATEST ON ts PARTITION BY k");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                cancelAt = 100;
                rowCount.set(0);
                TestUtils.assertContains(Assert.assertThrows(CairoException.class, cursor::hasNext).getFlyweightMessage(), "cancelled by user");
                // the run of the row that cancelled has fewer than 128 rows
                Assert.assertTrue("rows " + rowCount.get(), rowCount.get() < 100 + 128);
            } finally {
                cancelAt = 0;
                cancel = null;
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        }));
    }

    @Test
    public void testParallelRead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("latest-delta", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> assertDeltaReads(engine, compiler, context), configuration, LOG));
    }

    @Test
    public void testSerialRead() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertDeltaReads(engine, compiler, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testWaitOfThePredicateGoesOnWithItsRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foo (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            withDelta(engine, sqlExecutionContext, () -> {
                // the newest row of k3 waits, behind those of the keys before it, and none of the four newest ones passes
                final String sql = "SELECT k, x FROM d WHERE k IN ('k1', 'k2', 'k3', 'k4') AND x < " + (ROWS - 4 * KEYS)
                        + " AND (k <> 'k3' OR wait_wal_table('foo')) LATEST ON ts PARTITION BY k";
                execute("INSERT INTO foo VALUES (1)");
                final AtomicReference<TaskWait> pending = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(pending::set);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursorCount.set(0);
                    Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                    Assert.assertNotNull(pending.get());
                    drainWalQueue();
                    final StringSink rows = new StringSink();
                    while (cursor.hasNext()) {
                        rows.put(cursor.getRecord().getSymA(0)).put(' ').put(cursor.getRecord().getLong(1)).put('\n');
                    }
                    TestUtils.assertEquals("k1 19976\nk2 19977\nk3 19978\nk4 19979\n", rows);
                    // the read goes on after the wait, and opens the rows of no key again
                    Assert.assertEquals(4, cursorCount.get());
                } finally {
                    TaskWait.enter(previous);
                }
            });
        });
    }

    private static void assertDeltaReads(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        withDelta(engine, context, () -> {
            final String[][] cases = {
                    {
                            "k = 'k3'",
                            """
                            x\tk\tv\tts
                            19998\tk3\tv19999\t1970-01-01T00:00:00.019999Z
                            """
                    },
                    {
                            "k IN ('k1', 'k4', 'none')",
                            """
                            x\tk\tv\tts
                            19996\tk1\tv19997\t1970-01-01T00:00:00.019997Z
                            19999\tk4\tv20000\t1970-01-01T00:00:00.020000Z
                            """
                    },
                    {
                            "k IN ('k0', 'k1', 'k2', 'k3', 'k4')",
                            """
                            x\tk\tv\tts
                            19995\tk0\tv19996\t1970-01-01T00:00:00.019996Z
                            19996\tk1\tv19997\t1970-01-01T00:00:00.019997Z
                            19997\tk2\tv19998\t1970-01-01T00:00:00.019998Z
                            19998\tk3\tv19999\t1970-01-01T00:00:00.019999Z
                            19999\tk4\tv20000\t1970-01-01T00:00:00.020000Z
                            """
                    },
                    // the row that passes is the first one, one of a later run, the last one, or none
                    {
                            "k IN ('k1', 'k4') AND x % 7 = 3",
                            """
                            x\tk\tv\tts
                            19974\tk4\tv19975\t1970-01-01T00:00:00.019975Z
                            19981\tk1\tv19982\t1970-01-01T00:00:00.019982Z
                            """
                    },
                    {
                            "k IN ('k1', 'k2', 'k4') AND v LIKE '%77'",
                            """
                            x\tk\tv\tts
                            19976\tk1\tv19977\t1970-01-01T00:00:00.019977Z
                            """
                    },
                    {
                            "k IN ('k1', 'k2', 'k4') AND x < 5_000",
                            """
                            x\tk\tv\tts
                            4996\tk1\tv4997\t1970-01-01T00:00:00.004997Z
                            4997\tk2\tv4998\t1970-01-01T00:00:00.004998Z
                            4999\tk4\tv5000\t1970-01-01T00:00:00.005000Z
                            """
                    },
                    {
                            "k IN ('k1', 'k2', 'k4') AND x < " + KEYS,
                            """
                            x\tk\tv\tts
                            1\tk1\tv2\t1970-01-01T00:00:00.000002Z
                            2\tk2\tv3\t1970-01-01T00:00:00.000003Z
                            4\tk4\tv5\t1970-01-01T00:00:00.000005Z
                            """
                    },
                    {
                            "k IN ('k1', 'k2', 'k4') AND x < 0",
                            "x\tk\tv\tts\n"
                    },
                    {
                            "k IN ('k1', 'k2') AND (k = 'k1' OR x < 0)",
                            """
                            x\tk\tv\tts
                            19996\tk1\tv19997\t1970-01-01T00:00:00.019997Z
                            """
                    },
            };
            for (String[] testCase : cases) {
                final String filter = testCase[0];
                final String expected = testCase[1];
                final String latest = " WHERE " + filter + " LATEST ON ts PARTITION BY k";
                final StringSink plainActual = new StringSink();
                TestUtils.printSql(compiler, context, "SELECT * FROM plain" + latest, plainActual);
                TestUtils.assertEquals("plain: " + filter, expected, plainActual);

                cursorCount.set(0);
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, "SELECT * FROM d" + latest, actual);
                TestUtils.assertEquals("delta: " + filter, expected, actual);
                Assert.assertTrue("no read of the index: " + filter, cursorCount.get() > 0);
            }
        });
    }

    /**
     * Runs {@code test} on the batch engine over the table d, whose first day has a delta and an index of k, and plain, which
     * has the same rows. The second day has a row of a key that no query reads.
     */
    private static void withDelta(CairoEngine engine, SqlExecutionContext context, DeltaTest test) throws Exception {
        for (String table : new String[]{"d (x LONG, k SYMBOL INDEX, v VARCHAR, ts TIMESTAMP)", "plain (x LONG, k SYMBOL, v VARCHAR, ts TIMESTAMP)"}) {
            final String name = table.substring(0, table.indexOf(' '));
            engine.execute("CREATE TABLE " + table + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO " + name + " SELECT x - 1, 'k' || (x - 1) % " + KEYS + ", 'v' || x, x::TIMESTAMP FROM long_sequence(" + ROWS + ")", context);
            engine.execute("INSERT INTO " + name + " VALUES (-1, 'other', 'v', '1970-01-02')", context);
        }
        DeltaStates.addDelta(engine, "d");
        hasDelta = true;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            test.run();
        } finally {
            context.setQueryEngine(previousEngine);
            engine.releaseAllReaders();
            hasDelta = false;
        }
    }

    @FunctionalInterface
    private interface DeltaTest {
        void run() throws Exception;
    }

    /**
     * The rows of the key kn are those whose number has the remainder n.
     */
    private static final class KeyIndex extends DeltaStates.Index {

        @Override
        public RowCursor getCursor(int key, long minValue, long maxValue) {
            cursorCount.incrementAndGet();
            return new RowCursor() {
                private long row = maxValue - Math.floorMod(maxValue - (key - 1), KEYS);

                @Override
                public boolean hasNext() {
                    return row >= minValue;
                }

                @Override
                public long next() {
                    if (rowCount.incrementAndGet() == cancelAt) {
                        cancel.run();
                    }
                    final long next = row - minValue;
                    row -= KEYS;
                    return next;
                }
            };
        }
    }
}
