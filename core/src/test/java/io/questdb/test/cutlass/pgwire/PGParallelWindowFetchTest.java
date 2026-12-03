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

package io.questdb.test.cutlass.pgwire;

import io.questdb.MessageBus;
import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceJob;
import io.questdb.cutlass.pgwire.DefaultPGCircuitBreakerRegistry;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Os;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Assert;
import org.junit.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Window functions over a filter with a bind variable, on tables above
 * {@code cairo.sql.parallel.window.min.rows}, fetched over PG Wire in batches of 1,000 rows.
 * Every execution must return the rows of its own bind values.
 */
public class PGParallelWindowFetchTest extends BasePGTest {
    private static final long ROW_COUNT = 300_000;
    private static final String RUNNING = " OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
    private static final int SYMBOL_COUNT = 10;

    /**
     * A running window over a Java filter with a bind variable plans as an Async Window over row
     * slices, which computes the table in rounds: while the query's thread returns the rows of
     * one round, the next round's tasks wait in the queue, and a batched fetch stops after 1,000
     * rows with such a round queued. On each next fetch the server writes the statement's bind
     * values again, and define() leaves the variable NULL until the value follows. A worker that
     * takes a queued task in that window filters with NULL and drops the task's rows. This server
     * has no query workers: the context's awaitPageFrameSequences(), which runs just before the
     * write, takes the queued tasks itself right after the wait, with the variable defined and
     * NULL, as a worker could. The wait must have computed the round by then, with the old value.
     */
    @Test
    public void testAsyncWindowRoundInFlightAtBatchBoundary() throws Exception {
        // the slices run the Java filter, which reads the connection's bind variables; a compiled
        // filter takes a copy of them when the cursor opens
        setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_ROUND_ROWS, 50_000);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WINDOW_TASK_ROWS, 16_384);
        assertMemoryLeak(() -> {
            // one DAY partition, one page frame, per 86,400 rows: four rounds of several tasks
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x * 1_000_000)::TIMESTAMP ts, x
                        FROM long_sequence(300_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final Port0PGConfiguration configuration = new Port0PGConfiguration() {
                @Override
                public int getWorkerCount() {
                    return 1;
                }
            };
            final MessageBus messageBus = engine.getMessageBus();
            // the most tasks queued when the server was about to write the bind values again
            final AtomicLong queuedAtRewrite = new AtomicLong();
            final TestWorkerPool networkPool = new TestWorkerPool(configuration);
            try (
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                            engine,
                            engine.getConfiguration().getCircuitBreakerConfiguration()
                    );
                    PGServer server = createPGWireServer(
                            configuration,
                            engine,
                            networkPool,
                            new DefaultPGCircuitBreakerRegistry(configuration, engine.getConfiguration()),
                            () -> new SqlExecutionContextImpl(engine, 4) {
                                @Override
                                public void awaitPageFrameSequences() {
                                    final long queued = messageBus.getUnorderedPageFrameReducePubSeq().current()
                                            - messageBus.getUnorderedPageFrameReduceSubSeq().current();
                                    queuedAtRewrite.accumulateAndGet(queued, Math::max);
                                    super.awaitPageFrameSequences();
                                    // what PGPipelineEntry does next, short of writing the value
                                    final BindVariableService bindVariableService = getBindVariableService();
                                    bindVariableService.clear();
                                    try {
                                        bindVariableService.define(0, ColumnType.LONG, 0);
                                    } catch (SqlException e) {
                                        throw new AssertionError(e);
                                    }
                                    // a worker takes the queued tasks, one per call
                                    while (true) {
                                        if (UnorderedPageFrameReduceJob.consumeQueue(
                                                messageBus.getUnorderedPageFrameReduceQueue(),
                                                messageBus.getUnorderedPageFrameReduceSubSeq(),
                                                record,
                                                circuitBreaker,
                                                null
                                        )) {
                                            break;
                                        }
                                    }
                                }
                            }
                    );
                    WorkerPool ignore = networkPool
            ) {
                Assert.assertNotNull(server);
                networkPool.start(LOG);
                for (int i = 0; i < 60_000 && !server.isListening(); i++) {
                    Os.sleep(1);
                }
                try (Connection connection = getConnection(Mode.EXTENDED, server.getPort(), true, -1)) {
                    final String sql = "SELECT x, sum(x)" + RUNNING + " s FROM t WHERE x > ?";
                    assertRowSlicesPlan(connection, sql);
                    // a batched fetch needs a transaction: outside one the driver fetches every row at once
                    connection.setAutoCommit(false);
                    try (PreparedStatement statement = connection.prepareStatement(sql)) {
                        statement.setFetchSize(1000);
                        for (long lowerBound : new long[]{1_000, 150_000}) {
                            statement.setLong(1, lowerBound);
                            long x = lowerBound;
                            try (ResultSet rs = statement.executeQuery()) {
                                while (rs.next()) {
                                    x++;
                                    assertRunningSum(rs, x, lowerBound);
                                }
                            }
                            Assert.assertEquals("bind " + lowerBound + ": last x", ROW_COUNT, x);
                        }
                    }
                    connection.commit();
                }
                // the path under test: a round was queued at a batch boundary
                Assert.assertTrue(queuedAtRewrite.get() > 0);
            }
        });
    }

    /**
     * Plans as {@code CachedWindowLight} over an Async Filter: the window takes every row of the
     * filter before it returns the first, so no task is in flight at a batch boundary. This pins
     * the batched fetch of a statement executed twice with different binds.
     */
    @Test
    public void testParallelWindowWithBindVariablesBatchedFetch() throws Exception {
        sharedQueryWorkerCount = 4;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
                execute("""
                        CREATE TABLE t AS (
                            SELECT (x * 1_000_000)::TIMESTAMP ts, ('k' || (x % 10))::SYMBOL sym, x
                            FROM long_sequence(300_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                // a batched fetch needs a transaction: outside one the driver fetches every row at once
                connection.setAutoCommit(false);
                try (PreparedStatement statement = connection.prepareStatement("SELECT ts, sym, sum(x) OVER (PARTITION BY sym) FROM t WHERE x > ?")) {
                    for (long lowerBound : new long[]{100_000, 250_000}) {
                        statement.setLong(1, lowerBound);
                        statement.setFetchSize(0);
                        final List<String> reference = fetch(statement);
                        statement.setFetchSize(1000);
                        final List<String> batched = fetch(statement);
                        assertRows(lowerBound, reference);
                        Assert.assertEquals("bind " + lowerBound + ": row count", reference.size(), batched.size());
                        for (int i = 0, n = reference.size(); i < n; i++) {
                            Assert.assertEquals("bind " + lowerBound + ", row " + i, reference.get(i), batched.get(i));
                        }
                    }
                }
                connection.commit();
                connection.setAutoCommit(true);
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    // The plan the statement takes with its bind variable set: an Async Window over row slices
    // whose filter the slices run as Java code.
    private static void assertRowSlicesPlan(Connection connection, String sql) throws Exception {
        final StringBuilder plan = new StringBuilder();
        try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
            explain.setLong(1, 1);
            try (ResultSet rs = explain.executeQuery()) {
                while (rs.next()) {
                    plan.append(rs.getString(1)).append('\n');
                }
            }
        }
        Assert.assertTrue(plan.toString(), plan.indexOf("Async Window") >= 0);
        Assert.assertTrue(plan.toString(), plan.indexOf("rowSlices: true") >= 0);
        Assert.assertTrue(plan.toString(), plan.indexOf("filter: ") >= 0);
        Assert.assertTrue(plan.toString(), plan.indexOf("jit: true") < 0);
    }

    // The rows of x > lowerBound in table order: x = lowerBound + 1 + i, its symbol k(x % 10), and
    // the sum of the selected x of that symbol.
    private static void assertRows(long lowerBound, List<String> rows) {
        final long[] sums = new long[SYMBOL_COUNT];
        for (long x = lowerBound + 1; x <= ROW_COUNT; x++) {
            sums[(int) (x % SYMBOL_COUNT)] += x;
        }
        Assert.assertEquals("bind " + lowerBound + ": row count", ROW_COUNT - lowerBound, rows.size());
        for (int i = 0, n = rows.size(); i < n; i++) {
            final long x = lowerBound + 1 + i;
            final String row = rows.get(i);
            final String expectedSuffix = "|k" + (x % SYMBOL_COUNT) + '|' + sums[(int) (x % SYMBOL_COUNT)];
            Assert.assertTrue("bind " + lowerBound + ", row " + i + ": expected ..." + expectedSuffix + ", got " + row, row.endsWith(expectedSuffix));
        }
    }

    // row x of x > lowerBound and its running sum: the sum of lowerBound + 1 .. x
    private static void assertRunningSum(ResultSet rs, long x, long lowerBound) throws Exception {
        Assert.assertEquals("bind " + lowerBound + ": x", x, rs.getLong(1));
        Assert.assertEquals("bind " + lowerBound + ": running sum at x = " + x, (x * (x + 1) - lowerBound * (lowerBound + 1)) / 2, rs.getLong(2));
    }

    private static List<String> fetch(PreparedStatement statement) throws Exception {
        final List<String> rows = new ArrayList<>();
        try (ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                rows.add(rs.getString(1) + '|' + rs.getString(2) + '|' + rs.getLong(3));
            }
        }
        return rows;
    }
}
