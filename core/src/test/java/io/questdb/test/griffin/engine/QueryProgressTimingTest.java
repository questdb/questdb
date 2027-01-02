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

package io.questdb.test.griffin.engine;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionLease;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.metrics.QueryTrace;
import io.questdb.metrics.QueryTracingJob;
import io.questdb.mp.ConcurrentQueue;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class QueryProgressTimingTest extends AbstractCairoTest {

    @Before
    public void setup() {
        node1.getConfigurationOverrides().setProperty(PropertyKey.QUERY_TRACING_ENABLED, true);
    }

    @Test
    public void testCachedFactoryReopenResetsTimingState() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_reopen AS (SELECT x FROM long_sequence(2))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            final QueryRegistry registry = engine.getQueryRegistry();
            final LongList queryIds = new LongList();
            drain(queue);
            registry.setListener((query, id, context) -> {
                if ("tab_reopen".contentEquals(query)) {
                    queryIds.add(id);
                }
            });
            try (RecordCursorFactory factory = select("tab_reopen")) {
                Assert.assertTrue(factory instanceof QueryProgress);

                currentMicros = 1_000;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    currentMicros = 1_200;
                    Assert.assertTrue(cursor.hasNext());
                    currentMicros = 1_300;
                    cursor.suspendTimer();
                    currentMicros = 1_600;
                    cursor.resumeTimer();
                    while (cursor.hasNext()) {
                    }
                    currentMicros = 2_000;
                }
                Assert.assertEquals(1, queryIds.size());
                Assert.assertNull(registry.getEntry(queryIds.getQuick(0)));

                currentMicros = 3_000;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    currentMicros = 3_100;
                    Assert.assertTrue(cursor.hasNext());
                    while (cursor.hasNext()) {
                    }
                    currentMicros = 3_500;
                }
                Assert.assertEquals(2, queryIds.size());
                Assert.assertNull(registry.getEntry(queryIds.getQuick(1)));
            } finally {
                registry.setListener(null);
            }

            final QueryTrace firstTrace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(firstTrace));
            Assert.assertEquals(300_000L, firstTrace.clientWaitNanos);
            Assert.assertEquals(200_000L, firstTrace.firstRowNanos);
            Assert.assertEquals(Numbers.LONG_NULL, firstTrace.resourceGroupCpuWaitNanos);

            final QueryTrace secondTrace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(secondTrace));
            Assert.assertEquals(0, secondTrace.clientWaitNanos);
            Assert.assertEquals(100_000L, secondTrace.firstRowNanos);
            Assert.assertEquals(Numbers.LONG_NULL, secondTrace.resourceGroupCpuWaitNanos);
            Assert.assertFalse(queue.tryDequeue(new QueryTrace()));
        });
    }

    @Test
    public void testFailedBatchExecutionStaysWithItsCursorUntilClose() throws Exception {
        // A failed cursor keeps its execution until its consumer closes it: a second cursor of the same
        // cached plan gets another execution, so the timer calls of the failed cursor's error flush
        // cannot reach it.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE tab_fail AS (SELECT x FROM long_sequence(5_000))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM tab_fail WHERE test_fault()")) {
                Assert.assertTrue(factory.supportsConcurrentExecutions());
                drain(queue);
                currentMicros = 1_000;
                TestFaultFunctionFactory.armToFailAfter(3_000);
                final RecordCursor failed = factory.getCursor(sqlExecutionContext);
                try {
                    try {
                        while (failed.hasNext()) {
                        }
                        Assert.fail("expected the injected failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                    }
                    try {
                        failed.hasNext();
                        Assert.fail("a failed cursor must report its failure again");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                    }
                    currentMicros = 2_000;
                    try (RecordCursor other = factory.getCursor(sqlExecutionContext)) {
                        failed.suspendTimer();
                        currentMicros = 2_500;
                        failed.resumeTimer();
                        long count = 0;
                        while (other.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(5_000, count);
                        currentMicros = 3_000;
                    }
                } finally {
                    failed.close();
                    TestFaultFunctionFactory.disarm();
                }
                failed.close();
                final QueryTrace trace = new QueryTrace();
                Assert.assertTrue(queue.tryDequeue(trace));
                Assert.assertEquals(0, trace.clientWaitNanos);
                Assert.assertEquals(1_000_000L, trace.executionNanos);
                Assert.assertFalse(queue.tryDequeue(trace));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(5_000, count);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNoRowsLeavesFirstRowUnset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_empty (x LONG)");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            drain(queue);
            try (
                    RecordCursorFactory factory = select("tab_empty");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(cursor.hasNext());
            }
            final QueryTrace trace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(trace));
            Assert.assertEquals(-1, trace.firstRowNanos);
            Assert.assertEquals(0, trace.clientWaitNanos);
            Assert.assertEquals(Numbers.LONG_NULL, trace.resourceGroupCpuWaitNanos);
        });
    }

    @Test
    public void testPageFrameNextCleansUpWhenPartitionOpenThrows() throws Exception {
        // Mutation caught: removing the catch/close0(th)/rethrow path from
        // QueryProgress.RegisteredPageFrameCursor.next(long) leaves this query registered.
        // PageFrameCursor is a legacy-only scan interface.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_page_frame_error AS (SELECT x, timestamp_sequence(0, 1) ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            engine.releaseAllWriters();
            final QueryRegistry registry = engine.getQueryRegistry();
            final AtomicLong queryId = new AtomicLong(-1);
            registry.setListener((query, id, context) -> {
                if ("tab_page_frame_error".contentEquals(query)) {
                    queryId.set(id);
                }
            });
            try (RecordCursorFactory factory = select("tab_page_frame_error")) {
                Assert.assertTrue(factory instanceof QueryProgress);
                final PageFrameCursor cursor = factory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                final long id = queryId.get();
                Assert.assertTrue(id >= 0);
                Assert.assertNotNull(registry.getEntry(id));

                final TableToken tableToken = engine.verifyTableName("tab_page_frame_error");
                try (Path path = new Path().of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-01")) {
                    Assert.assertTrue(Files.rmdir(path, true));
                }

                try {
                    cursor.next();
                    Assert.fail();
                } catch (CairoException ignored) {
                }
                // Deliberately do not close cursor: next() must have closed it on the throw path.
                Assert.assertNull(registry.getEntry(id));
            } finally {
                registry.setListener(null);
            }
        }));
    }

    @Test
    public void testPageFrameNextStampsFirstRow() throws Exception {
        // Mutation caught: removing the first non-null frame stamp from
        // QueryProgress.RegisteredPageFrameCursor.next(long) leaves ttfr at -1.
        // PageFrameCursor is a legacy-only scan interface.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_page_frame AS (SELECT x FROM long_sequence(1))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            drain(queue);
            currentMicros = 1_000;
            try (
                    RecordCursorFactory factory = select("tab_page_frame");
                    PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)
            ) {
                Assert.assertTrue(factory instanceof QueryProgress);
                currentMicros = 1_500;
                Assert.assertNotNull(cursor.next());
                currentMicros = 2_000;
            }
            final QueryTrace trace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(trace));
            Assert.assertEquals(1_000_000L, trace.executionNanos);
            Assert.assertEquals(500_000L, trace.firstRowNanos);
        }));
    }

    @Test
    public void testPageFrameOpenRejectedWhileRecordCursorIsOpen() throws Exception {
        // PageFrameCursor mutual-exclusion checks apply only to legacy QueryProgress factories.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_record_first AS (SELECT x FROM long_sequence(1))");
            final QueryRegistry registry = engine.getQueryRegistry();
            final AtomicInteger registrationCount = new AtomicInteger();
            final AtomicLong firstQueryId = new AtomicLong(-1);
            final AtomicLong lastQueryId = new AtomicLong(-1);
            registry.setListener((query, id, context) -> {
                if ("tab_record_first".contentEquals(query)) {
                    firstQueryId.compareAndSet(-1, id);
                    lastQueryId.set(id);
                    registrationCount.incrementAndGet();
                }
            });

            boolean isRejected = false;
            boolean isFirstQueryUnregistered = false;
            int busyReadersBeforeSecondOpen = -1;
            int busyReadersAfterSecondOpen = -1;
            try (RecordCursorFactory factory = select("tab_record_first")) {
                Assert.assertTrue(factory instanceof QueryProgress);
                RecordCursor recordCursor = null;
                PageFrameCursor pageFrameCursor = null;
                try {
                    recordCursor = factory.getCursor(sqlExecutionContext);
                    Assert.assertSame(recordCursor, factory.getCursor(sqlExecutionContext));
                    Assert.assertNotNull(registry.getEntry(firstQueryId.get()));
                    busyReadersBeforeSecondOpen = engine.getBusyReaderCount();
                    try {
                        pageFrameCursor = factory.getPageFrameCursor(
                                sqlExecutionContext,
                                PartitionFrameCursorFactory.ORDER_ASC
                        );
                    } catch (CairoException expected) {
                        isRejected = true;
                    }
                    busyReadersAfterSecondOpen = engine.getBusyReaderCount();
                } finally {
                    pageFrameCursor = Misc.free(pageFrameCursor);
                    recordCursor = Misc.free(recordCursor);
                    isFirstQueryUnregistered = registry.getEntry(firstQueryId.get()) == null;
                    unregisterIfPresent(registry, firstQueryId.get());
                    unregisterIfPresent(registry, lastQueryId.get());
                }
            } finally {
                registry.setListener(null);
            }

            Assert.assertTrue("page-frame open must be rejected while record cursor is open", isRejected);
            Assert.assertEquals(1, registrationCount.get());
            Assert.assertEquals(busyReadersBeforeSecondOpen, busyReadersAfterSecondOpen);
            Assert.assertTrue("record query must unregister on close", isFirstQueryUnregistered);
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }));
    }

    @Test
    public void testRecordOpenRejectedWhilePageFrameCursorIsOpen() throws Exception {
        // PageFrameCursor mutual-exclusion checks apply only to legacy QueryProgress factories.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_page_frame_first AS (SELECT x FROM long_sequence(1))");
            final QueryRegistry registry = engine.getQueryRegistry();
            final AtomicInteger registrationCount = new AtomicInteger();
            final AtomicLong firstQueryId = new AtomicLong(-1);
            final AtomicLong lastQueryId = new AtomicLong(-1);
            registry.setListener((query, id, context) -> {
                if ("tab_page_frame_first".contentEquals(query)) {
                    firstQueryId.compareAndSet(-1, id);
                    lastQueryId.set(id);
                    registrationCount.incrementAndGet();
                }
            });

            boolean isRejected = false;
            boolean isFirstQueryUnregistered = false;
            int busyReadersBeforeSecondOpen = -1;
            int busyReadersAfterSecondOpen = -1;
            try (RecordCursorFactory factory = select("tab_page_frame_first")) {
                Assert.assertTrue(factory instanceof QueryProgress);
                RecordCursor recordCursor = null;
                PageFrameCursor pageFrameCursor = null;
                try {
                    pageFrameCursor = factory.getPageFrameCursor(
                            sqlExecutionContext,
                            PartitionFrameCursorFactory.ORDER_ASC
                    );
                    Assert.assertSame(
                            pageFrameCursor,
                            factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)
                    );
                    Assert.assertNotNull(registry.getEntry(firstQueryId.get()));
                    busyReadersBeforeSecondOpen = engine.getBusyReaderCount();
                    try {
                        recordCursor = factory.getCursor(sqlExecutionContext);
                    } catch (CairoException expected) {
                        isRejected = true;
                    }
                    busyReadersAfterSecondOpen = engine.getBusyReaderCount();
                } finally {
                    recordCursor = Misc.free(recordCursor);
                    pageFrameCursor = Misc.free(pageFrameCursor);
                    isFirstQueryUnregistered = registry.getEntry(firstQueryId.get()) == null;
                    unregisterIfPresent(registry, firstQueryId.get());
                    unregisterIfPresent(registry, lastQueryId.get());
                }
            } finally {
                registry.setListener(null);
            }

            Assert.assertTrue("record open must be rejected while page-frame cursor is open", isRejected);
            Assert.assertEquals(1, registrationCount.get());
            Assert.assertEquals(busyReadersBeforeSecondOpen, busyReadersAfterSecondOpen);
            Assert.assertTrue("page-frame query must unregister on close", isFirstQueryUnregistered);
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }));
    }

    @Test
    public void testResourceGroupCpuWaitSurvivesCursorCloseAndPersistence() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "SELECT 42 AS answer";
            try (
                    LeaseCairoEngine ownerEngine = new LeaseCairoEngine(new DefaultTestCairoConfiguration(
                            temp.newFolder("cpu-wait-trace").getAbsolutePath()
                    ) {
                        @Override
                        public boolean isQueryTracingEnabled() {
                            return true;
                        }
                    });
                    SqlExecutionContextImpl ownerContext = new SqlExecutionContextImpl(ownerEngine, 1).with(AllowAllSecurityContext.INSTANCE);
                    RecordCursorFactory factory = ownerEngine.select(query, ownerContext);
                    QueryTracingJob job = new QueryTracingJob(ownerEngine)
            ) {
                Assert.assertTrue(factory instanceof QueryProgress);
                final QueryRegistry registry = ownerEngine.getQueryRegistry();
                final ConcurrentQueue<QueryTrace> queue = ownerEngine.getMessageBus().getQueryTraceQueue();
                drain(queue);
                for (long cpuWaitNanos : new long[]{12_345, 67_890}) {
                    final long ownerId = registry.registerOwner(query, ownerContext);
                    final TrackingExecutionLease lease = ownerEngine.lease;
                    try {
                        lease.cpuWaitNanos = 1001;
                        try (RecordCursor cursor = factory.getCursor(ownerContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(42, cursor.getRecord().getInt(0));
                            Assert.assertFalse(cursor.hasNext());
                            // The trace must sample the total at close, not at cursor open.
                            lease.cpuWaitNanos = cpuWaitNanos;
                        }
                        Assert.assertNotNull(registry.getEntry(ownerId));
                        Assert.assertEquals(0, lease.closeCount);
                    } finally {
                        registry.unregister(ownerId, ownerContext);
                    }
                    Assert.assertNull(registry.getEntry(ownerId));
                    Assert.assertEquals(1, lease.closeCount);
                    Assert.assertEquals(Numbers.LONG_NULL, registry.getResourceGroupCpuWaitNanos(ownerId));

                    final QueryTrace trace = new QueryTrace();
                    Assert.assertTrue(queue.tryDequeue(trace));
                    Assert.assertEquals(query, trace.queryText);
                    Assert.assertEquals(cpuWaitNanos, trace.resourceGroupCpuWaitNanos);
                    Assert.assertFalse(queue.tryDequeue(new QueryTrace()));
                    // Return the production-generated trace unchanged for synchronous persistence.
                    queue.enqueue(trace);
                    job.run();
                }
                assertQuery("""
                        SELECT resource_group_cpu_wait_micros
                        FROM _query_trace
                        WHERE query_text = 'SELECT 42 AS answer'
                        ORDER BY resource_group_cpu_wait_micros
                        """)
                        .withEngine(ownerEngine)
                        .withContext(ownerContext)
                        .noLeakCheck()
                        .returns("""
                                resource_group_cpu_wait_micros
                                12
                                67
                                """);
            }
        });
    }

    @Test
    public void testSuspendIsIdempotent() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_idem AS (SELECT x FROM long_sequence(1))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            drain(queue);
            currentMicros = 1_000;
            try (
                    RecordCursorFactory factory = select("tab_idem");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                cursor.resumeTimer(); // resume with no suspend: no-op
                currentMicros = 1_100;
                cursor.suspendTimer();
                currentMicros = 1_200;
                cursor.suspendTimer(); // second suspend: no-op, interval keeps running
                currentMicros = 1_400;
                cursor.resumeTimer();  // wait = 1400 - 1100 = 300us
                cursor.resumeTimer();  // second resume: no-op
                while (cursor.hasNext()) {
                }
                currentMicros = 2_000;
            }
            final QueryTrace trace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(trace));
            Assert.assertEquals(300_000L, trace.clientWaitNanos);
        });
    }

    @Test
    public void testTerminalSuspensionIsCountedOnClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_term AS (SELECT x FROM long_sequence(2))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            drain(queue);
            currentMicros = 1_000;
            try (
                    RecordCursorFactory factory = select("tab_term");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                currentMicros = 1_500;
                cursor.suspendTimer();
                currentMicros = 2_000;
                // close while suspended: implicit resume must count 500us
            }
            final QueryTrace trace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(trace));
            Assert.assertEquals(500_000L, trace.clientWaitNanos);
            Assert.assertEquals(1_000_000L, trace.executionNanos);
        });
    }

    @Test
    public void testWaitAndFirstRowAccounting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x FROM long_sequence(3))");
            final ConcurrentQueue<QueryTrace> queue = engine.getMessageBus().getQueryTraceQueue();
            drain(queue);
            currentMicros = 1_000;
            try (
                    RecordCursorFactory factory = select("tab");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                currentMicros = 1_500;
                Assert.assertTrue(cursor.hasNext()); // first row at 1500 -> ttfr 500us
                currentMicros = 1_600;
                cursor.suspendTimer();
                currentMicros = 1_900;
                cursor.resumeTimer();                // wait 300us
                while (cursor.hasNext()) {
                }
                currentMicros = 2_000;
            }                                        // wall = 1000us
            final QueryTrace trace = new QueryTrace();
            Assert.assertTrue(queue.tryDequeue(trace));
            Assert.assertEquals(1_000_000L, trace.executionNanos);
            Assert.assertEquals(300_000L, trace.clientWaitNanos);
            Assert.assertEquals(500_000L, trace.firstRowNanos);
        });
    }

    private static void drain(ConcurrentQueue<QueryTrace> queue) {
        final QueryTrace trace = new QueryTrace();
        while (queue.tryDequeue(trace)) {
        }
    }

    private void unregisterIfPresent(QueryRegistry registry, long queryId) {
        if (queryId >= 0 && registry.getEntry(queryId) != null) {
            registry.unregister(queryId, sqlExecutionContext);
        }
    }

    private static final class LeaseCairoEngine extends CairoEngine {
        private TrackingExecutionLease lease;

        private LeaseCairoEngine(CairoConfiguration configuration) {
            super(configuration);
        }

        @Override
        public SqlExecutionLease onSqlExecutionRegistered(
                long queryId,
                SqlExecutionContext executionContext,
                FiberCancellationSignal cancellationSignal,
                long cancellationGeneration
        ) {
            lease = new TrackingExecutionLease();
            return lease;
        }
    }

    private static final class TrackingExecutionLease implements SqlExecutionLease {
        private int closeCount;
        private long cpuWaitNanos;

        @Override
        public void close() {
            closeCount++;
            cpuWaitNanos = 0;
        }

        @Override
        public long getResourceGroupCpuWaitNanos() {
            return cpuWaitNanos;
        }

        @Override
        public void mount() {
        }

        @Override
        public void unmount() {
        }
    }
}
