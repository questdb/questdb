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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.table.AbstractPageFrameRecordCursor;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursorImpl;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.TimeFrameCursorImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.fuzz.FailureFileFacade;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.IdentityHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TimeFrameCursorTest extends AbstractCairoTest {

    /**
     * {@code addNativePartitionFrames} pre-computes, per partition, how many page frames a forward scan
     * will produce, WITHOUT opening the partition - column-top splits only, no piece awareness. A
     * COMPOSITE partition's real frame cursor ({@code FwdTableReaderPageFrameCursor#computeNativeFrame})
     * additionally cuts a frame at every piece boundary, since a piece's physical rows are not in
     * timestamp order relative to its siblings. The backfill below leaves the ACTIVE partition composite
     * with 2 pieces, so the real scan below produces one MORE frame than the pre-computation predicts -
     * {@code ensurePartitionOpened} used to assert on that mismatch instead of the two counts agreeing.
     */
    @Test
    public void testCompositePartitionFrameCount() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, 4);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x SELECT x::INT, timestamp_sequence('2020-02-01', 15*1000000L) ts" +
                    " FROM long_sequence(400)");
            drainWalQueue();
            // Lands inside the same, still-active day - forces a merge-append there, leaving it composite.
            execute("INSERT INTO x SELECT x::INT + 70000, timestamp_sequence('2020-02-01T00:20:07', 1000000L) ts" +
                    " FROM long_sequence(3)");
            drainWalQueue();

            final TableToken xt = engine.verifyTableName("x");
            final PartitionGeometry geometry;
            try (TableReader reader = engine.getReader(xt)) {
                geometry = reader.getGeometry();
                Assert.assertTrue("2020-02-01 should be composite with more than one piece",
                        geometry.getPieceCount(0) > 1);
            }

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScan(cursor, 403);
                }
                testWithConcurrentCursor(factory, cursor -> assertForwardScan(cursor, 403));
            }
        });
    }

    @Test
    public void testAlreadyOpenPartitionFastPath() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions.
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            // Force-open partition 0 via a regular query so that the table reader
            // has it open before we create the time frame cursor. This exercises
            // the addOpenPartitionFrames() fast path for already-open partitions.
            assertQuery("SELECT count() FROM x WHERE t < '1970-01-02'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n24\n");

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                // Collect expected data via the SQL engine.
                TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
                RecordMetadata metadata = factory.getMetadata();

                // TimeFrameCursorImpl: partition 0 is already open, partitions 1-2 are lazy.
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScanWithColumnData(cursor, metadata);
                }
                // ConcurrentTimeFrameCursorImpl: same scenario.
                testWithConcurrentCursor(factory, cursor -> assertForwardScanWithColumnData(cursor, metadata));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testFrameDirectoryChargesTrackerAndReopens() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x id, x::INT i, x::DOUBLE d, x::TIMESTAMP ts FROM long_sequence(32768)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            sqlExecutionContext.changePageFrameSizes(8, 8);
            try (RecordCursorFactory factory = select("t"); LimitedMemoryTracker tracker = new LimitedMemoryTracker(0)) {
                final RecordCursorFactory base = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                final int frameCount = 4096;
                final long directoryBytes = (Integer.BYTES + 3L * Long.BYTES + 4L * Long.BYTES * base.getMetadata().getColumnCount()) * frameCount;
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    for (long limit : new long[]{0, directoryBytes - 1, 512, 0}) {
                        tracker.setLimit(limit);
                        if (limit == 0) {
                            try (TimeFrameCursor cursor = base.getTimeFrameCursor(sqlExecutionContext)) {
                                int frames = 0;
                                while (cursor.next()) {
                                    frames++;
                                }
                                Assert.assertEquals(frameCount, frames);
                                Assert.assertTrue("directory bytes charged: " + tracker.getUsed(), tracker.getUsed() >= directoryBytes);
                            }
                        } else {
                            CairoException error = Assert.assertThrows(CairoException.class, () -> {
                                try (TimeFrameCursor cursor = base.getTimeFrameCursor(sqlExecutionContext)) {
                                    cursor.next();
                                }
                            });
                            Assert.assertTrue(error.isOutOfMemory());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                } finally {
                    sqlExecutionContext.setMemoryTracker(null);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testBuildFrameCacheDoesNotOpenPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions (days 1970-01-01, 1970-01-02, 1970-01-03).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                TableReader reader = pageFrameCursor.getTableReader();
                RecordMetadata metadata = baseFactory.getMetadata();

                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );

                    Assert.assertEquals(0, reader.getOpenPartitionCount());

                    // Iterating next() builds the frame cache but must not open partitions.
                    int frameCount = 0;
                    while (cursor.next()) {
                        frameCount++;
                        Assert.assertEquals(0, reader.getOpenPartitionCount());
                    }
                    Assert.assertTrue(frameCount > 0);

                    // Opening frames must open partitions lazily.
                    cursor.toTop();
                    Assert.assertTrue(cursor.next());
                    cursor.open();
                    Assert.assertTrue(reader.getOpenPartitionCount() > 0);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testConcurrentFrameDirectoryChargesTrackerAndReopens() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, x::INT i, x::DOUBLE d, x::TIMESTAMP ts FROM long_sequence(32768)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(8, 8);
            try (RecordCursorFactory factory = select("t"); LimitedMemoryTracker tracker = new LimitedMemoryTracker(0)) {
                final RecordCursorFactory base = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                final RecordMetadata metadata = base.getMetadata();
                final int frameCount = 4096;
                final long directoryBytes = frameCount * (Integer.BYTES + Long.BYTES + 4L * Long.BYTES * metadata.getColumnCount());
                final ConcurrentTimeFrameState shared = new ConcurrentTimeFrameState();
                for (long limit : new long[]{0, directoryBytes - 1, 0}) {
                    tracker.setLimit(limit);
                    try (TablePageFrameCursor cursor = (TablePageFrameCursor) base.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                        try (shared) {
                            if (limit == 0) {
                                shared.of(cursor, metadata, cursor.getColumnMapping(), 8, 8, 1, tracker);
                                Assert.assertEquals(frameCount, shared.getFrameCount());
                                Assert.assertTrue("directory bytes charged: " + tracker.getUsed(), tracker.getUsed() >= directoryBytes);
                            } else {
                                CairoException error = Assert.assertThrows(CairoException.class, () ->
                                        shared.of(cursor, metadata, cursor.getColumnMapping(), 8, 8, 1, tracker));
                                Assert.assertTrue(error.isOutOfMemory());
                            }
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testConcurrentStatePartitionOpeningFromMultipleThreads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(120)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                ConcurrentTimeFrameState sharedState = new ConcurrentTimeFrameState();
                try {
                    TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                            sqlExecutionContext,
                            PartitionFrameCursorFactory.ORDER_ASC
                    );
                    RecordMetadata metadata = baseFactory.getMetadata();
                    sharedState.of(
                            pageFrameCursor,
                            metadata,
                            pageFrameCursor.getColumnMapping(),
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            sqlExecutionContext.getSharedQueryWorkerCount(),
                            sqlExecutionContext.getMemoryTracker()
                    );

                    int partitionCount = sharedState.getPartitionCount();
                    Assert.assertTrue(partitionCount >= 5);

                    // Open all partitions concurrently from multiple threads.
                    // Even threads iterate forward, odd threads iterate backward
                    // to maximize contention on the same partitions.
                    int threadCount = 4;
                    CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    AtomicInteger errors = new AtomicInteger(0);
                    Thread[] threads = new Thread[threadCount];
                    for (int i = 0; i < threadCount; i++) {
                        final boolean isForward = (i % 2) == 0;
                        threads[i] = new Thread(() -> {
                            try {
                                barrier.await();
                                if (isForward) {
                                    for (int p = 0; p < partitionCount; p++) {
                                        sharedState.ensurePartitionOpened(p);
                                    }
                                } else {
                                    for (int p = partitionCount - 1; p >= 0; p--) {
                                        sharedState.ensurePartitionOpened(p);
                                    }
                                }
                            } catch (Throwable e) {
                                errors.incrementAndGet();
                            }
                        });
                        threads[i].start();
                    }
                    for (Thread thread : threads) {
                        thread.join();
                    }
                    Assert.assertEquals(0, errors.get());

                    // Verify cursor reads all data correctly after concurrent opening,
                    // including column values (not just row count).
                    TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
                    ConcurrentTimeFrameCursor cursor = baseFactory.newTimeFrameCursor();
                    Assert.assertNotNull(cursor);
                    try {
                        cursor.of(sharedState, pageFrameCursor, metadata.getTimestampIndex());
                        assertForwardScanWithColumnData(cursor, metadata);
                    } finally {
                        Misc.free(cursor);
                    }
                } finally {
                    Misc.free(sharedState);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testConcurrentFrameOpenRegistersWaitAndResumes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x id, timestamp_sequence(0, 86400000000L) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            engine.releaseInactive();
            try (RecordCursorFactory factory = select("x")) {
                final RecordCursorFactory base = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                final RecordMetadata metadata = base.getMetadata();
                try (TablePageFrameCursor pages = (TablePageFrameCursor) base.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    for (boolean completeBeforeArm : new boolean[]{false, true}) {
                        final int partition = completeBeforeArm ? 2 : 1;
                        final AtomicReference<Thread> openingThread = new AtomicReference<>();
                        final CountDownLatch opening = new CountDownLatch(1);
                        final CountDownLatch release = new CountDownLatch(1);
                        final TablePageFrameCursor delayed = (TablePageFrameCursor) Proxy.newProxyInstance(
                                TablePageFrameCursor.class.getClassLoader(), new Class<?>[]{TablePageFrameCursor.class}, (proxy, method, args) -> {
                                    if (Thread.currentThread() == openingThread.get() && method.getName().equals("toPartition")) {
                                        opening.countDown();
                                        Assert.assertTrue(release.await(10, TimeUnit.SECONDS));
                                    }
                                    try {
                                        return method.invoke(pages, args);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
                        try (ConcurrentTimeFrameState state = new ConcurrentTimeFrameState();
                             ConcurrentTimeFrameCursor cursor = new ConcurrentTimeFrameCursorImpl(configuration, metadata)) {
                            state.of(delayed, metadata, pages.getColumnMapping(), 8, 8, 1, null);
                            state.setWaitContext(sqlExecutionContext);
                            cursor.of(state, pages, metadata.getTimestampIndex());
                            cursor.jumpTo(partition);
                            final FutureTask<Void> owner = new FutureTask<>(() -> {
                                try {
                                    openingThread.set(Thread.currentThread());
                                    state.ensurePartitionOpened(partition);
                                    return null;
                                } finally {
                                    io.questdb.std.str.Path.clearThreadLocals();
                                }
                            });
                            final Thread thread = new Thread(owner);
                            thread.start();
                            final AtomicReference<TaskWait> pending = new AtomicReference<>();
                            final TaskWait.Sink previous = TaskWait.enter(pending::set);
                            try {
                                Assert.assertTrue(opening.await(10, TimeUnit.SECONDS));
                                Assert.assertEquals(TimeFrameCursor.FRAME_PENDING, cursor.tryOpen());
                                Assert.assertNotNull(pending.get());
                                if (completeBeforeArm) {
                                    release.countDown();
                                    owner.get(10, TimeUnit.SECONDS);
                                }
                                final CountDownLatch ready = new CountDownLatch(1);
                                pending.get().arm(ready::countDown);
                                release.countDown();
                                Assert.assertTrue(ready.await(10, TimeUnit.SECONDS));
                                owner.get(10, TimeUnit.SECONDS);
                                Assert.assertEquals(1, cursor.tryOpen());
                                cursor.recordAt(cursor.getRecord(), partition, 0);
                                Assert.assertEquals(partition + 1L, cursor.getRecord().getLong(0));
                            } finally {
                                TaskWait.enter(previous);
                                Misc.free(pending.get());
                                release.countDown();
                                thread.join();
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConcurrentStateRetryAfterFailedPartitionOpen() throws Exception {
        FailureFileFacade failureFf = new FailureFileFacade(TestFilesFacadeImpl.INSTANCE);
        assertMemoryLeak(failureFf, () -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(49)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress
                        ? factory.getBaseFactory() : factory;
                ConcurrentTimeFrameState sharedState = new ConcurrentTimeFrameState();
                ConcurrentTimeFrameCursor cursor = baseFactory.newTimeFrameCursor();
                Assert.assertNotNull(cursor);
                try {
                    TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                            sqlExecutionContext,
                            PartitionFrameCursorFactory.ORDER_ASC
                    );
                    RecordMetadata metadata = baseFactory.getMetadata();
                    sharedState.of(
                            pageFrameCursor,
                            metadata,
                            pageFrameCursor.getColumnMapping(),
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            sqlExecutionContext.getSharedQueryWorkerCount(),
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.of(sharedState, pageFrameCursor, metadata.getTimestampIndex());

                    // Verify pre-computed frame count is positive.
                    Assert.assertTrue(sharedState.getFrameCount() > 0);

                    // Partition 0: open successfully.
                    sharedState.ensurePartitionOpened(0);

                    // Partition 1: arm failure so the next file op fails.
                    failureFf.setToFailAfter(1);
                    try {
                        sharedState.ensurePartitionOpened(1);
                        Assert.fail("Expected CairoException");
                    } catch (CairoException expected) {
                        // Partition open failed as expected.
                    }

                    // Partition 1: retry should succeed.
                    sharedState.ensurePartitionOpened(1);

                    // Verify cursor navigates and opens all partitions correctly.
                    Assert.assertTrue(cursor.next());
                    Assert.assertTrue(cursor.open() > 0);
                    Assert.assertTrue(cursor.next());
                    Assert.assertTrue(cursor.open() > 0);
                    Assert.assertTrue(cursor.next());
                    Assert.assertTrue(cursor.open() > 0);
                    Assert.assertFalse(cursor.next());
                } finally {
                    Misc.free(cursor);
                    Misc.free(sharedState);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testConcurrentStateWithIntervalFilter() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions (days 1970-01-01, 1970-01-02, 1970-01-03).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            // Timestamp filter narrows to 2 partitions (48 rows).
            // This triggers the eager fallback in ConcurrentTimeFrameState.of().
            try (RecordCursorFactory factory = select("x WHERE t < '1970-01-03'")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                ConcurrentTimeFrameState sharedState = new ConcurrentTimeFrameState();
                ConcurrentTimeFrameCursor cursor = baseFactory.newTimeFrameCursor();
                Assert.assertNotNull(cursor);
                try {
                    TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                            sqlExecutionContext,
                            PartitionFrameCursorFactory.ORDER_ASC
                    );
                    Assert.assertTrue("expected interval filter", pageFrameCursor.hasIntervalFilter());

                    RecordMetadata metadata = baseFactory.getMetadata();
                    sharedState.of(
                            pageFrameCursor,
                            metadata,
                            pageFrameCursor.getColumnMapping(),
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            sqlExecutionContext.getSharedQueryWorkerCount(),
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.of(sharedState, pageFrameCursor, metadata.getTimestampIndex());

                    Assert.assertTrue(sharedState.getFrameCount() > 0);
                    TestUtils.printSql(engine, sqlExecutionContext, "x WHERE t < '1970-01-03'", sink);
                    assertForwardScanWithColumnData(cursor, metadata);
                } finally {
                    Misc.free(cursor);
                    Misc.free(sharedState);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testCursorRetryAfterFailedPartitionOpen() throws Exception {
        FailureFileFacade failureFf = new FailureFileFacade(TestFilesFacadeImpl.INSTANCE);
        assertMemoryLeak(failureFf, () -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(49)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    TimeFrame frame = cursor.getTimeFrame();

                    // Navigate to first frame and open it successfully.
                    Assert.assertTrue(cursor.next());
                    cursor.open();
                    Assert.assertTrue(frame.getRowHi() - frame.getRowLo() > 0);

                    // Navigate to second frame — arm failure so the next file op fails.
                    Assert.assertTrue(cursor.next());
                    failureFf.setToFailAfter(1);
                    try {
                        cursor.open();
                        Assert.fail("Expected CairoException");
                    } catch (CairoException expected) {
                        // Partition open failed as expected.
                    }

                    // Retry should succeed.
                    cursor.open();
                    Assert.assertTrue(frame.getRowHi() - frame.getRowLo() > 0);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testDroppedPartitionSkippedInLazyPath() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions (days 1970-01-01, 1970-01-02, 1970-01-03).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            // Drop the middle partition, leaving an empty gap.
            execute("ALTER TABLE x DROP PARTITION LIST '1970-01-02'");

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                // Test TimeFrameCursorImpl
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScan(cursor, 48);
                }
                // Test ConcurrentTimeFrameCursorImpl
                testWithConcurrentCursor(factory, cursor -> assertForwardScan(cursor, 48));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testEagerFallbackWithIntervalFilter() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions (days 1970-01-01, 1970-01-02, 1970-01-03).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            // Timestamp filter narrows to 2 partitions (48 rows).
            // This triggers the buildFrameCacheEagerly() fallback in TimeFrameCursorImpl.
            try (RecordCursorFactory factory = select("x WHERE t < '1970-01-03'")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScan(cursor, 48);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        testBothCursors(
                "CREATE TABLE x (" +
                        " i INT," +
                        " t TIMESTAMP" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    Assert.assertFalse(cursor.next());
                    Assert.assertFalse(cursor.prev());
                }
        );
    }

    @Test
    public void testJumpToLazyPartition() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                        " FROM long_sequence(72)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    TimeFrame frame = cursor.getTimeFrame();
                    Record record = cursor.getRecord();
                    int tsIndex = cursor.getTimestampIndex();

                    // Jump directly to the last frame without opening any prior frames.
                    cursor.jumpTo(2);
                    Assert.assertEquals(2, frame.getFrameIndex());

                    // Open the frame — triggers lazy partition open.
                    long rowCount = cursor.open();
                    Assert.assertTrue(rowCount > 0);

                    // Verify data is readable.
                    cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), 0));
                    long ts = record.getTimestamp(tsIndex);
                    Assert.assertTrue(ts >= 2 * Micros.DAY_MICROS);

                    // Navigate backward from the jumped position.
                    Assert.assertTrue(cursor.prev());
                    Assert.assertEquals(1, frame.getFrameIndex());
                    cursor.open();
                    cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), 0));
                    ts = record.getTimestamp(tsIndex);
                    Assert.assertTrue(ts >= Micros.DAY_MICROS);
                    Assert.assertTrue(ts < 2 * Micros.DAY_MICROS);
                }
        );
    }

    @Test
    public void testJumpToOutOfBounds() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                        " FROM long_sequence(72)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    try {
                        cursor.jumpTo(-1);
                        Assert.fail("Expected CairoException for negative index");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "frame index out of bounds");
                    }
                    try {
                        cursor.jumpTo(3);
                        Assert.fail("Expected CairoException for index >= frameCount");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "frame index out of bounds");
                    }
                }
        );
    }

    @Test
    public void testLazyOpenWithColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            // 12 rows in partition 0 (hours 0-11).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(12)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            // Add column after initial data — creates column tops.
            execute("ALTER TABLE x ADD COLUMN b INT");
            // 36 more rows: 12 append to partition 0 (column b top = 12),
            // 24 go to partition 1 (column b top = 0).
            execute("INSERT INTO x" +
                    " SELECT rnd_int(), timestamp_sequence(12 * 60 * 60 * 1_000_000L, 60 * 60 * 1_000_000L), rnd_int()" +
                    " FROM long_sequence(36)");

            // Verify column data including NULLs in column top region.
            TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                RecordMetadata metadata = factory.getMetadata();
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScanWithColumnData(cursor, metadata);
                }
                testWithConcurrentCursor(factory, cursor -> assertForwardScanWithColumnData(cursor, metadata));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testLazyOpenWithMultipleColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            // 6 rows in partition 0 (hours 0-5).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(6)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            // Add column b after 6 rows — creates column top at row 6.
            execute("ALTER TABLE x ADD COLUMN b INT");
            // 6 more rows (hours 6-11) — column b has data, column c doesn't exist yet.
            execute("INSERT INTO x" +
                    " SELECT rnd_int(), timestamp_sequence(6 * 60 * 60 * 1_000_000L, 60 * 60 * 1_000_000L), rnd_int()" +
                    " FROM long_sequence(6)");
            // Add column c after 12 rows — creates second column top at row 12.
            execute("ALTER TABLE x ADD COLUMN c INT");
            // 36 more rows: 12 append to partition 0 (b top = 6, c top = 12),
            // 24 go to partition 1 (b top = 0, c top = 0).
            execute("INSERT INTO x" +
                    " SELECT rnd_int(), timestamp_sequence(12 * 60 * 60 * 1_000_000L, 60 * 60 * 1_000_000L), rnd_int(), rnd_int()" +
                    " FROM long_sequence(36)");

            // Verify column data: partition 0 should have 3 frame splits
            // (rows 0-5 with b=NULL,c=NULL; 6-11 with c=NULL; 12-23 with all columns).
            TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                RecordMetadata metadata = factory.getMetadata();
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScanWithColumnData(cursor, metadata);
                }
                testWithConcurrentCursor(factory, cursor -> assertForwardScanWithColumnData(cursor, metadata));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testLazyOpenWithVarSizeColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            // 12 rows in partition 0 (hours 0-11).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(12)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            // Add VARCHAR column after initial data — creates column tops with aux pages.
            execute("ALTER TABLE x ADD COLUMN s VARCHAR");
            // 36 more rows: 12 append to partition 0 (column s top = 12),
            // 24 go to partition 1 (column s top = 0).
            execute("INSERT INTO x" +
                    " SELECT rnd_int(), timestamp_sequence(12 * 60 * 60 * 1_000_000L, 60 * 60 * 1_000_000L), rnd_varchar(5, 10, 0)" +
                    " FROM long_sequence(36)");

            // Verify column data including NULLs in column top region.
            TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                RecordMetadata metadata = factory.getMetadata();
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScanWithColumnData(cursor, metadata);
                }
                testWithConcurrentCursor(factory, cursor -> assertForwardScanWithColumnData(cursor, metadata));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testNavigateBackward() throws Exception {
        final int nRowsBase = 500;
        final int N = 10;
        for (int i = 0; i < N; i++) {
            final int nRows = nRowsBase * (i + 1);
            testBothCursors(
                    "CREATE TABLE x AS (SELECT" +
                            " rnd_int() a," +
                            " rnd_str() b," +
                            " timestamp_sequence(100000000, 100000000) t" +
                            " FROM long_sequence(" + nRows + ")" +
                            ") TIMESTAMP (t) PARTITION BY DAY",
                    cursor -> {
                        TestUtils.printSql(engine, sqlExecutionContext, "x order by t desc", sink);
                        final StringSink actualSink = new StringSink();
                        actualSink.put("a\tb\tt\n");

                        Record record = cursor.getRecord();
                        TimeFrame frame = cursor.getTimeFrame();
                        while (cursor.next()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                        }
                        // backward scan
                        while (cursor.prev()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                            cursor.open();
                            for (long row = frame.getRowHi() - 1; row >= frame.getRowLo(); row--) {
                                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                                actualSink.put(record.getInt(0));
                                actualSink.put('\t');
                                actualSink.put(record.getStrA(1));
                                actualSink.put('\t');
                                MicrosFormatUtils.appendDateTimeUSec(actualSink, record.getTimestamp(2));
                                actualSink.put('\n');
                            }
                        }
                        TestUtils.assertEquals(sink, actualSink);
                    }
            );
        }
    }

    @Test
    public void testNavigateBothDirections() throws Exception {
        final int nRowsBase = 500;
        final int N = 10;
        for (int i = 0; i < N; i++) {
            final int nRows = nRowsBase * (i + 1);
            testBothCursors(
                    "CREATE TABLE x AS (SELECT" +
                            " rnd_int() a," +
                            " rnd_str() b," +
                            " timestamp_sequence(100000000, 100000000) t" +
                            " FROM long_sequence(" + nRows + ")" +
                            ") TIMESTAMP (t) PARTITION BY DAY",
                    cursor -> {
                        TestUtils.printSql(engine, sqlExecutionContext, "x union all (x order by t desc)", sink);
                        final StringSink actualSink = new StringSink();
                        actualSink.put("a\tb\tt\n");

                        Record record = cursor.getRecord();
                        TimeFrame frame = cursor.getTimeFrame();
                        // forward scan
                        while (cursor.next()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                            cursor.open();
                            for (long row = frame.getRowLo(); row < frame.getRowHi(); row++) {
                                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                                actualSink.put(record.getInt(0));
                                actualSink.put('\t');
                                actualSink.put(record.getStrA(1));
                                actualSink.put('\t');
                                MicrosFormatUtils.appendDateTimeUSec(actualSink, record.getTimestamp(2));
                                actualSink.put('\n');
                            }
                        }
                        // backward scan
                        while (cursor.prev()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                            cursor.open();
                            for (long row = frame.getRowHi() - 1; row >= frame.getRowLo(); row--) {
                                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                                actualSink.put(record.getInt(0));
                                actualSink.put('\t');
                                actualSink.put(record.getStrA(1));
                                actualSink.put('\t');
                                MicrosFormatUtils.appendDateTimeUSec(actualSink, record.getTimestamp(2));
                                actualSink.put('\n');
                            }
                        }
                        TestUtils.assertEquals(sink, actualSink);
                    }
            );
        }
    }

    @Test
    public void testNavigateForward() throws Exception {
        final int nRowsBase = 500;
        final int N = 10;
        for (int i = 0; i < N; i++) {
            final int nRows = nRowsBase * (i + 1);
            testBothCursors(
                    "CREATE TABLE x AS (SELECT" +
                            " rnd_int() a," +
                            " rnd_str() b," +
                            " timestamp_sequence(100000000, 100000000) t" +
                            " FROM long_sequence(" + nRows + ")" +
                            ") TIMESTAMP (t) PARTITION BY DAY",
                    cursor -> {
                        TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
                        final StringSink actualSink = new StringSink();
                        actualSink.put("a\tb\tt\n");

                        Record record = cursor.getRecord();
                        TimeFrame frame = cursor.getTimeFrame();
                        // forward scan
                        while (cursor.next()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                            cursor.open();
                            for (long row = frame.getRowLo(); row < frame.getRowHi(); row++) {
                                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                                actualSink.put(record.getInt(0));
                                actualSink.put('\t');
                                actualSink.put(record.getStrA(1));
                                actualSink.put('\t');
                                MicrosFormatUtils.appendDateTimeUSec(actualSink, record.getTimestamp(2));
                                actualSink.put('\n');
                            }
                        }
                        TestUtils.assertEquals(sink, actualSink);
                    }
            );
        }
    }

    @Test
    public void testNavigateForwardNoPartitionBy() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_long() a," +
                        " rnd_boolean() b," +
                        " timestamp_sequence(0, 100000000) t" +
                        " FROM long_sequence(1000)" +
                        ") TIMESTAMP (t)",
                cursor -> {
                    TestUtils.printSql(engine, sqlExecutionContext, "x", sink);
                    final StringSink actualSink = new StringSink();
                    actualSink.put("a\tb\tt\n");

                    Record record = cursor.getRecord();
                    TimeFrame frame = cursor.getTimeFrame();
                    // forward scan
                    while (cursor.next()) {
                        Assert.assertEquals(-1, frame.getRowLo());
                        Assert.assertEquals(-1, frame.getRowHi());
                        cursor.open();
                        for (long row = frame.getRowLo(); row < frame.getRowHi(); row++) {
                            cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                            actualSink.put(record.getLong(0));
                            actualSink.put('\t');
                            actualSink.put(record.getBool(1));
                            actualSink.put('\t');
                            MicrosFormatUtils.appendDateTimeUSec(actualSink, record.getTimestamp(2));
                            actualSink.put('\n');
                        }
                    }
                    TestUtils.assertEquals(sink, actualSink);
                }
        );
    }

    @Test
    public void testNotSupportedForNonPartitionedTable() throws Exception {
        record TestCase(String table, String ddl, String query) {
        }

        final TestCase[] testCases = new TestCase[]{
                new TestCase(
                        "non_partitioned_t",
                        "create table non_partitioned_t as (select x from long_sequence(10))",
                        "non_partitioned_t"
                ),
                new TestCase(
                        "filtered_t",
                        "create table filtered_t (i int, ts timestamp) timestamp(ts) partition by day",
                        "filtered_t where i > 0"
                ),
                new TestCase(
                        "desc_ordered_t",
                        "create table desc_ordered_t (ts timestamp) timestamp(ts) partition by day",
                        "desc_ordered_t order by ts desc"
                )
        };

        for (TestCase tc : testCases) {
            assertMemoryLeak(() -> {
                execute(tc.ddl);
                try (RecordCursorFactory factory = select(tc.query)) {
                    Assert.assertFalse("time frame cursor shouldn't be supported for " + tc.table, factory.supportsTimeFrameCursor());
                }
            });
        }
    }

    @Test
    public void testParquetDecodeCacheMonotonicCapsCachedFrameCount() throws Exception {
        // The table spans many parquet partitions, so the cursor sees many page frames. A
        // MONOTONIC cursor caps the decode cache at ParquetDecodeHint.MONOTONIC.maxCachedBuffers
        // (4) entries regardless of the byte budget, so a forward random-access sweep across all
        // frames must evict and leave the cache holding at most 4 frames. Asserting against
        // PageFrameMemoryPool observability turns "eviction fired" into a regression guard.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    Assert.assertEquals(ParquetDecodeHint.MONOTONIC, pool.getDecodeHint());
                    // MONOTONIC scales the configured budget down to a quarter.
                    Assert.assertEquals(configuration.getSqlParquetCacheMemorySize() >>> 2, pool.getEffectiveBudgetBytes());

                    int frameCount = countFrames(cursor);
                    Assert.assertTrue("need more than 4 frames to force eviction, got " + frameCount, frameCount > 4);

                    sweepFramesByRandomAccess(cursor, frameCount);

                    // The default budget is far larger than the decoded bytes, so only the
                    // 4-buffer count cap fires: the cache holds at most 4 frames, fewer than total.
                    int cachedFrames = pool.getCachedFrameCount();
                    Assert.assertTrue("eviction should leave at most 4 cached frames, got " + cachedFrames, cachedFrames <= 4);
                    Assert.assertTrue("cache should not be empty after the sweep", cachedFrames >= 1);
                    Assert.assertTrue(pool.getCachedBytes() > 0);
                }
            }
        });
    }

    @Test
    public void testParquetDecodeCacheRowFilteredDeclaration() throws Exception {
        // setRecordAtRows must actually row-filter the parquet decode: a declared row
        // reads its real value while an undeclared row of the same frame materializes
        // as NULL (the fill-with-nulls decode). A regression that ignores the
        // declaration (e.g. hasDecodedFrames never set on the address cache) decodes
        // the full frame and the undeclared row reads a real value instead.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xrf AS (" +
                    " SELECT x::int v, timestamp_sequence(0, 100_000_000) t" +
                    " FROM long_sequence(2_000)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            execute("ALTER TABLE xrf CONVERT PARTITION TO PARQUET WHERE t >= 0");
            try (RecordCursorFactory factory = select("xrf")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    int frameCount = countFrames(cursor);
                    Assert.assertTrue(frameCount > 2);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    Record record = cursor.getRecord();
                    final int vIndex = metadata.getColumnIndex("v");

                    pool.setRecordAtRows((target, _) -> {
                        target.ensureCapacity(1);
                        target.add(Rows.toRowID(0, 0));
                    });
                    cursor.recordAt(record, 0, 0);
                    Assert.assertEquals(1, record.getInt(vIndex));
                    cursor.recordAt(record, 0, 1);
                    Assert.assertEquals(Numbers.INT_NULL, record.getInt(vIndex));

                    // An undeclared frame decodes in full while the declaration is
                    // active; navigating there also unpins frame 0's filtered buffer.
                    cursor.recordAt(record, 1, 0);
                    Assert.assertEquals(865, record.getInt(vIndex));

                    // Clearing the declaration restores full-frame decode.
                    pool.setRecordAtRows(null);
                    cursor.recordAt(record, 0, 0);
                    Assert.assertEquals(1, record.getInt(vIndex));
                    cursor.recordAt(record, 0, 1);
                    Assert.assertEquals(2, record.getInt(vIndex));
                }
            }
        });
    }

    @Test
    public void testParquetDecodeCacheScatteredRespectsByteBudget() throws Exception {
        // A SCATTERED cursor keeps the full configured budget and the larger 256-buffer count
        // cap, so eviction is driven purely by the byte budget. With a tight 128 KiB budget and
        // a varchar-heavy table whose total decoded size across frames dwarfs it, a forward
        // random-access sweep must evict and keep the cached bytes bounded near the budget.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        final long budget = 128 * 1024;
        node1.setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, pool.getDecodeHint());
                    // SCATTERED keeps the full configured budget.
                    Assert.assertEquals(budget, pool.getEffectiveBudgetBytes());

                    int frameCount = countFrames(cursor);
                    Assert.assertTrue("need more than one frame, got " + frameCount, frameCount > 1);

                    sweepFramesByRandomAccess(cursor, frameCount);

                    // The byte budget holds only a fraction of the frames, so the sweep evicts.
                    int cachedFrames = pool.getCachedFrameCount();
                    Assert.assertTrue("cache should not be empty after the sweep", cachedFrames >= 1);
                    Assert.assertTrue("byte budget should drop the cached frame count below the total, got " + cachedFrames, cachedFrames < frameCount);
                    // Cached bytes stay bounded near the budget (a single just-decoded frame may
                    // briefly push it over, so allow generous slack rather than an exact cap).
                    long cachedBytes = pool.getCachedBytes();
                    Assert.assertTrue(cachedBytes > 0);
                    Assert.assertTrue("cached bytes should stay near the budget, got " + cachedBytes, cachedBytes <= 2 * budget);
                }
            }
        });
    }

    @Test
    public void testParquetDecodeHintPropagatesThroughWrapperStack() throws Exception {
        // setParquetDecodeHint set on the outermost cursor must reach the base page-frame pool
        // through the wrapper stack a real query builds (a virtual-column projection over a parquet
        // scan, plus QueryProgress). A dropped forward in any wrapper would silently leave the base
        // at the default MONOTONIC. Walk the live chain to the base cursor and assert its pool honors
        // the hint both ways, proving the whole stack forwards.
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("SELECT a, s, a + 1 AS b FROM x")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    AbstractPageFrameRecordCursor base = findBasePageFrameCursor(cursor);
                    Assert.assertNotNull("expected a page-frame cursor under the wrapper stack", base);
                    Assert.assertNotSame("expected at least one wrapper above the base cursor", cursor, base);

                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, base.getFrameMemoryPool().getDecodeHint());

                    cursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
                    Assert.assertEquals(ParquetDecodeHint.MONOTONIC, base.getFrameMemoryPool().getDecodeHint());
                }
            }
        });
    }

    @Test
    public void testAsOfJoinFactoryPushesMonotonicHint() throws Exception {
        // A real ASOF join over parquet must leave every base page-frame pool at MONOTONIC:
        // the slave is probed forward-only by row id (the factory pushes MONOTONIC) and the
        // master is a plain forward scan (stays at the MONOTONIC default). The end-to-end cache
        // tests are hint-blind (the hint changes only the budget, never results), so a join that
        // forgot to push would still ship green. This pins the factory's push to the base pool.
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("SELECT x1.a, x2.a AS a2 FROM x x1 ASOF JOIN x x2")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    collectFrameMemoryPools(cursor, pools);
                    Assert.assertTrue("expected the master and slave base pools under the join", pools.size() >= 2);
                    final long expectedBudget = configuration.getSqlParquetCacheMemorySize() >>> 2;
                    for (int i = 0, n = pools.size(); i < n; i++) {
                        PageFrameMemoryPool pool = pools.getQuick(i);
                        Assert.assertEquals(ParquetDecodeHint.MONOTONIC, pool.getDecodeHint());
                        Assert.assertEquals(expectedBudget, pool.getEffectiveBudgetBytes());
                    }
                }
            }
        });
    }

    @Test
    public void testHashJoinFactoryPushesScatteredHint() throws Exception {
        // A keyed inner join builds a hash map over the slave then probes it at scattered row
        // ids, so the factory pushes SCATTERED to the slave's base pool. Walk every base cursor
        // under the join and assert at least one runs at the full (SCATTERED) budget, proving the
        // join's push reaches the base; the build-side master stays at the MONOTONIC default.
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("SELECT x1.a, x2.a AS a2 FROM x x1 JOIN x x2 ON (s)")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    ObjList<PageFrameMemoryPool> pools = new ObjList<>();
                    collectFrameMemoryPools(cursor, pools);
                    Assert.assertTrue("expected the master and slave base pools under the join", pools.size() >= 2);
                    final long fullBudget = configuration.getSqlParquetCacheMemorySize();
                    boolean foundScattered = false;
                    for (int i = 0, n = pools.size(); i < n; i++) {
                        PageFrameMemoryPool pool = pools.getQuick(i);
                        if (pool.getDecodeHint() == ParquetDecodeHint.SCATTERED) {
                            Assert.assertEquals(fullBudget, pool.getEffectiveBudgetBytes());
                            foundScattered = true;
                        }
                    }
                    Assert.assertTrue("the join must push SCATTERED to the slave base pool", foundScattered);
                }
            }
        });
    }

    @Test
    public void testOrderBySortFactoryPushesScatteredHint() throws Exception {
        // A real ORDER BY on a non-timestamp column over parquet random-accesses the base out of
        // order, so the sort factory must push SCATTERED to the base page-frame pool (the full
        // configured budget). The end-to-end cache tests are hint-blind, so a sort that forgot to
        // push would still ship green at the MONOTONIC default; this pins the push to the base.
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("SELECT a, s, t FROM x ORDER BY a")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    AbstractPageFrameRecordCursor base = findBasePageFrameCursor(cursor);
                    Assert.assertNotNull("expected a page-frame cursor under the sort", base);
                    PageFrameMemoryPool pool = base.getFrameMemoryPool();
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, pool.getDecodeHint());
                    Assert.assertEquals(configuration.getSqlParquetCacheMemorySize(), pool.getEffectiveBudgetBytes());
                }
            }
        });
    }

    @Test
    public void testLightSortKeepsBaseScatteredUnderMonotonicConsumer() throws Exception {
        // A light sort random-accesses its base out of order, so of() pins the base pool to
        // SCATTERED. When the sort is itself the slave of a MONOTONIC consumer (an ASOF light
        // join pushes MONOTONIC onto its slave after getCursor()), the wrapper must NOT forward
        // that downgrade to its base: quartering the base budget would cause avoidable Parquet
        // re-decodes during the out-of-order emission. The same fix covers the top-K and
        // latest-by light wrappers, which share this push pattern.
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("SELECT a, s, t FROM x ORDER BY a")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    AbstractPageFrameRecordCursor base = findBasePageFrameCursor(cursor);
                    Assert.assertNotNull("expected a page-frame cursor under the sort", base);
                    PageFrameMemoryPool pool = base.getFrameMemoryPool();
                    // of() pinned the base to SCATTERED.
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, pool.getDecodeHint());
                    // An outer MONOTONIC consumer (an ASOF light join slave) must not downgrade it.
                    cursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
                    Assert.assertEquals(ParquetDecodeHint.SCATTERED, pool.getDecodeHint());
                    Assert.assertEquals(configuration.getSqlParquetCacheMemorySize(), pool.getEffectiveBudgetBytes());
                }
            }
        });
    }

    @Test
    public void testParquetDecodeCacheReleaseResetsAccounting() throws Exception {
        // After a random-access sweep the cache holds bytes; releaseDecodedFrameBuffers() (the path
        // of()/clear()/close() take) must zero both the byte and frame accounting, and neither
        // count may run negative at any point during the sweep.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        final long budget = 128 * 1024;
        node1.setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    int frameCount = countFrames(cursor);
                    Assert.assertTrue("need more than one frame, got " + frameCount, frameCount > 1);

                    Record record = cursor.getRecord();
                    int tsIndex = cursor.getTimestampIndex();
                    for (int f = 0; f < frameCount; f++) {
                        cursor.recordAt(record, f, 0);
                        record.getTimestamp(tsIndex);
                        Assert.assertTrue("cachedBytes must never be negative, got " + pool.getCachedBytes(), pool.getCachedBytes() >= 0);
                        Assert.assertTrue("cachedFrameCount must never be negative", pool.getCachedFrameCount() >= 0);
                    }
                    Assert.assertTrue(pool.getCachedBytes() > 0);
                    Assert.assertTrue(pool.getCachedFrameCount() > 0);

                    pool.releaseDecodedFrameBuffers();
                    Assert.assertEquals("release must zero the byte accounting", 0, pool.getCachedBytes());
                    Assert.assertEquals("release must zero the frame accounting", 0, pool.getCachedFrameCount());
                }
            }
        });
    }

    @Test
    public void testParquetDecodeCacheScatteredLruRevisit() throws Exception {
        // The plain forward sweep visits each frame once, so it never exercises the SCATTERED hit
        // path that promotes a re-touched entry to the LRU tail (lruMoveToTail). This walks the
        // frames forward, then repeatedly re-touches a small hot set, then walks forward again,
        // asserting the cache stays bounded and the accounting holds under revisits.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        final long budget = 128 * 1024;
        node1.setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    int frameCount = countFrames(cursor);
                    Assert.assertTrue("need several frames, got " + frameCount, frameCount > 4);

                    Record record = cursor.getRecord();
                    int tsIndex = cursor.getTimestampIndex();
                    for (int round = 0; round < 3; round++) {
                        for (int f = 0; f < frameCount; f++) {
                            cursor.recordAt(record, f, 0);
                            record.getTimestamp(tsIndex);
                            assertScatteredCacheInvariants(pool, budget, frameCount);
                        }
                        // Re-touch the first few frames repeatedly: SCATTERED promotes each hit.
                        for (int r = 0; r < 4 * frameCount; r++) {
                            cursor.recordAt(record, r % 4, 0);
                            record.getTimestamp(tsIndex);
                            assertScatteredCacheInvariants(pool, budget, frameCount);
                        }
                    }
                    Assert.assertTrue(pool.getCachedBytes() > 0);
                }
            }
        });
    }

    @Test
    public void testParquetDecodeCacheRecoversFromDecodeFailure() throws Exception {
        // Force a parquet decode to fail mid-navigate by capping RSS, then assert the pool's error
        // handling holds: a CairoException surfaces, the accounting never goes negative or leaves a
        // phantom entry, the same frame decodes cleanly once the cap is lifted, and a final release
        // zeroes the accounting. assertMemoryLeak guards the native rollback of the failed decode.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        assertMemoryLeak(() -> {
            createManyFrameParquetTable();
            try (RecordCursorFactory factory = select("x")) {
                RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                        sqlExecutionContext,
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                RecordMetadata metadata = baseFactory.getMetadata();
                try (TimeFrameCursorImpl cursor = new TimeFrameCursorImpl(configuration, metadata)) {
                    cursor.of(
                            pageFrameCursor,
                            sqlExecutionContext.getPageFrameMinRows(),
                            sqlExecutionContext.getPageFrameMaxRows(),
                            1,
                            sqlExecutionContext.getMemoryTracker()
                    );
                    cursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);

                    PageFrameMemoryPool pool = cursor.getFrameMemoryPool();
                    Record record = cursor.getRecord();
                    int tsIndex = cursor.getTimestampIndex();
                    int frameCount = countFrames(cursor);
                    Assert.assertTrue("need several frames, got " + frameCount, frameCount > 4);

                    // Warm a couple of frames so the cache holds live entries when the failure hits.
                    for (int f = 0; f < 2; f++) {
                        cursor.recordAt(record, f, 0);
                        record.getTimestamp(tsIndex);
                    }

                    final int failedFrame = 2;
                    CairoException decodeError = null;
                    try {
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
                        cursor.recordAt(record, failedFrame, 0);
                        record.getTimestamp(tsIndex);
                    } catch (CairoException e) {
                        decodeError = e;
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    Assert.assertNotNull("a decode under the RSS cap must fail", decodeError);
                    Assert.assertTrue(decodeError.isOutOfMemory());

                    // The failed navigate must drop the record's stale fast-path binding, so a later
                    // navigateTo() to its old frame cannot read a buffer the failure freed or reused.
                    Assert.assertEquals(
                            "failed navigate must clear the record's stale frame binding",
                            -1,
                            ((PageFrameMemoryRecord) record).getFrameIndex()
                    );

                    // The failed navigate must not corrupt the accounting.
                    Assert.assertTrue("cachedBytes must stay non-negative, got " + pool.getCachedBytes(), pool.getCachedBytes() >= 0);
                    Assert.assertTrue(pool.getCachedFrameCount() >= 0);
                    Assert.assertTrue("cache must stay within the MONOTONIC cap", pool.getCachedFrameCount() <= 4);

                    // Recovery: the same frame decodes cleanly now that the cap is lifted.
                    cursor.recordAt(record, failedFrame, 0);
                    record.getTimestamp(tsIndex);

                    // A full sweep then release leaves no orphaned bytes behind.
                    for (int f = 0; f < frameCount; f++) {
                        cursor.recordAt(record, f, 0);
                        record.getTimestamp(tsIndex);
                    }
                    pool.releaseDecodedFrameBuffers();
                    Assert.assertEquals(0, pool.getCachedBytes());
                    Assert.assertEquals(0, pool.getCachedFrameCount());
                }
            }
        });
    }

    @Test
    public void testParquetPartitionWithLazyPath() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions (days 1970-01-01, 1970-01-02, 1970-01-03).
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");
            // Convert middle partition to parquet.
            execute("ALTER TABLE x CONVERT PARTITION TO PARQUET LIST '1970-01-02'");

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertForwardScan(cursor, 72);
                }
                testWithConcurrentCursor(factory, cursor -> assertForwardScan(cursor, 72));
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testRecordAtOnUnopenedPartition() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                        " FROM long_sequence(72)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    Record record = cursor.getRecord();
                    int tsIndex = cursor.getTimestampIndex();

                    // Navigate to the last frame and open it.
                    Assert.assertTrue(cursor.next());
                    Assert.assertTrue(cursor.next());
                    Assert.assertTrue(cursor.next());
                    cursor.open();

                    // recordAt() on frame 0 which was never opened via open().
                    // This must trigger lazy partition open internally.
                    cursor.recordAt(record, Rows.toRowID(0, 0));
                    long ts = record.getTimestamp(tsIndex);
                    Assert.assertEquals(0, ts);

                    // Also test a row in the middle of partition 0.
                    cursor.recordAt(record, Rows.toRowID(0, 12));
                    ts = record.getTimestamp(tsIndex);
                    Assert.assertEquals(12 * 60 * 60 * 1_000_000L, ts);

                    // recordAt() on frame 1 which was also never opened via open().
                    cursor.recordAt(record, Rows.toRowID(1, 0));
                    ts = record.getTimestamp(tsIndex);
                    Assert.assertTrue(ts >= Micros.DAY_MICROS);
                }
        );
    }

    @Test
    public void testSeekEstimate() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " timestamp_sequence('2020-01-01', 3_600_000_000) t" +
                        " FROM long_sequence(72)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    TimeFrame frame = cursor.getTimeFrame();

                    // Collect frame estimate boundaries
                    long[] estimateHi = new long[3];
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(cursor.next());
                        Assert.assertEquals(i, frame.getFrameIndex());
                        estimateHi[i] = frame.getTimestampEstimateHi();
                    }
                    Assert.assertFalse(cursor.next());

                    // Seek before all frames: positions at -1
                    cursor.seekEstimate(0);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    // next() after seek should return first frame
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(0, frame.getFrameIndex());

                    // Seek after all frames: positions at last frame
                    cursor.seekEstimate(Long.MAX_VALUE);
                    Assert.assertEquals(2, frame.getFrameIndex());
                    // next() should return false
                    Assert.assertFalse(cursor.next());

                    // Seek to ceiling of first partition: should find frame 0
                    cursor.seekEstimate(estimateHi[0]);
                    Assert.assertEquals(0, frame.getFrameIndex());
                    // next() should return frame 1
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(1, frame.getFrameIndex());

                    // Seek to just before ceiling of first partition: no frame qualifies
                    cursor.seekEstimate(estimateHi[0] - 1);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    // next() should return frame 0
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(0, frame.getFrameIndex());

                    // Seek to ceiling of second partition: should find frame 1
                    cursor.seekEstimate(estimateHi[1]);
                    Assert.assertEquals(1, frame.getFrameIndex());
                    // next() should return frame 2
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(2, frame.getFrameIndex());
                }
        );
    }

    @Test
    public void testSeekEstimateEmptyTable() throws Exception {
        testBothCursors(
                "CREATE TABLE x (" +
                        " i INT," +
                        " t TIMESTAMP" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    TimeFrame frame = cursor.getTimeFrame();

                    cursor.seekEstimate(0);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    Assert.assertFalse(cursor.next());

                    cursor.seekEstimate(Long.MAX_VALUE);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    Assert.assertFalse(cursor.next());
                }
        );
    }

    @Test
    public void testSeekEstimateNoPartition() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " timestamp_sequence(0, 100_000_000) t" +
                        " FROM long_sequence(100)" +
                        ") TIMESTAMP (t)",
                cursor -> {
                    TimeFrame frame = cursor.getTimeFrame();

                    // Single partition with ceiling = Long.MAX_VALUE
                    // Any real timestamp is less than Long.MAX_VALUE, so seek positions at -1
                    cursor.seekEstimate(0);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(0, frame.getFrameIndex());

                    // Long.MAX_VALUE matches the ceiling, so seek finds frame 0
                    cursor.seekEstimate(Long.MAX_VALUE);
                    Assert.assertEquals(0, frame.getFrameIndex());
                    Assert.assertFalse(cursor.next());
                }
        );
    }

    @Test
    public void testSeekEstimateSplitPartitions() throws Exception {
        executeWithPool((engine, compiler, executionContext) -> {
            // Create a table spanning 3 calendar-day partitions (Feb 3-5), then insert
            // OOO data into the last partition to trigger a partition split.
            execute(
                    compiler,
                    "CREATE TABLE x AS (" +
                            "  SELECT timestamp_sequence('2020-02-03T13', 60 * 1_000_000L) ts" +
                            "  FROM long_sequence(60 * 24 * 2 + 300)" +
                            ") TIMESTAMP (ts) PARTITION BY DAY",
                    executionContext
            );
            execute(
                    compiler,
                    "INSERT INTO x" +
                            "  SELECT timestamp_sequence('2020-02-05T17:01', 60 * 1_000_000L) ts" +
                            "  FROM long_sequence(50)",
                    executionContext
            );

            try (RecordCursorFactory factory = engine.select("x", executionContext)) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(executionContext)) {
                    TimeFrame frame = cursor.getTimeFrame();

                    // Enumerate all frames, collecting their estimate ceilings.
                    LongList ceilings = new LongList();
                    while (cursor.next()) {
                        ceilings.add(frame.getTimestampEstimateHi());
                    }
                    int frameCount = ceilings.size();
                    Assert.assertTrue("expected more frames than partitions", frameCount > 3);

                    // Seek before all frames
                    cursor.seekEstimate(0);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(0, frame.getFrameIndex());

                    // Seek after all frames
                    cursor.seekEstimate(Long.MAX_VALUE);
                    Assert.assertEquals(frameCount - 1, frame.getFrameIndex());
                    Assert.assertFalse(cursor.next());

                    // For split partitions, multiple frames share the same ceiling.
                    // seekEstimate should return the LAST frame with that ceiling.
                    for (int i = 0; i < frameCount; i++) {
                        // Find the last frame with the same ceiling as frame i
                        int lastWithSameCeiling = i;
                        while (lastWithSameCeiling + 1 < frameCount
                                && ceilings.getQuick(lastWithSameCeiling + 1) == ceilings.getQuick(i)) {
                            lastWithSameCeiling++;
                        }

                        cursor.seekEstimate(ceilings.getQuick(i));
                        Assert.assertEquals(
                                "seekEstimate(" + ceilings.getQuick(i) + ") should find last frame with ceiling",
                                lastWithSameCeiling,
                                frame.getFrameIndex()
                        );

                        // next() should advance to the frame after the split group
                        if (lastWithSameCeiling + 1 < frameCount) {
                            Assert.assertTrue(cursor.next());
                            Assert.assertEquals(lastWithSameCeiling + 1, frame.getFrameIndex());
                        } else {
                            Assert.assertFalse(cursor.next());
                        }
                    }

                    // Seek to just before the first ceiling: no frame qualifies
                    cursor.seekEstimate(ceilings.getQuick(0) - 1);
                    Assert.assertEquals(-1, frame.getFrameIndex());
                    Assert.assertTrue(cursor.next());
                    Assert.assertEquals(0, frame.getFrameIndex());
                }
            }
        });
    }

    @Test
    public void testSeekEstimateWithLazyPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // 72 rows across 3 partitions.
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_int() a," +
                    " timestamp_sequence('2020-01-01', 3_600_000_000) t" +
                    " FROM long_sequence(72)" +
                    ") TIMESTAMP (t) PARTITION BY DAY");

            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    TimeFrame frame = cursor.getTimeFrame();

                    // Seek to the last partition without opening any partitions first.
                    cursor.seekEstimate(Long.MAX_VALUE);
                    Assert.assertEquals(2, frame.getFrameIndex());

                    // Open the frame — triggers lazy partition open.
                    long rowCount = cursor.open();
                    Assert.assertTrue(rowCount > 0);

                    // Verify data can be read from the lazily opened partition.
                    Record record = cursor.getRecord();
                    cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), 0));
                    // Timestamp must be within the third day.
                    long ts = record.getTimestamp(1);
                    Assert.assertTrue(ts >= 2 * Micros.DAY_MICROS);
                }
            }
            execute("DROP TABLE x");
        });
    }

    @Test
    public void testSingleRowPartitions() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 24 * 60 * 60 * 1_000_000L) t" +
                        " FROM long_sequence(5)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> assertForwardScan(cursor, 5)
        );
    }

    @Test
    public void testSingleRowTable() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 1_000_000L) t" +
                        " FROM long_sequence(1)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> assertForwardScan(cursor, 1)
        );
    }

    @Test
    public void testTimeFrameBoundaries() throws Exception {
        final int[] partitionBys = new int[]{
                PartitionBy.NONE,
                PartitionBy.MINUTE_5,
                PartitionBy.MINUTE_30,
                PartitionBy.HOUR,
                PartitionBy.DAY,
                PartitionBy.WEEK,
                PartitionBy.MONTH,
                PartitionBy.YEAR,
        };

        for (int partitionBy : partitionBys) {
            testBothCursors(
                    "CREATE TABLE x AS (SELECT" +
                            " timestamp_sequence(100000000, " + 365 * Micros.DAY_MICROS + ") t" +
                            " FROM long_sequence(3)" +
                            ") TIMESTAMP (t) PARTITION BY " + PartitionBy.toString(partitionBy),
                    cursor -> {
                        Record record = cursor.getRecord();
                        TimeFrame frame = cursor.getTimeFrame();
                        // forward scan
                        while (cursor.next()) {
                            Assert.assertEquals(-1, frame.getRowLo());
                            Assert.assertEquals(-1, frame.getRowHi());
                            cursor.open();
                            cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), frame.getRowLo()));
                            long tsLo = record.getTimestamp(0);

                            TimestampDriver.TimestampFloorMethod floorMethod = PartitionBy.getPartitionFloorMethod(ColumnType.TIMESTAMP, partitionBy);
                            TimestampDriver.TimestampCeilMethod ceilMethod = PartitionBy.getPartitionCeilMethod(ColumnType.TIMESTAMP, partitionBy);

                            long expectedEstimateTsLo = floorMethod != null ? floorMethod.floor(tsLo) : 0;
                            long expectedEstimateTsHi = ceilMethod != null ? ceilMethod.ceil(tsLo) : Long.MAX_VALUE;

                            Assert.assertEquals(expectedEstimateTsLo, frame.getTimestampEstimateLo());
                            Assert.assertEquals(expectedEstimateTsHi, frame.getTimestampEstimateHi());

                            Assert.assertEquals(tsLo, frame.getTimestampLo());
                            cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), frame.getRowHi() - 1));
                            long tsHi = record.getTimestamp(0);
                            Assert.assertEquals(tsHi + 1, frame.getTimestampHi());
                        }
                    }
            );
        }
    }

    @Test
    public void testTimeFrameBoundariesSplitPartitions() throws Exception {
        executeWithPool((engine, compiler, executionContext) -> {
            // produce split partition
            execute(
                    compiler,
                    "create table x as (" +
                            "  select timestamp_sequence('2020-02-03T13', 60*1000000L) ts " +
                            "  from long_sequence(60*24*2+300)" +
                            ") timestamp (ts) partition by DAY",
                    executionContext
            );
            execute(
                    compiler,
                    "create table z as (" +
                            "  select timestamp_sequence('2020-02-05T17:01', 60*1000000L) ts " +
                            "  from long_sequence(50)" +
                            ")",
                    executionContext
            );
            execute(
                    compiler,
                    "create table y as (select * from x union all select * from z)",
                    executionContext
            );
            execute(
                    compiler,
                    "insert into x select * from z",
                    executionContext
            );

            try (RecordCursorFactory factory = engine.select("x", executionContext)) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                try (TimeFrameCursor timeFrameCursor = factory.getTimeFrameCursor(executionContext)) {
                    Record record = timeFrameCursor.getRecord();
                    TimeFrame frame = timeFrameCursor.getTimeFrame();
                    long prevSplitTimestampHi = -1;
                    // forward scan
                    while (timeFrameCursor.next()) {
                        Assert.assertEquals(-1, frame.getRowLo());
                        Assert.assertEquals(-1, frame.getRowHi());
                        timeFrameCursor.open();
                        timeFrameCursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), frame.getRowLo()));
                        long tsLo = record.getTimestamp(0);

                        TimestampDriver.TimestampFloorMethod floorMethod = PartitionBy.getPartitionFloorMethod(ColumnType.TIMESTAMP, PartitionBy.DAY);
                        TimestampDriver.TimestampCeilMethod ceilMethod = PartitionBy.getPartitionCeilMethod(ColumnType.TIMESTAMP, PartitionBy.DAY);

                        long expectedEstimateTsLo = floorMethod != null ? floorMethod.floor(tsLo) : 0;
                        long expectedEstimateTsHi = ceilMethod != null ? ceilMethod.ceil(tsLo) : Long.MAX_VALUE;

                        Assert.assertTrue(frame.getTimestampEstimateLo() >= expectedEstimateTsLo);
                        if (prevSplitTimestampHi != -1) {
                            // this must be split partition
                            Assert.assertEquals(prevSplitTimestampHi, frame.getTimestampEstimateLo());
                        }
                        Assert.assertTrue(frame.getTimestampEstimateHi() <= expectedEstimateTsHi);
                        if (frame.getTimestampEstimateHi() < expectedEstimateTsHi) {
                            // this must be split partition
                            prevSplitTimestampHi = frame.getTimestampEstimateHi();
                        } else {
                            prevSplitTimestampHi = -1;
                        }

                        Assert.assertEquals(tsLo, frame.getTimestampLo());
                        timeFrameCursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), frame.getRowHi() - 1));
                        long tsHi = record.getTimestamp(0);
                        Assert.assertEquals(tsHi + 1, frame.getTimestampHi());
                    }
                }
            }
        });
    }

    @Test
    public void testToTopAfterPartialIteration() throws Exception {
        testBothCursors(
                "CREATE TABLE x AS (SELECT" +
                        " rnd_int() a," +
                        " timestamp_sequence(0, 60 * 60 * 1_000_000L) t" +
                        " FROM long_sequence(72)" +
                        ") TIMESTAMP (t) PARTITION BY DAY",
                cursor -> {
                    // Iterate halfway (open first partition only).
                    Assert.assertTrue(cursor.next());
                    cursor.open();

                    // Reset and re-iterate fully — must produce all rows.
                    cursor.toTop();
                    assertForwardScan(cursor, 72);
                }
        );
    }

    private static void assertForwardScan(TimeFrameCursor cursor, long expectedRows) {
        Record record = cursor.getRecord();
        TimeFrame frame = cursor.getTimeFrame();
        int tsIndex = cursor.getTimestampIndex();
        long totalRows = 0;
        long prevTimestamp = Long.MIN_VALUE;
        while (cursor.next()) {
            cursor.open();
            for (long row = frame.getRowLo(); row < frame.getRowHi(); row++) {
                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                long ts = record.getTimestamp(tsIndex);
                Assert.assertTrue("timestamps must be non-decreasing", ts >= prevTimestamp);
                prevTimestamp = ts;
                totalRows++;
            }
        }
        Assert.assertEquals(expectedRows, totalRows);
    }

    private static void assertForwardScanWithColumnData(
            TimeFrameCursor cursor,
            RecordMetadata metadata
    ) {
        Record record = cursor.getRecord();
        TimeFrame frame = cursor.getTimeFrame();
        final StringSink actualSink = new StringSink();
        CursorPrinter.println(metadata, actualSink);
        while (cursor.next()) {
            cursor.open();
            for (long row = frame.getRowLo(); row < frame.getRowHi(); row++) {
                cursor.recordAt(record, Rows.toRowID(frame.getFrameIndex(), row));
                TestUtils.println(record, metadata, actualSink);
            }
        }
        TestUtils.assertEquals(AbstractCairoTest.sink, actualSink);
    }

    // Walks the live wrapper chain (following RecordCursor-typed fields) to the base
    // AbstractPageFrameRecordCursor so a test can observe the hint the wrappers forwarded.
    private static AbstractPageFrameRecordCursor findBasePageFrameCursor(RecordCursor cursor) throws Exception {
        return findBasePageFrameCursor(cursor, new IdentityHashMap<>(), 0);
    }

    private static AbstractPageFrameRecordCursor findBasePageFrameCursor(Object obj, IdentityHashMap<Object, Object> seen, int depth) throws Exception {
        if (obj == null || depth > 32 || seen.put(obj, obj) != null) {
            return null;
        }
        if (obj instanceof AbstractPageFrameRecordCursor pageFrameCursor) {
            return pageFrameCursor;
        }
        for (Class<?> k = obj.getClass(); k != null && k != Object.class; k = k.getSuperclass()) {
            for (Field f : k.getDeclaredFields()) {
                if (!RecordCursor.class.isAssignableFrom(f.getType())) {
                    continue;
                }
                f.setAccessible(true);
                final AbstractPageFrameRecordCursor found = findBasePageFrameCursor(f.get(obj), seen, depth + 1);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    // Walks the live cursor graph and gathers every base parquet decode pool, reaching both the
    // RecordCursor side (page-frame scans, hash-join slaves) and the TimeFrameCursor side (the
    // fast ASOF/Lt/Splice slaves). Lets a test assert which hint each base pool ended up with.
    private static void collectFrameMemoryPools(RecordCursor cursor, ObjList<PageFrameMemoryPool> out) throws Exception {
        collectFrameMemoryPools(cursor, out, new IdentityHashMap<>(), 0);
    }

    private static void collectFrameMemoryPools(Object obj, ObjList<PageFrameMemoryPool> out, IdentityHashMap<Object, Object> seen, int depth) throws Exception {
        if (obj == null || depth > 32 || seen.put(obj, obj) != null) {
            return;
        }
        if (obj instanceof AbstractPageFrameRecordCursor pageFrameCursor) {
            out.add(pageFrameCursor.getFrameMemoryPool());
            return;
        }
        if (obj instanceof TimeFrameCursorImpl timeFrameCursor) {
            out.add(timeFrameCursor.getFrameMemoryPool());
            return;
        }
        for (Class<?> k = obj.getClass(); k != null && k != Object.class; k = k.getSuperclass()) {
            for (Field f : k.getDeclaredFields()) {
                final Class<?> fieldType = f.getType();
                if (!RecordCursor.class.isAssignableFrom(fieldType) && !TimeFrameCursor.class.isAssignableFrom(fieldType)) {
                    continue;
                }
                f.setAccessible(true);
                collectFrameMemoryPools(f.get(obj), out, seen, depth + 1);
            }
        }
    }

    private static int countFrames(TimeFrameCursorImpl cursor) {
        cursor.toTop();
        int frameCount = 0;
        while (cursor.next()) {
            frameCount++;
        }
        return frameCount;
    }

    private static void createManyFrameParquetTable() throws Exception {
        // 20k rows spread across ~24 DAY partitions; each parquet partition becomes one page
        // frame, so the cursor sees many frames to evict between. The varchar column makes the
        // total decoded size across frames dwarf a tight cache budget.
        execute("CREATE TABLE x AS (" +
                " SELECT" +
                " rnd_int() a," +
                " rnd_varchar(20, 40, 0) s," +
                " timestamp_sequence(0, 100_000_000) t" +
                " FROM long_sequence(20_000)" +
                ") TIMESTAMP (t) PARTITION BY DAY");
        execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE t >= 0");
    }

    private static void executeWithPool(CustomisableRunnable runnable) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public long getPartitionO3SplitMinSize() {
                    return 1000;
                }
            };
            WorkerPool pool = new TestWorkerPool(2, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(pool, runnable, configuration, LOG);
        });
    }

    private static void assertScatteredCacheInvariants(PageFrameMemoryPool pool, long budget, int frameCount) {
        long bytes = pool.getCachedBytes();
        Assert.assertTrue("cachedBytes must never be negative, got " + bytes, bytes >= 0);
        // A single just-decoded frame can briefly push the total over the budget, so allow slack.
        Assert.assertTrue("cachedBytes should stay near the budget, got " + bytes, bytes <= 2 * budget);
        int frames = pool.getCachedFrameCount();
        Assert.assertTrue("cachedFrameCount must never be negative", frames >= 0);
        Assert.assertTrue("cachedFrameCount must not exceed the total frame count, got " + frames, frames <= frameCount);
    }

    private static void sweepFramesByRandomAccess(TimeFrameCursorImpl cursor, int frameCount) {
        // Random-access the first row of every frame in order. Each navigateTo() decodes a
        // distinct parquet frame, so the pass exercises misses and victim reuse across the cache.
        Record record = cursor.getRecord();
        int tsIndex = cursor.getTimestampIndex();
        for (int f = 0; f < frameCount; f++) {
            cursor.recordAt(record, f, 0);
            record.getTimestamp(tsIndex);
        }
    }

    private void testBothCursors(String ddl, TimeFrameCursorAssertion assertion) throws Exception {
        assertMemoryLeak(() -> {
            execute(ddl);
            try (RecordCursorFactory factory = select("x")) {
                Assert.assertTrue(factory.supportsTimeFrameCursor());
                // Test TimeFrameCursorImpl
                try (TimeFrameCursor cursor = factory.getTimeFrameCursor(sqlExecutionContext)) {
                    assertion.test(cursor);
                }
                // Test ConcurrentTimeFrameCursorImpl
                testWithConcurrentCursor(factory, assertion);
            }
            execute("DROP TABLE x");
        });
    }

    private void testWithConcurrentCursor(RecordCursorFactory factory, TimeFrameCursorAssertion assertion) throws Exception {
        // Unwrap QueryProgress to get the base factory with direct access to TablePageFrameCursor
        RecordCursorFactory baseFactory = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
        ConcurrentTimeFrameCursor cursor = baseFactory.newTimeFrameCursor();
        Assert.assertNotNull(cursor);
        ConcurrentTimeFrameState sharedState = new ConcurrentTimeFrameState();
        try {
            TablePageFrameCursor pageFrameCursor = (TablePageFrameCursor) baseFactory.getPageFrameCursor(
                    sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC
            );
            RecordMetadata metadata = baseFactory.getMetadata();

            sharedState.of(
                    pageFrameCursor,
                    metadata,
                    pageFrameCursor.getColumnMapping(),
                    sqlExecutionContext.getPageFrameMinRows(),
                    sqlExecutionContext.getPageFrameMaxRows(),
                    sqlExecutionContext.getSharedQueryWorkerCount(),
                    sqlExecutionContext.getMemoryTracker()
            );

            cursor.of(sharedState, pageFrameCursor, metadata.getTimestampIndex());

            assertion.test(cursor);
        } finally {
            Misc.free(cursor);
            Misc.free(sharedState);
        }
    }

    @FunctionalInterface
    private interface TimeFrameCursorAssertion {
        void test(TimeFrameCursor cursor) throws Exception;
    }
}
