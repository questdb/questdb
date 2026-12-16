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

package io.questdb.test.cairo.sql.async;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.join.AsyncWindowJoinAtom;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.network.NetworkError;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

public class PageFrameReduceTaskTest extends AbstractCairoTest {
    // The rewound scans below read a master table of 32 frames, one per result slot, %s standing for m1000 or m200.
    private static final String CROSS_JOIN_SQL = "SELECT * FROM (SELECT x FROM long_sequence(5)) a CROSS JOIN (%s) b";
    private static final String FILTER_SQL = "SELECT v FROM %s WHERE v > 10";
    private static final String HORIZON_JOIN_SQL = "SELECT t.ts, h.offset, q.price FROM %s t HORIZON JOIN s q ON (sym) LIST (0s) AS h";
    private static final String WINDOW_JOIN_SQL = "SELECT m.ts, sum(s.price) sum FROM %s m WINDOW JOIN s ON (m.sym = s.sym)"
            + " RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING EXCLUDE PREVAILING";
    // b = 0 compiles to a JIT master filter, which passes every other row.
    private static final String WINDOW_JOIN_MASTER_FILTER_SQL = WINDOW_JOIN_SQL + " WHERE m.b = 0";

    @Test
    public void testAsyncQueryErrorStateCairoExceptionRoundTrip() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(
                CairoException.critical(42)
                        .position(7)
                        .put("disk on fire")
                        .setCancellation(true)
                        .setInterruption(true)
                        .setOutOfMemory(true)
        );

        final RuntimeException exception = error.buildException();
        Assert.assertTrue(exception instanceof CairoException);
        final CairoException cairoException = (CairoException) exception;
        Assert.assertEquals(42, cairoException.getErrno());
        Assert.assertEquals(7, cairoException.getPosition());
        Assert.assertTrue(cairoException.isCancellation());
        Assert.assertTrue(cairoException.isCritical());
        Assert.assertTrue(cairoException.isInterruption());
        Assert.assertTrue(cairoException.isOutOfMemory());
        TestUtils.assertContains(cairoException.getFlyweightMessage(), "disk on fire");
    }

    @Test
    public void testAsyncQueryErrorStateFirstErrorWinsAndClearAllowsReuse() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(CairoException.nonCritical().put("first"));
        error.setError(CairoException.nonCritical().put("ignored"));

        CairoException exception = (CairoException) error.buildException();
        TestUtils.assertContains(exception.getFlyweightMessage(), "first");
        TestUtils.assertNotContains(exception.getFlyweightMessage(), "ignored");

        error.clear();
        Assert.assertFalse(error.hasError());
        error.setError(CairoException.nonCritical().put("second"));
        exception = (CairoException) error.buildException();
        TestUtils.assertContains(exception.getFlyweightMessage(), "second");
    }

    @Test
    public void testAsyncQueryErrorStateFlyweightExceptionsRoundTrip() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(ImplicitCastException.instance().position(11).put("bad cast"));

        RuntimeException exception = error.buildException();
        Assert.assertTrue(exception instanceof ImplicitCastException);
        Assert.assertEquals(11, ((ImplicitCastException) exception).getPosition());
        TestUtils.assertContains(((ImplicitCastException) exception).getFlyweightMessage(), "bad cast");

        error.clear();
        error.setError(NumericException.instance().position(13).put("bad number"));
        exception = error.buildException();
        Assert.assertTrue(exception instanceof NumericException);
        Assert.assertEquals(13, ((NumericException) exception).getPosition());
        TestUtils.assertContains(((NumericException) exception).getFlyweightMessage(), "bad number");
    }

    @Test
    public void testAsyncQueryErrorStatePreservesBrokenConnection() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(CairoException.queryDisconnected(42));

        final CairoException exception = (CairoException) error.buildException();
        Assert.assertEquals(
                SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                exception.getInterruptionReason()
        );
        Assert.assertFalse(exception.isCancellation());
        Assert.assertTrue(exception.isInterruption());
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesCairoExceptionAsFlyweight() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(CairoException.nonCritical().put("reducer failed"));

        try {
            error.throwError();
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "reducer failed");
        }
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesCairoErrorType() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        final CairoError cause = new CairoError("fatal reducer failure");
        error.setError(cause);

        try {
            error.throwError();
            Assert.fail();
        } catch (CairoError e) {
            Assert.assertSame(cause, e);
        }
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesErrorType() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        final OutOfMemoryError oom = new OutOfMemoryError("Java heap space");
        error.setError(oom);

        try {
            error.throwError();
            Assert.fail();
        } catch (OutOfMemoryError e) {
            Assert.assertSame(oom, e);
        }
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesNetworkErrorSnapshot() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        final NetworkError source = NetworkError.instance(42, "network failure");
        error.setError(source);
        NetworkError.instance(99, "reused carrier error");

        try {
            error.throwError();
            Assert.fail();
        } catch (NetworkError e) {
            Assert.assertNotSame(source, e);
            Assert.assertEquals(42, e.getErrno());
            TestUtils.assertContains(e.getFlyweightMessage(), "network failure");
        }
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesRuntimeExceptionType() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        final IllegalStateException cause = new IllegalStateException("broken reducer");
        error.setError(cause);

        try {
            error.throwError();
            Assert.fail();
        } catch (IllegalStateException e) {
            Assert.assertSame(cause, e);
        }

        error.clear();
        error.setError(CairoException.nonCritical().put("flyweight"));
        try {
            error.throwError();
            Assert.fail();
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "flyweight");
        }
    }

    @Test
    public void testAsyncQueryErrorStateThrowErrorPreservesTableReferenceOutOfDateException() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        final TableReferenceOutOfDateException cause = TableReferenceOutOfDateException.of("tab");
        error.setError(cause);

        Assert.assertSame(cause, error.buildException());
        try {
            error.throwError();
            Assert.fail();
        } catch (TableReferenceOutOfDateException e) {
            Assert.assertSame(cause, e);
            TestUtils.assertContains(e.getFlyweightMessage(), "tab");
        }
    }

    @Test
    public void testAsyncQueryErrorStateUnexpectedExceptionBecomesCairoException() {
        final AsyncQueryErrorState error = new AsyncQueryErrorState();
        error.setError(new IllegalStateException("broken reducer"));

        final RuntimeException exception = error.buildException();
        Assert.assertTrue(exception instanceof CairoException);
        final CairoException cairoException = (CairoException) exception;
        Assert.assertFalse(cairoException.isCritical());
        TestUtils.assertContains(cairoException.getFlyweightMessage(), "unexpected async query error: broken reducer");
    }

    @Test
    public void testBuildErrorPreservesBrokenConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(CairoException.queryDisconnected(42));
                final CairoException exception = (CairoException) task.buildError();
                Assert.assertEquals(
                        SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                        exception.getInterruptionReason()
                );
                Assert.assertFalse(exception.isCancellation());
                Assert.assertTrue(exception.isInterruption());
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesCancellation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(CairoException.queryCancelled());
                RuntimeException re = task.buildError();
                Assert.assertTrue(re instanceof CairoException);
                CairoException ce = (CairoException) re;
                Assert.assertTrue("cancellation should set isInterruption", ce.isInterruption());
                Assert.assertTrue("cancellation should set isCancellation", ce.isCancellation());
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesInterruptionForTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(CairoException.queryTimedOut());
                RuntimeException re = task.buildError();
                Assert.assertTrue(re instanceof CairoException);
                CairoException ce = (CairoException) re;
                Assert.assertTrue("timeout should set isInterruption", ce.isInterruption());
                Assert.assertFalse("timeout should not set isCancellation", ce.isCancellation());
                Assert.assertFalse("timeout should not set isOutOfMemory", ce.isOutOfMemory());
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesCriticalErrno() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(CairoException.critical(42).position(7).put("disk on fire"));
                RuntimeException re = task.buildError();
                Assert.assertTrue(re instanceof CairoException);
                CairoException ce = (CairoException) re;
                Assert.assertEquals("errno must round-trip", 42, ce.getErrno());
                Assert.assertTrue("critical worker error must stay critical", ce.isCritical());
                Assert.assertEquals(7, ce.getPosition());
                TestUtils.assertContains(ce.getFlyweightMessage(), "disk on fire");
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesNonCriticalErrno() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(CairoException.nonCritical().put("bad value"));
                RuntimeException re = task.buildError();
                Assert.assertTrue(re instanceof CairoException);
                CairoException ce = (CairoException) re;
                Assert.assertEquals(CairoException.NON_CRITICAL, ce.getErrno());
                Assert.assertFalse("non-critical worker error must stay non-critical", ce.isCritical());
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesImplicitCastException() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(ImplicitCastException.instance().position(42).put("inconvertible value"));
                RuntimeException re = task.buildError();
                Assert.assertTrue("ImplicitCastException must round-trip with KIND_IMPLICIT_CAST", re instanceof ImplicitCastException);
                ImplicitCastException ice = (ImplicitCastException) re;
                Assert.assertEquals(42, ice.getPosition());
                TestUtils.assertContains(ice.getFlyweightMessage(), "inconvertible value");
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testBuildErrorPreservesNumericException() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_DEFAULT);
            try {
                task.setErrorMsg(NumericException.instance().position(17).put("integer constant expected"));
                RuntimeException re = task.buildError();
                Assert.assertTrue("NumericException must round-trip with KIND_NUMERIC", re instanceof NumericException);
                NumericException ne = (NumericException) re;
                Assert.assertEquals(17, ne.getPosition());
                TestUtils.assertContains(ne.getFlyweightMessage(), "integer constant expected");
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testCollectedQueueTaskResetsGrownLists() throws Exception {
        // A sequence with a collect subscriber reduces into the tasks of the reduce queue, which the engine builds once
        // and every query reuses. collect() returns each list of the last reduce-queue-capacity tasks to the capacity
        // that the engine built it with: one free() and one malloc() call for a list at another capacity, no call for a
        // list at that capacity. The engine built the queue tasks at the server default capacities, 256 longs of row
        // ids and 16 of column addresses, and the reducer sets each list of its task to one of 1, I - 1, I, I + 1 and
        // 4I longs of its initial capacity I, rotated over the six tasks so that each list takes every value.
        assertMemoryLeak(() -> {
            // six daily partitions, so six page frames and six tasks
            execute("""
                    CREATE TABLE six_frames AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final long[] initialCapacities = {256, 16, 16};
            final long[] rowIdCapacities = {1, 255, 256, 257, 1_024};
            final long[] columnCapacities = {1, 15, 16, 17, 64};
            final long[][] taskCapacities = new long[6][];
            for (int taskIndex = 0; taskIndex < 6; taskIndex++) {
                taskCapacities[taskIndex] = new long[]{
                        rowIdCapacities[taskIndex % 5],
                        columnCapacities[(taskIndex + 1) % 5],
                        columnCapacities[(taskIndex + 2) % 5]
                };
            }
            final long tagMemoryBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            try (
                    PageFrameSequence<StatefulAtom> sequence = newListCapacitySequence(taskCapacities, new LongList());
                    RecordCursorFactory factory = select("six_frames")
            ) {
                sequence.of(factory, sqlExecutionContext, new SCSequence(), PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(6, sequence.getTaskCount());
                final RingQueue<PageFrameReduceTask> queue = engine.getMessageBus().getPageFrameReduceQueue(sequence.getShard());
                assertQueueTasksAtCapacities(queue, initialCapacities, "before the scan");
                for (int taskIndex = 0; taskIndex < 6; taskIndex++) {
                    final String description = "task " + taskIndex;
                    final long cursor = sequence.next();
                    final PageFrameReduceTask task = sequence.getTask(cursor);
                    Assert.assertSame(description, queue.get(cursor), task);
                    Assert.assertEquals(description, taskIndex, task.getTaskIndex());
                    final ObjList<DirectLongList> lists = getLists(task);
                    int resizedListCount = 0;
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(description + ", " + getListName(i), taskCapacities[taskIndex][i], lists.getQuick(i).getCapacity());
                        if (taskCapacities[taskIndex][i] != initialCapacities[i]) {
                            resizedListCount++;
                        }
                    }
                    final long mallocCount = Unsafe.getMallocCount();
                    final long reallocCount = Unsafe.getReallocCount();
                    final long freeCount = Unsafe.getFreeCount();
                    sequence.collect(cursor, false);
                    Assert.assertEquals(description + ", malloc() calls", resizedListCount, Unsafe.getMallocCount() - mallocCount);
                    Assert.assertEquals(description + ", realloc() calls", 0, Unsafe.getReallocCount() - reallocCount);
                    Assert.assertEquals(description + ", free() calls", resizedListCount, Unsafe.getFreeCount() - freeCount);
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(description + ", " + getListName(i) + " after collect()", initialCapacities[i], lists.getQuick(i).getCapacity());
                    }
                }
                sequence.await();
                assertQueueTasksAtCapacities(queue, initialCapacities, "after the scan");
            }
            Assert.assertEquals(tagMemoryBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        });
    }

    @Test
    public void testCollectedResultSlotGivesBackGrownLists() throws Exception {
        // collect() clears the result slot of each of the last reduce-queue-capacity tasks of a pass, and await()
        // collects by force the tasks of an abandoned pass. A result slot closes each list that grew past its initial
        // capacity I and keeps any other list as it is: the collect calls free() once per grown list and makes no other
        // allocator call, so it holds at the global RSS limit. The reducer sets each list of its task's result slot to
        // one of 0 (closed), 1, I - 1, I, I + 1 and 4I longs, rotated over the six tasks so that each list takes every
        // value.
        assertMemoryLeak(() -> {
            // six daily partitions, so six page frames and six tasks
            execute("""
                    CREATE TABLE six_frames AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // 40 daily partitions, so more tasks than the 32 result slots
            execute("""
                    CREATE TABLE forty_frames AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(40)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            Assert.assertEquals(32, configuration.getPageFrameReduceQueueCapacity());
            final long rssMemLimit = Unsafe.getRssMemLimit();
            try {
                // The row-id and column-address list capacities: the server default, DefaultCairoConfiguration's,
                // one above the lowest that the properties accept, and the lowest.
                assertResultSlotCollects(256, 16, rssMemLimit);
                assertResultSlotCollects(32, 16, rssMemLimit);
                assertResultSlotCollects(1, 1, rssMemLimit);
                assertResultSlotCollects(0, 0, rssMemLimit);
                assertResultSlotTailCollects(rssMemLimit);
            } finally {
                Unsafe.setRssMemLimit(rssMemLimit);
            }
        });
    }

    @Test
    public void testPopulateJitDataGrowsRowIdsByDoublingUpToLargestFrame() throws Exception {
        // populateJitData() grows a row-id list that cannot hold the frame to the larger of the frame's rows and twice
        // its capacity, capped at the largest frame of the scan, and frees the old block instead of calling realloc().
        // Each daily partition is one page frame, of 300, 500, 1_300, 1_400, 2_000 and 1_000 rows, so the largest
        // frame is not the last.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE growing_frames AS (
                        SELECT
                            x v,
                            ((CASE WHEN x <= 300 THEN 0 WHEN x <= 800 THEN 1 WHEN x <= 2_100 THEN 2
                                   WHEN x <= 3_500 THEN 3 WHEN x <= 5_500 THEN 4 ELSE 5 END)
                                * 86_400_000_000L + x)::TIMESTAMP ts
                        FROM long_sequence(6_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Per scan: the initial capacity of the task's row-id list, then the rows of each frame, the largest frame
            // of the scan and the list capacity after each frame. Capacity 0 stands for a result slot's list that
            // releaseMemory() closed, and is the lower limit of cairo.page.frame.rowid.list.capacity. The last scan
            // reuses the sequence of two larger ones, so its own largest frame must cap the list.
            final String[] scans = {"growing_frames", "growing_frames", "growing_frames WHERE ts < '1970-01-05'"};
            final int[] initialCapacities = {256, 0, 256};
            final String[] expectedFrameRows = {"[300,500,1300,1400,2000,1000]", "[300,500,1300,1400,2000,1000]", "[300,500,1300,1400]"};
            final long[] expectedMaxFrameRowCounts = {2_000, 2_000, 1_400};
            final String[] expectedCapacities = {"[512,512,1300,2000,2000,2000]", "[300,600,1300,2000,2000,2000]", "[512,512,1300,1400]"};
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try {
                for (int i = 0; i < scans.length; i++) {
                    final String scanDescription = scans[i] + " from capacity " + initialCapacities[i];
                    try (RecordCursorFactory scan = select(scans[i])) {
                        setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, initialCapacities[i]);
                        sequence.of(scan, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                        try (PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD)) {
                            sequence.prepareForDispatch();
                            Assert.assertEquals(scanDescription, initialCapacities[i], task.getFilteredRows().getCapacity());
                            final LongList frameRows = new LongList();
                            final LongList capacities = new LongList();
                            long reallocCount = 0;
                            for (int taskIndex = 0, n = sequence.getTaskCount(); taskIndex < n; taskIndex++) {
                                task.of(sequence, taskIndex, false);
                                task.populateFrameMemory();
                                final long reallocCountBefore = Unsafe.getReallocCount();
                                task.populateJitData();
                                reallocCount += Unsafe.getReallocCount() - reallocCountBefore;
                                frameRows.add(task.getFrameRowCount());
                                capacities.add(task.getFilteredRows().getCapacity());
                            }
                            Assert.assertEquals(scanDescription, expectedFrameRows[i], frameRows.toString());
                            Assert.assertEquals(scanDescription, expectedMaxFrameRowCounts[i], sequence.getPageFrameAddressCache().getMaxFrameRowCount());
                            Assert.assertEquals(scanDescription, expectedCapacities[i], capacities.toString());
                            Assert.assertEquals(scanDescription + ", realloc() calls", 0, reallocCount);
                        } finally {
                            sequence.reset();
                        }
                    }
                }
            } finally {
                Misc.free(sequence);
            }
        });
    }

    @Test
    public void testResultSlotCloseAtRssLimitKeepsCachedQueryUsable() throws Exception {
        // The cursor closes after the first frame's rows while the process sits at the global RSS limit. close()
        // collects that frame by force, which closes its result slot's grown row-id list and allocates nothing, then
        // cancels the frames dispatched after it and waits for them. The close releases the table reader, and the
        // cached factory runs again. The limit lies below the usage that the collect leaves, so any allocation fails.
        assertMemoryLeak(() -> {
            createMasterAndSlaveTables(engine, sqlExecutionContext);
            final String sql = String.format(FILTER_SQL, "m1000");
            final long rssMemLimit = Unsafe.getRssMemLimit();
            try {
                if (JitUtil.isJitSupported()) {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    // the JIT filter sizes the list to the frame's 1_000 rows
                    assertCloseAtRssLimit(sql, AsyncJitFilteredRecordCursorFactory.class, 8_000, rssMemLimit);
                }
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                // add() doubles the list from 256 to 1_024 longs for the frame's 990 matching rows
                assertCloseAtRssLimit(sql, AsyncFilteredRecordCursorFactory.class, 8_192, rssMemLimit);
            } finally {
                Unsafe.setRssMemLimit(rssMemLimit);
            }
        });
    }

    @Test
    public void testResultSlotCollectAtRssLimitKeepsCachedQueryUsable() throws Exception {
        // The process sits at the global RSS limit when the cursor moves past the first frame. The collect of that
        // frame closes its result slot's grown row-id list and allocates nothing, so the first allocation to fail is
        // the reducer of the next frame growing its own result slot. hasNext() throws that reducer error, the cursor
        // closes and releases the table reader, and the cached factory runs again. The limit equals the usage that the
        // collect leaves, so any allocation fails; the reducer error hook restores it before the cursor closes.
        assertMemoryLeak(() -> {
            createMasterAndSlaveTables(engine, sqlExecutionContext);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            final String filterSql = String.format(FILTER_SQL, "m1000");
            final String windowJoinSql = String.format(WINDOW_JOIN_SQL, "m1000");
            final String horizonJoinSql = String.format(HORIZON_JOIN_SQL, "m1000");
            final long rssMemLimit = Unsafe.getRssMemLimit();
            final AtomicInteger reducerErrorCount = new AtomicInteger();
            PageFrameSequence.setReducerErrorHookForTesting(_ -> {
                reducerErrorCount.incrementAndGet();
                Unsafe.setRssMemLimit(rssMemLimit);
            });
            try {
                if (JitUtil.isJitSupported()) {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    // The JIT filter sizes the list to the frame's 1_000 rows. The next frame's reducer frees its
                    // 256-long list and fails to allocate 1_000 longs.
                    assertCollectAtRssLimit(filterSql, AsyncJitFilteredRecordCursorFactory.class, null, 990, 8_000, "size=8000,", reducerErrorCount, rssMemLimit);
                }
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                // add() doubles the list from 256 to 1_024 longs for the frame's 990 matching rows. The next frame's
                // reducer fails to double its 256-long list.
                assertCollectAtRssLimit(filterSql, AsyncFilteredRecordCursorFactory.class, null, 990, 8_192, "size=2048,", reducerErrorCount, rssMemLimit);
                // one value per master row, doubled from 256 to 1_024 longs
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                try (RecordCursorFactory serialWindowJoin = select(windowJoinSql)) {
                    sqlExecutionContext.setParallelWindowJoinEnabled(true);
                    assertCollectAtRssLimit(windowJoinSql, AsyncWindowJoinFastRecordCursorFactory.class, serialWindowJoin, 1_000, 8_192, null, reducerErrorCount, rssMemLimit);
                }
                // ensureCapacity(1_000) on the open 256-long list: 1_256 longs
                sqlExecutionContext.setParallelHorizonJoinEnabled(false);
                try (RecordCursorFactory serialHorizonJoin = select(horizonJoinSql)) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(true);
                    assertCollectAtRssLimit(horizonJoinSql, AsyncHorizonJoinProjectionRecordCursorFactory.class, serialHorizonJoin, 1_000, 10_048, null, reducerErrorCount, rssMemLimit);
                }
            } finally {
                PageFrameSequence.setReducerErrorHookForTesting(null);
                Unsafe.setRssMemLimit(rssMemLimit);
            }
        });
    }

    @Test
    public void testResultSlotToTopAtRssLimitKeepsCachedQueryUsable() throws Exception {
        // toTop() after the first frame's rows while the process sits at the global RSS limit. It collects that frame,
        // which closes its result slot's grown row-id list and allocates nothing, then waits for the frames dispatched
        // after it: the reducer of the next one fails to grow its own result slot at the limit, which stops the pass.
        // The next pass reads every row, and so do the next executions of the cached factory. The limit lies below the
        // usage that the collect leaves, so any allocation fails; the reducer error hook restores it.
        assertMemoryLeak(() -> {
            createMasterAndSlaveTables(engine, sqlExecutionContext);
            final String sql = String.format(FILTER_SQL, "m1000");
            final long rssMemLimit = Unsafe.getRssMemLimit();
            final AtomicInteger reducerErrorCount = new AtomicInteger();
            PageFrameSequence.setReducerErrorHookForTesting(_ -> {
                reducerErrorCount.incrementAndGet();
                Unsafe.setRssMemLimit(rssMemLimit);
            });
            try {
                if (JitUtil.isJitSupported()) {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    // the JIT filter sizes the list to the frame's 1_000 rows
                    assertToTopAtRssLimit(sql, AsyncJitFilteredRecordCursorFactory.class, 8_000, reducerErrorCount, rssMemLimit);
                }
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                // add() doubles the list from 256 to 1_024 longs for the frame's 990 matching rows
                assertToTopAtRssLimit(sql, AsyncFilteredRecordCursorFactory.class, 8_192, reducerErrorCount, rssMemLimit);
            } finally {
                PageFrameSequence.setReducerErrorHookForTesting(null);
                Unsafe.setRssMemLimit(rssMemLimit);
            }
        });
    }

    @Test
    public void testRewoundResultSlotsAllocatorCalls() throws Exception {
        // The tail collects of each pass close the result slot lists that grew past their initial capacity, so the
        // next pass, of a rewound cursor or of the next execution, grows them again from closed, and reset() has none
        // of them left to free. A list that never outgrows its initial capacity stays open between the passes and
        // costs nothing. Per used result slot and extra pass that makes a malloc() and a free() call for a JIT row-id
        // list sized to a frame of more rows than the list holds, three realloc() calls and a free() call for a list
        // that grows by doubling from closed to 1_024 longs, and a realloc() and a free() call for the horizon join's
        // list, sized once per frame. Each count below is the double difference
        // DD = [X(1_000, 5) - X(1_000, 1)] - [X(200, 5) - X(200, 1)] of an allocator call counter, where X(N, P) counts
        // the calls of the third execution of a query that reads 32 frames of N rows P times, under a CROSS JOIN for
        // P = 5. The DD cancels the calls that do not depend on both, and frames of 200 rows fit the 256-long lists.
        assertMemoryLeak(() -> {
            createMasterAndSlaveTables(engine, sqlExecutionContext);
            sqlExecutionContext.setParallelHorizonJoinEnabled(true);
            Assert.assertEquals(256, configuration.getPageFrameReduceRowIdListCapacity());
            Assert.assertEquals(32, configuration.getPageFrameReduceQueueCapacity());
            if (JitUtil.isJitSupported()) {
                assertRewoundAllocatorCalls(
                        FILTER_SQL, true, AsyncJitFilteredRecordCursorFactory.class, "Async JIT Filter", null,
                        31_990, 6_390, 0, 128, 128
                );
                // Half the master rows pass the filter, so the row ids and the 8-byte values fill the list that the
                // JIT filter sizes to the frame.
                assertRewoundAllocatorCalls(
                        WINDOW_JOIN_MASTER_FILTER_SQL, true, AsyncWindowJoinFastRecordCursorFactory.class, "Async Window Fast Join",
                        "FILTER_AND_AGGREGATE_VECT", 16_000, 3_200, 0, 128, 128
                );
            }
            assertRewoundAllocatorCalls(
                    FILTER_SQL, false, AsyncFilteredRecordCursorFactory.class, "Async Filter", null,
                    31_990, 6_390, 384, 0, 128
            );
            assertRewoundAllocatorCalls(
                    WINDOW_JOIN_SQL, false, AsyncWindowJoinFastRecordCursorFactory.class, "Async Window Fast Join", "AGGREGATE_VECT",
                    32_000, 6_400, 384, 0, 128
            );
            assertRewoundAllocatorCalls(
                    HORIZON_JOIN_SQL, false, AsyncHorizonJoinProjectionRecordCursorFactory.class, "Async Horizon Join Projection", null,
                    32_000, 6_400, 128, 0, 128
            );
        });
    }

    @Test
    public void testRewoundScansWithWorkersMatchSerial() throws Exception {
        // Workers reduce each pass of a rewound scan into the result slots whose grown lists the tail collects of the
        // previous pass closed. Every pass of every execution returns the rows of the same query without the parallel
        // operator.
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG))),
                (engine, compiler, context) -> {
                    createMasterAndSlaveTables(engine, context);
                    final BiConsumer<SqlExecutionContext, Boolean> filterSwitch = SqlExecutionContext::setParallelFilterEnabled;
                    final BiConsumer<SqlExecutionContext, Boolean> windowJoinSwitch = SqlExecutionContext::setParallelWindowJoinEnabled;
                    final BiConsumer<SqlExecutionContext, Boolean> horizonJoinSwitch = SqlExecutionContext::setParallelHorizonJoinEnabled;
                    if (JitUtil.isJitSupported()) {
                        context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                        assertRewoundScanMatchesSerial(compiler, context, FILTER_SQL, filterSwitch, "Async JIT Filter");
                        assertRewoundScanMatchesSerial(compiler, context, WINDOW_JOIN_MASTER_FILTER_SQL, windowJoinSwitch, "Async Window Fast Join");
                    }
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    assertRewoundScanMatchesSerial(compiler, context, FILTER_SQL, filterSwitch, "Async Filter");
                    assertRewoundScanMatchesSerial(compiler, context, WINDOW_JOIN_SQL, windowJoinSwitch, "Async Window Fast Join");
                    assertRewoundScanMatchesSerial(compiler, context, HORIZON_JOIN_SQL, horizonJoinSwitch, "Async Horizon Join Projection");
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testSubFrameRowsAreLazy() throws Exception {
        // Only a run of several sub-frames fills the accumulated rows, so an idle task holds no list.
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            final long expected = Long.BYTES * (configuration.getPageFrameReduceRowIdListCapacity()
                    + 2L * configuration.getPageFrameReduceColumnListCapacity());
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD);
            try {
                Assert.assertEquals(expected, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - before);
                task.clear();
                Assert.assertEquals(expected, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - before);
            } finally {
                Misc.free(task);
            }
        });
    }

    @Test
    public void testWindowJoinReexecutionGrowsResultSlotsFromInitialCapacity() throws Exception {
        // A window join reduces each master frame into a result slot's list, one aggregate value per master row
        // through ensureCapacity(). The first execution of a compiled query builds its result slots open at
        // cairo.page.frame.rowid.list.capacity longs. Closing the cursor closes them, and of() leaves them closed, so
        // every later execution grows each used slot from closed: to its initial capacity in one realloc() call, then
        // with the same doublings as the first execution. A later execution therefore makes exactly one realloc()
        // call per used slot more than the first. With capacity 0 the first execution's slots start closed too.
        // m: 32 HOUR partitions of 1_000 rows, one frame each, over the 32 result slots of the reduce queue;
        // m64: 64 partitions of 2_000 rows, two frames per slot; m256: 32 partitions of 256 rows, whose 8-byte values
        // fill a 256-long list exactly; me: no rows.
        assertMemoryLeak(() -> {
            Assert.assertEquals(32, configuration.getPageFrameReduceQueueCapacity());
            AsyncWindowJoinAtom.GROUP_BY_VALUE_USE_COMPACT_DIRECT_MAP = true;
            execute("CREATE TABLE m AS (SELECT timestamp_sequence(0, 3_600_000) ts, rnd_symbol('a','b','c','d') sym, x v, 60L w"
                    + " FROM long_sequence(32_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m64 AS (SELECT timestamp_sequence(0, 1_800_000) ts, rnd_symbol('a','b','c','d') sym, x v, 60L w"
                    + " FROM long_sequence(128_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m256 AS (SELECT timestamp_sequence(0, 14_062_500) ts, rnd_symbol('a','b','c','d') sym, x v, 60L w"
                    + " FROM long_sequence(8_192)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE me (ts TIMESTAMP, sym SYMBOL, v LONG, w LONG) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT timestamp_sequence(0, 60_000_000) ts, rnd_symbol('a','b','c','d') sym, rnd_double() price"
                    + " FROM long_sequence(1_920)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String range = " RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING";
            final String dynamicRange = " RANGE BETWEEN w::long seconds PRECEDING AND w::long seconds FOLLOWING";
            // master table, query, window join factory, reducer
            final Object[][] shapes = {
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT_PREVAILING"},
                    {"m", "SELECT m.ts, sum(s.price + m.v) FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON (m.sym = s.sym) AND s.price < 0.9" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE"},
                    {"m", "SELECT m.ts, sum(s.price + m.v) FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_PREVAILING"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON (m.sym = s.sym) AND s.price < 0.9" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_PREVAILING_JOIN_FILTERED"},
                    // 16-byte values
                    {"m", "SELECT m.ts, sum(s.price), max(s.price) FROM m WINDOW JOIN s ON (m.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_VECT_PREVAILING"},
                    {"m", "SELECT m.ts, sum(s.price + m.v) FROM m WINDOW JOIN s" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE"},
                    {"m", "SELECT m.ts, sum(s.price + m.v) FROM m WINDOW JOIN s" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_PREVAILING"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON s.price < 0.9" + range + " INCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_PREVAILING_JOIN_FILTERED"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s" + dynamicRange + " EXCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_DYNAMIC"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s" + dynamicRange + " INCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_DYNAMIC_PREVAILING"},
                    {"m", "SELECT m.ts, sum(s.price) FROM m WINDOW JOIN s ON s.price < 0.9" + dynamicRange + " INCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE_DYNAMIC_PREVAILING_JOIN_FILTERED"},
                    {"m64", "SELECT m64.ts, sum(s.price) FROM m64 WINDOW JOIN s ON (m64.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"m64", "SELECT m64.ts, sum(s.price + m64.v) FROM m64 WINDOW JOIN s" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE"},
                    {"m256", "SELECT m256.ts, sum(s.price) FROM m256 WINDOW JOIN s ON (m256.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"me", "SELECT me.ts, sum(s.price) FROM me WINDOW JOIN s ON (me.sym = s.sym)" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinFastRecordCursorFactory.class, "AGGREGATE_VECT"},
                    {"me", "SELECT me.ts, sum(s.price + me.v) FROM me WINDOW JOIN s" + range + " EXCLUDE PREVAILING",
                            AsyncWindowJoinRecordCursorFactory.class, "AGGREGATE"},
            };
            for (int initialCapacity : new int[]{0, 32, 256, 1_024}) {
                setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, initialCapacity);
                for (Object[] shape : shapes) {
                    final String master = (String) shape[0];
                    final String sql = (String) shape[1];
                    final long expectedRows;
                    final int frames;
                    switch (master) {
                        case "m" -> {
                            expectedRows = 32_000;
                            frames = 32;
                        }
                        case "m64" -> {
                            expectedRows = 128_000;
                            frames = 64;
                        }
                        case "m256" -> {
                            expectedRows = 8_192;
                            frames = 32;
                        }
                        default -> {
                            expectedRows = 0;
                            frames = 0;
                        }
                    }
                    final long expectedReallocDelta = initialCapacity > 0 ? Math.min(frames, 32) : 0;
                    final String description = "capacity " + initialCapacity + ": " + sql;
                    try (RecordCursorFactory factory = select(sql)) {
                        TestUtils.assertFactoryInTree(factory, (Class<?>) shape[2], description);
                        Assert.assertEquals(description, shape[3], getWindowJoinReducerName(factory));
                        long firstReallocCount = 0;
                        long firstChecksum = 0;
                        for (int execution = 0; execution < 4; execution++) {
                            final long reallocCountBefore = Unsafe.getReallocCount();
                            long rows = 0;
                            long checksum = 0;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                final int columnCount = factory.getMetadata().getColumnCount();
                                while (cursor.hasNext()) {
                                    rows++;
                                    checksum = 31 * checksum + record.getTimestamp(0);
                                    for (int column = 1; column < columnCount; column++) {
                                        checksum = 31 * checksum + Double.doubleToLongBits(record.getDouble(column));
                                    }
                                }
                            }
                            final long reallocCount = Unsafe.getReallocCount() - reallocCountBefore;
                            Assert.assertEquals(description + ", execution " + execution, expectedRows, rows);
                            if (execution == 0) {
                                firstReallocCount = reallocCount;
                                firstChecksum = checksum;
                            } else {
                                Assert.assertEquals(description + ", execution " + execution, firstChecksum, checksum);
                                Assert.assertEquals(
                                        description + ", realloc() calls of execution " + execution + " minus the first's",
                                        expectedReallocDelta,
                                        reallocCount - firstReallocCount
                                );
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testClearDoesNotReallocateClosedLists() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            try (PageFrameReduceTask task = new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD)) {
                // Simulate releaseMemory() by closing the lists; clear() must keep them closed.
                task.getFilteredRows().close();
                task.getDataAddresses().close();
                task.getAuxAddresses().close();
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));

                task.clear();
                Assert.assertEquals(0, task.getFilteredRows().getCapacity());
                Assert.assertEquals(0, task.getDataAddresses().getCapacity());
                Assert.assertEquals(0, task.getAuxAddresses().getCapacity());
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
            }
        });
    }

    // Runs the query over m1000 after the first frame's rows, closes the cursor at the global RSS limit, and checks
    // that the close released the table reader and that the cached factory runs again.
    private static void assertCloseAtRssLimit(String sql, Class<?> factoryClass, long slotBytes, long rssMemLimit) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            // compiled as in production, so a failure of the cursor's close() is logged, not thrown
            Assert.assertTrue(sql, factory instanceof QueryProgress);
            TestUtils.assertFactoryInTree(factory, factoryClass, sql);
            final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
            try {
                // the matching rows of the first frame, v = 11..1_000
                for (int i = 0; i < 990; i++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                // the close frees the first frame's row-id list, slotBytes
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() - slotBytes - 1);
                cursor.close();
            } finally {
                Unsafe.setRssMemLimit(rssMemLimit);
                cursor.close();
            }
            Assert.assertEquals(sql + ", busy readers", 0, engine.getBusyReaderCount());
            assertFilterRuns(factory, sql);
        }
    }

    // Collects the held task with the global RSS limit just below the usage that the collect leaves once it frees the
    // lists that it gives back, so that any allocation in the collect fails. With isGivingBack, the collect closes each
    // list that grew past its initial capacity and keeps any other list; without, it keeps every list.
    private static void assertCollect(
            PageFrameSequence<?> sequence,
            long cursor,
            PageFrameReduceTask slot,
            long[] capacities,
            long[] initialCapacities,
            boolean isGivingBack,
            long rssMemLimit,
            String description
    ) {
        final ObjList<DirectLongList> lists = getLists(slot);
        long givenBackBytes = 0;
        int givenBackCount = 0;
        for (int i = 0; i < 3; i++) {
            Assert.assertEquals(description + ", " + getListName(i) + " before collect()", capacities[i], lists.getQuick(i).getCapacity());
            if (isGivingBack && capacities[i] > initialCapacities[i]) {
                givenBackBytes += capacities[i] * Long.BYTES;
                givenBackCount++;
            }
        }
        final long mallocCount = Unsafe.getMallocCount();
        final long reallocCount = Unsafe.getReallocCount();
        final long freeCount = Unsafe.getFreeCount();
        final long tagMemory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() - givenBackBytes - 1);
        try {
            sequence.collect(cursor, false);
        } finally {
            Unsafe.setRssMemLimit(rssMemLimit);
        }
        Assert.assertEquals(description + ", malloc() calls", 0, Unsafe.getMallocCount() - mallocCount);
        Assert.assertEquals(description + ", realloc() calls", 0, Unsafe.getReallocCount() - reallocCount);
        Assert.assertEquals(description + ", free() calls", givenBackCount, Unsafe.getFreeCount() - freeCount);
        Assert.assertEquals(description + ", freed bytes", givenBackBytes, tagMemory - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        for (int i = 0; i < 3; i++) {
            final long expectedCapacity = isGivingBack && capacities[i] > initialCapacities[i] ? 0 : capacities[i];
            Assert.assertEquals(description + ", " + getListName(i) + " after collect()", expectedCapacity, lists.getQuick(i).getCapacity());
        }
    }

    // Reads the query's rows up to the end of the first frame, then calls hasNext() with the global RSS limit at the
    // usage that the collect of the first frame leaves once it frees slotBytes. The reducer of the next frame fails to
    // grow its result slot, and the hook restores the limit. Checks the error, that the cursor released the table
    // reader, and that the cached factory runs again: a filter over m1000 returns v = 11..32_000, a join the rows of
    // its serial factory.
    private static void assertCollectAtRssLimit(
            String sql,
            Class<?> factoryClass,
            @Nullable RecordCursorFactory serialFactory,
            int frameRowCount,
            long slotBytes,
            @Nullable String failedAllocation,
            AtomicInteger reducerErrorCount,
            long rssMemLimit
    ) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            // compiled as in production, so a failure of the cursor's close() is logged, not thrown
            Assert.assertTrue(sql, factory instanceof QueryProgress);
            TestUtils.assertFactoryInTree(factory, factoryClass, sql);
            reducerErrorCount.set(0);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (int i = 0; i < frameRowCount; i++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() - slotBytes);
                try {
                    cursor.hasNext();
                    Assert.fail(sql + ": hasNext() returned at the RSS limit");
                } catch (CairoException e) {
                    Assert.assertTrue(sql, e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "global RSS memory limit exceeded");
                    if (failedAllocation != null) {
                        TestUtils.assertContains(e.getFlyweightMessage(), failedAllocation);
                    }
                } finally {
                    Unsafe.setRssMemLimit(rssMemLimit);
                }
            }
            Assert.assertEquals(sql + ", reducer errors", 1, reducerErrorCount.get());
            Assert.assertEquals(sql + ", busy readers", 0, engine.getBusyReaderCount());
            if (serialFactory != null) {
                assertRunsMatchSerial(factory, serialFactory, sqlExecutionContext);
            } else {
                assertFilterRuns(factory, sql);
            }
        }
    }

    // v > 10 over m1000's v = 1..32_000: 31_990 rows, which sum to 32_000 * 32_001 / 2 - 55.
    private static void assertFilterRows(RecordCursor cursor, String description) {
        final Record record = cursor.getRecord();
        long rowCount = 0;
        long sum = 0;
        while (cursor.hasNext()) {
            rowCount++;
            sum += record.getLong(0);
        }
        Assert.assertEquals(description + ", rows", 31_990, rowCount);
        Assert.assertEquals(description + ", sum(v)", 512_015_945, sum);
    }

    private static void assertFilterRuns(RecordCursorFactory factory, String description) throws SqlException {
        for (int execution = 0; execution < 2; execution++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertFilterRows(cursor, description + ", execution " + execution);
            }
        }
    }

    private static void assertQueueTasksAtCapacities(RingQueue<PageFrameReduceTask> queue, long[] capacities, String description) {
        for (int j = 0, n = queue.getCycle(); j < n; j++) {
            final ObjList<DirectLongList> lists = getLists(queue.get(j));
            for (int i = 0; i < 3; i++) {
                Assert.assertEquals(description + ", queue task " + j + ", " + getListName(i), capacities[i], lists.getQuick(i).getCapacity());
            }
        }
    }

    // reset() closes the lists that the collects left open, openListBytes in all, and leaves the result slots holding
    // no memory.
    private static void assertResetClosesSlotLists(
            PageFrameSequence<?> sequence,
            ObjList<PageFrameReduceTask> slots,
            long openListBytes,
            long tagMemoryBeforeFirstRun,
            String description
    ) {
        final long tagMemory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
        sequence.reset();
        Assert.assertEquals(description + ", bytes that reset() frees", openListBytes, tagMemory - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
        for (int slot = 0, n = slots.size(); slot < n; slot++) {
            final ObjList<DirectLongList> lists = getLists(slots.getQuick(slot));
            for (int i = 0; i < 3; i++) {
                Assert.assertEquals(description + ", slot " + slot + ", " + getListName(i) + " after reset()", 0, lists.getQuick(i).getCapacity());
            }
        }
        Assert.assertEquals(description + ", result slot memory after reset()", tagMemoryBeforeFirstRun, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
    }

    // Runs the six tasks of six_frames three times over one sequence: with the result slots that the first run creates,
    // with the slots that reset() closed, and abandoned after the first task, so that await() collects every task by
    // force.
    private static void assertResultSlotCollects(int rowIdListCapacity, int columnListCapacity, long rssMemLimit) throws SqlException {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, rowIdListCapacity);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_COLUMN_LIST_CAPACITY, columnListCapacity);
        Assert.assertEquals(rowIdListCapacity, configuration.getPageFrameReduceRowIdListCapacity());
        Assert.assertEquals(columnListCapacity, configuration.getPageFrameReduceColumnListCapacity());
        final long[] initialCapacities = {rowIdListCapacity, columnListCapacity, columnListCapacity};
        final LongList rowIdCapacities = getCapacityClasses(rowIdListCapacity);
        final LongList columnCapacities = getCapacityClasses(columnListCapacity);
        final long[][] taskCapacities = new long[6][];
        // the lists that the collects leave open, at or below their initial capacity
        long openListBytes = 0;
        for (int taskIndex = 0; taskIndex < 6; taskIndex++) {
            taskCapacities[taskIndex] = new long[]{
                    rowIdCapacities.getQuick(taskIndex % rowIdCapacities.size()),
                    columnCapacities.getQuick((taskIndex + 1) % columnCapacities.size()),
                    columnCapacities.getQuick((taskIndex + 2) % columnCapacities.size())
            };
            for (int i = 0; i < 3; i++) {
                if (taskCapacities[taskIndex][i] <= initialCapacities[i]) {
                    openListBytes += taskCapacities[taskIndex][i] * Long.BYTES;
                }
            }
        }
        final String description = "initial capacities " + rowIdListCapacity + '/' + columnListCapacity;
        final long tagMemoryBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
        final ObjList<PageFrameReduceTask> slots = new ObjList<>();
        try (
                PageFrameSequence<StatefulAtom> sequence = newListCapacitySequence(taskCapacities, new LongList());
                RecordCursorFactory factory = select("six_frames")
        ) {
            for (int execution = 0; execution < 2; execution++) {
                final String executionDescription = description + ", execution " + execution;
                sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(6, sequence.getTaskCount());
                for (int taskIndex = 0; taskIndex < 6; taskIndex++) {
                    final long cursor = sequence.next();
                    Assert.assertEquals(executionDescription, taskIndex, cursor);
                    final PageFrameReduceTask slot = sequence.getTask(cursor);
                    if (execution == 0) {
                        slots.add(slot);
                    } else {
                        Assert.assertSame(executionDescription, slots.getQuick(taskIndex), slot);
                    }
                    assertCollect(
                            sequence,
                            cursor,
                            slot,
                            taskCapacities[taskIndex],
                            initialCapacities,
                            true,
                            rssMemLimit,
                            executionDescription + ", task " + taskIndex
                    );
                }
                sequence.await();
                assertResetClosesSlotLists(sequence, slots, openListBytes, tagMemoryBefore, executionDescription);
            }

            final String abandonedDescription = description + ", abandoned execution";
            sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
            sequence.prepareForDispatch();
            Assert.assertEquals(abandonedDescription, 0, sequence.next());
            Assert.assertSame(abandonedDescription, slots.getQuick(0), sequence.getTask(0));
            sequence.await();
            for (int taskIndex = 0; taskIndex < 6; taskIndex++) {
                final ObjList<DirectLongList> lists = getLists(slots.getQuick(taskIndex));
                for (int i = 0; i < 3; i++) {
                    final long capacity = taskCapacities[taskIndex][i];
                    Assert.assertEquals(
                            abandonedDescription + ", task " + taskIndex + ", " + getListName(i) + " after await()",
                            capacity > initialCapacities[i] ? 0 : capacity,
                            lists.getQuick(i).getCapacity()
                    );
                }
            }
            assertResetClosesSlotLists(sequence, slots, openListBytes, tagMemoryBefore, abandonedDescription);
        }
    }

    // Only the last 32 tasks of a pass, one per result slot, give back their grown lists: each of the first eight tasks
    // leaves its result slot's row-id list grown for the slot's next task.
    private static void assertResultSlotTailCollects(long rssMemLimit) throws SqlException {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, 256);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_COLUMN_LIST_CAPACITY, 16);
        final long[] initialCapacities = {256, 16, 16};
        final long[][] taskCapacities = new long[40][];
        for (int taskIndex = 0; taskIndex < 40; taskIndex++) {
            taskCapacities[taskIndex] = new long[]{1_024, 16, 16};
        }
        final LongList foundRowIdCapacities = new LongList();
        final long tagMemoryBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
        final ObjList<PageFrameReduceTask> slots = new ObjList<>();
        try (
                PageFrameSequence<StatefulAtom> sequence = newListCapacitySequence(taskCapacities, foundRowIdCapacities);
                RecordCursorFactory factory = select("forty_frames")
        ) {
            sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
            sequence.prepareForDispatch();
            Assert.assertEquals(40, sequence.getTaskCount());
            for (int taskIndex = 0; taskIndex < 40; taskIndex++) {
                final long cursor = sequence.next();
                Assert.assertEquals(taskIndex, cursor);
                final PageFrameReduceTask slot = sequence.getTask(cursor);
                if (taskIndex < 32) {
                    slots.add(slot);
                } else {
                    Assert.assertSame("task " + taskIndex, slots.getQuick(taskIndex - 32), slot);
                }
                assertCollect(sequence, cursor, slot, taskCapacities[taskIndex], initialCapacities, taskIndex >= 8, rssMemLimit, "task " + taskIndex + " of 40");
            }
            // tasks 32..39 found the row-id lists that tasks 0..7 left grown
            final LongList expectedFoundRowIdCapacities = new LongList();
            for (int taskIndex = 0; taskIndex < 40; taskIndex++) {
                expectedFoundRowIdCapacities.add(taskIndex < 32 ? 256 : 1_024);
            }
            Assert.assertEquals(expectedFoundRowIdCapacities.toString(), foundRowIdCapacities.toString());
            sequence.await();
            // each slot keeps its two 16-long column-address lists
            assertResetClosesSlotLists(sequence, slots, 32 * 2 * 16 * Long.BYTES, tagMemoryBefore, "40 tasks");
        }
    }

    // Counts the allocator calls of the third execution of the query over 32 frames of 1_000 and of 200 rows, read once
    // and five times under a CROSS JOIN, and checks the double difference of each counter.
    private static void assertRewoundAllocatorCalls(
            String sqlTemplate,
            boolean isJit,
            Class<?> factoryClass,
            String planNode,
            @Nullable String reducerName,
            long passRowCount1000,
            long passRowCount200,
            long expectedReallocDd,
            long expectedMallocDd,
            long expectedFreeDd
    ) throws SqlException {
        sqlExecutionContext.setJitMode(isJit ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
        // realloc(), malloc() and free() calls of (N, P) = (1_000, 1), (1_000, 5), (200, 1) and (200, 5)
        final long[][] calls = new long[4][];
        int k = 0;
        for (String table : new String[]{"m1000", "m200"}) {
            final long passRowCount = "m1000".equals(table) ? passRowCount1000 : passRowCount200;
            for (int passCount : new int[]{1, 5}) {
                final String shapeSql = String.format(sqlTemplate, table);
                final String sql = passCount == 1 ? shapeSql : String.format(CROSS_JOIN_SQL, shapeSql);
                printSql("EXPLAIN " + sql);
                TestUtils.assertContains(sink, planNode);
                if (passCount > 1) {
                    TestUtils.assertContains(sink, "Cross Join");
                }
                try (RecordCursorFactory factory = select(sql)) {
                    if (passCount == 1) {
                        TestUtils.assertFactoryInTree(factory, factoryClass, sql);
                        if (reducerName != null) {
                            Assert.assertEquals(sql, reducerName, getWindowJoinReducerName(factory));
                        }
                    }
                    for (int execution = 0; execution < 3; execution++) {
                        final long reallocCount = Unsafe.getReallocCount();
                        final long mallocCount = Unsafe.getMallocCount();
                        final long freeCount = Unsafe.getFreeCount();
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                        }
                        calls[k] = new long[]{
                                Unsafe.getReallocCount() - reallocCount,
                                Unsafe.getMallocCount() - mallocCount,
                                Unsafe.getFreeCount() - freeCount
                        };
                        Assert.assertEquals(sql + ", execution " + execution, passCount * passRowCount, rowCount);
                    }
                }
                k++;
            }
        }
        final String description = String.format(sqlTemplate, "m") + (isJit ? ", JIT" : ", no JIT");
        Assert.assertEquals(description + ", realloc() calls DD", expectedReallocDd, (calls[1][0] - calls[0][0]) - (calls[3][0] - calls[2][0]));
        Assert.assertEquals(description + ", malloc() calls DD", expectedMallocDd, (calls[1][1] - calls[0][1]) - (calls[3][1] - calls[2][1]));
        Assert.assertEquals(description + ", free() calls DD", expectedFreeDd, (calls[1][2] - calls[0][2]) - (calls[3][2] - calls[2][2]));
    }

    // Executes the query over m1000 five times under the CROSS JOIN, twice, each time with the rows of the same query
    // compiled without the parallel operator.
    private static void assertRewoundScanMatchesSerial(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sqlTemplate,
            BiConsumer<SqlExecutionContext, Boolean> parallelSwitch,
            String planNode
    ) throws SqlException {
        final String sql = String.format(CROSS_JOIN_SQL, String.format(sqlTemplate, "m1000"));
        final StringSink plan = new StringSink();
        parallelSwitch.accept(context, false);
        try (RecordCursorFactory serialFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            TestUtils.assertNotContains(plan, planNode);
            parallelSwitch.accept(context, true);
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, planNode);
            TestUtils.assertContains(plan, "Cross Join");
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                assertRunsMatchSerial(factory, serialFactory, context);
            }
        }
    }

    // Each of two executions of the factory returns the rows of the serial factory.
    private static void assertRunsMatchSerial(RecordCursorFactory factory, RecordCursorFactory serialFactory, SqlExecutionContext context) throws SqlException {
        for (int execution = 0; execution < 2; execution++) {
            try (
                    RecordCursor expected = serialFactory.getCursor(context);
                    RecordCursor actual = factory.getCursor(context)
            ) {
                TestUtils.assertEquals(expected, serialFactory.getMetadata(), actual, factory.getMetadata(), false);
            }
        }
    }

    // Runs the toTop() leg: reads the first frame's rows, calls toTop() at the global RSS limit, reads every row of the
    // next pass, and checks that the cursor released the table reader and that the cached factory runs again.
    private static void assertToTopAtRssLimit(
            String sql,
            Class<?> factoryClass,
            long slotBytes,
            AtomicInteger reducerErrorCount,
            long rssMemLimit
    ) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertTrue(sql, factory instanceof QueryProgress);
            TestUtils.assertFactoryInTree(factory, factoryClass, sql);
            reducerErrorCount.set(0);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                // the matching rows of the first frame, v = 11..1_000
                for (int i = 0; i < 990; i++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                // toTop() collects the first frame, which frees its row-id list, slotBytes
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() - slotBytes - 1);
                try {
                    cursor.toTop();
                } finally {
                    Unsafe.setRssMemLimit(rssMemLimit);
                }
                // the reducer of the second frame failed at the limit
                Assert.assertEquals(sql + ", reducer errors", 1, reducerErrorCount.get());
                assertFilterRows(cursor, sql + ", after toTop()");
            }
            Assert.assertEquals(sql + ", busy readers", 0, engine.getBusyReaderCount());
            assertFilterRuns(factory, sql);
        }
    }

    // m1000 and m200: 32 HOUR partitions of 1_000 and 200 rows, one page frame each, with v = 1, 2, ... and b = 0 on
    // every other row. s: the slave of the window and horizon joins, a row a minute over the same 32 hours.
    private static void createMasterAndSlaveTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE m1000 AS (SELECT timestamp_sequence(0, 3_600_000) ts, rnd_symbol('a','b','c','d') sym, x v, x % 2 b"
                + " FROM long_sequence(32_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE m200 AS (SELECT timestamp_sequence(0, 18_000_000) ts, rnd_symbol('a','b','c','d') sym, x v, x % 2 b"
                + " FROM long_sequence(6_400)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE s AS (SELECT timestamp_sequence(0, 60_000_000) ts, rnd_symbol('a','b','c','d') sym, rnd_double() price"
                + " FROM long_sequence(1_920)) TIMESTAMP(ts) PARTITION BY HOUR", context);
    }

    // The capacities, in longs, that the reducer gives a list of initial capacity I: 0 (closed), 1, I - 1, I, I + 1 and
    // 4I, each once.
    private static LongList getCapacityClasses(long initialCapacity) {
        final LongList capacities = new LongList();
        for (long capacity : new long[]{0, 1, initialCapacity - 1, initialCapacity, initialCapacity + 1, 4 * initialCapacity}) {
            if (capacity >= 0 && capacities.indexOf(capacity) < 0) {
                capacities.add(capacity);
            }
        }
        return capacities;
    }

    private static String getListName(int list) {
        return switch (list) {
            case 0 -> "filtered rows";
            case 1 -> "data addresses";
            default -> "aux addresses";
        };
    }

    private static ObjList<DirectLongList> getLists(PageFrameReduceTask task) {
        final ObjList<DirectLongList> lists = new ObjList<>();
        lists.add(task.getFilteredRows());
        lists.add(task.getDataAddresses());
        lists.add(task.getAuxAddresses());
        return lists;
    }

    private static String getWindowJoinReducerName(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncWindowJoinFastRecordCursorFactory fast) {
                return fast.getReducerName();
            }
            if (f instanceof AsyncWindowJoinRecordCursorFactory general) {
                return general.getReducerName();
            }
            if (f.getBaseFactory() == f) {
                break;
            }
        }
        throw new AssertionError("no async window join in the factory tree");
    }

    // A sequence of filter tasks whose reducer sets the lists of its task to the capacities, in longs, of the task's
    // row: filtered rows, data addresses and aux addresses, where 0 closes the list. It records the capacity at which
    // it found each task's row-id list.
    private static PageFrameSequence<StatefulAtom> newListCapacitySequence(long[][] taskCapacities, LongList foundRowIdCapacities) {
        return new PageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                new StatefulAtom() {
                },
                (_, _, task, _, _) -> {
                    final long[] capacities = taskCapacities[task.getTaskIndex()];
                    foundRowIdCapacities.extendAndSet(task.getTaskIndex(), task.getFilteredRows().getCapacity());
                    setListCapacity(task.getFilteredRows(), capacities[0]);
                    setListCapacity(task.getDataAddresses(), capacities[1]);
                    setListCapacity(task.getAuxAddresses(), capacities[2]);
                },
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                4,
                PageFrameReduceTask.TYPE_FILTER
        );
    }

    private static void setListCapacity(DirectLongList list, long capacity) {
        if (capacity > 0) {
            list.setCapacityDiscard(capacity);
        } else {
            list.close();
        }
    }
}
