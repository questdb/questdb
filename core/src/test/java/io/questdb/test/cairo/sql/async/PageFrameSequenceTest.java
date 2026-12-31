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

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.AdaptiveWorkStealingStrategy;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class PageFrameSequenceTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        // Exercises legacy PageFrameSequence and AsyncFilteredRecordCursorFactory directly.
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, QueryEngine.LEGACY.getName());
        super.setUp();
    }

    @Test
    public void testCompletionTrackedOwnerStealsBesideIdleWorkersAtOnce() throws Exception {
        // No worker takes a task, so none is in flight and the owner reduces each task itself. Four workers at a
        // threshold of one select AdaptiveWorkStealingStrategy, whose shouldSteal() yields and spins for an idle
        // worker to pick a task up before it lets the owner steal, and lets it steal only if none did. The owner of a
        // completion-tracked sequence asks shouldStealNow() instead, which answers at once, and never shouldSteal().
        final AtomicInteger waitingDecisionCount = new AtomicInteger();
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                Assert.assertTrue(super.getWorkStealingStrategy(configuration, workerCount, atom) instanceof AdaptiveWorkStealingStrategy);
                return new AdaptiveWorkStealingStrategy(
                        configuration.getSqlParallelWorkStealingThreshold(),
                        configuration.getSqlParallelWorkStealingSpinTimeout()
                ) {
                    @Override
                    public boolean shouldSteal(int finishedCount) {
                        waitingDecisionCount.incrementAndGet();
                        return super.shouldSteal(finishedCount);
                    }
                };
            }
        };
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        assertMemoryLeak(() -> {
            // four daily partitions, so four page frames
            execute("""
                    CREATE TABLE idle_workers AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(4)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final Thread owner = Thread.currentThread();
            final AtomicInteger ownerReduceCount = new AtomicInteger();
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, _, _, _) -> {
                        if (Thread.currentThread() == owner) {
                            ownerReduceCount.incrementAndGet();
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4,
                    PageFrameReduceTask.TYPE_FILTER
            );
            try (RecordCursorFactory factory = select("idle_workers")) {
                sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                sequence.prepareForDispatch();
                Assert.assertEquals(4, sequence.getTaskCount());
                for (int i = 0; i < 4; i++) {
                    // The dispatch limit of two keeps tasks to publish while the owner waits for the first ones.
                    final long cursor = sequence.next(2, false);
                    Assert.assertEquals(i, cursor);
                    sequence.collect(cursor, false);
                }
                Assert.assertEquals(4, ownerReduceCount.get());
                Assert.assertEquals("the owner asked the strategy to wait for an idle worker", 0, waitingDecisionCount.get());
                sequence.await();
            } finally {
                Misc.free(sequence);
            }
        });
    }

    @Test
    public void testOwnerConsultsStrategyBeforeStealingOwnFrame() throws Exception {
        // No worker pool consumes the reduce queue, so the owner publishes each frame and then
        // steals it back in the gang-steal loop of dispatch. A strategy that gates the owner on a
        // worker, such as SlotGatedWorkStealingStrategy, can hold it back only if the loop calls
        // onBeforeDirectSteal() before each steal.
        final AtomicInteger directStealCount = new AtomicInteger();
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return new AdaptiveWorkStealingStrategy(
                        configuration.getSqlParallelWorkStealingThreshold(),
                        configuration.getSqlParallelWorkStealingSpinTimeout()
                ) {
                    @Override
                    public void onBeforeDirectSteal() {
                        directStealCount.incrementAndGet();
                    }
                };
            }
        };
        assertMemoryLeak(() -> {
            // two daily partitions, so two page frames
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, timestamp_sequence(0, 43_200_000_000) ts
                        FROM long_sequence(4)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE x % 2 = 0")) {
                TestUtils.assertFactoryInTree(factory, AsyncFilteredRecordCursorFactory.class);
                for (int i = 0; i < 2; i++) {
                    directStealCount.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rowCount = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(0, cursor.getRecord().getLong(0) % 2);
                            rowCount++;
                        }
                        Assert.assertEquals(2, rowCount);
                    }
                    Assert.assertEquals("execution " + i, 2, directStealCount.get());
                }
            }
        });
    }

    @Test
    public void testOwnerCountsCollectedTasksAsFinished() throws Exception {
        assertOwnerCountsFinishedTasks();
    }

    @Test
    public void testUpcomingAverageFrameRowCount() throws Exception {
        assertMemoryLeak(() -> {
            // Day 0 has 1 row (simulating a tiny leading frame/column top), days 1..5 have 100 rows each.
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00.000000Z')");
            for (int day = 2; day <= 6; day++) {
                execute("INSERT INTO t SELECT x, dateadd('s', x::INT, '2024-01-0" + day + "T00:00:00.000000Z'::TIMESTAMP) FROM long_sequence(100)");
            }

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
            try (RecordCursorFactory factory = select("t")) {
                sequence.of(factory, sqlExecutionContext, null, PartitionFrameCursorFactory.ORDER_ASC);
                // Before prepareForDispatch(), no tasks are listed yet.
                Assert.assertEquals(0, sequence.getUpcomingAverageFrameRowCount(4));

                sequence.prepareForDispatch();
                Assert.assertEquals(6, sequence.getTaskCount());
                // Window size floors at 4 tasks so a single 1-row leading frame averages with the next 3: (1 + 300) / 4 = 75.
                Assert.assertEquals(75, sequence.getUpcomingAverageFrameRowCount(1));
                Assert.assertEquals(75, sequence.getUpcomingAverageFrameRowCount(0));
                Assert.assertEquals(75, sequence.getUpcomingAverageFrameRowCount(-5));
                Assert.assertEquals(75, sequence.getUpcomingAverageFrameRowCount(4));
                // Window size clamps at 32 tasks without overflowing Integer.MAX_VALUE: (1 + 500) / 6 = 83.
                Assert.assertEquals(83, sequence.getUpcomingAverageFrameRowCount(Integer.MAX_VALUE));

                // Dispatching task 0 advances dispatchStartTaskIndex past the 1-row partition; remaining tasks have 100 rows each.
                final long cursor0 = sequence.next(1, false);
                Assert.assertEquals(0, cursor0);
                Assert.assertEquals(100, sequence.getUpcomingAverageFrameRowCount(1));
                sequence.collect(cursor0, false);

                // Drain remaining 5 tasks; once dispatchStartTaskIndex == taskCount, average returns 0.
                for (int i = 1; i < 6; i++) {
                    final long c = sequence.next(1, false);
                    Assert.assertEquals(i, c);
                    sequence.collect(c, false);
                }
                Assert.assertEquals(0, sequence.getUpcomingAverageFrameRowCount(4));

                // toTop() resets dispatchStartTaskIndex to 0.
                sequence.toTop();
                Assert.assertEquals(75, sequence.getUpcomingAverageFrameRowCount(1));
                sequence.await();
            } finally {
                Misc.free(sequence);
            }
        });
    }

    // A worker holds task 0 while another reduces task 1, so one task is reduced and none collected when the owner of
    // a sequence with a collect subscriber, short of dispatch room, asks the strategy whether to steal: it counts only
    // the collected tasks as finished. A completion-tracked owner never asks, see
    // testCompletionTrackedOwnerStealsBesideIdleWorkersAtOnce().
    private void assertOwnerCountsFinishedTasks() throws Exception {
        final IntList finishedCounts = new IntList();
        final AtomicBoolean isStealAllowed = new AtomicBoolean();
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return new WorkStealingStrategy() {
                    @Override
                    public WorkStealingStrategy of(AtomicInteger startedCounter) {
                        return this;
                    }

                    @Override
                    public boolean shouldSteal(int finishedCount) {
                        finishedCounts.add(finishedCount);
                        return isStealAllowed.get();
                    }
                };
            }
        };
        assertMemoryLeak(() -> {
            // four daily partitions, so four page frames
            execute("""
                    CREATE TABLE finished_count AS (
                        SELECT x, timestamp_sequence(0, 86_400_000_000) ts
                        FROM long_sequence(4)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final CountDownLatch isTaskHeld = new CountDownLatch(1);
            final CountDownLatch isTaskReleased = new CountDownLatch(1);
            final PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    engine.getMessageBus(),
                    new StatefulAtom() {
                    },
                    (_, _, task, _, _) -> {
                        if (task.getFrameIndex() == 0) {
                            isTaskHeld.countDown();
                            try {
                                Assert.assertTrue(isTaskReleased.await(20, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    },
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                    4,
                    PageFrameReduceTask.TYPE_FILTER
            );
            final PageFrameMemoryRecord heldRecord = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            final SqlExecutionCircuitBreakerWrapper heldCircuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                    engine,
                    configuration.getCircuitBreakerConfiguration()
            );
            final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
            Thread worker = null;
            try (RecordCursorFactory factory = select("finished_count")) {
                sequence.of(
                        factory,
                        sqlExecutionContext,
                        new SCSequence(),
                        PartitionFrameCursorFactory.ORDER_ASC
                );
                sequence.prepareForDispatch();
                Assert.assertEquals(4, sequence.getTaskCount());
                final int shard = sequence.getShard();
                final RingQueue<PageFrameReduceTask> queue = engine.getMessageBus().getPageFrameReduceQueue(shard);
                final MCSequence subSeq = engine.getMessageBus().getPageFrameReduceSubSeq(shard);

                // The owner publishes tasks 0 and 1, the dispatch limit, and holds back from them.
                Assert.assertEquals(-1, sequence.next(2, false));
                worker = new Thread(() -> {
                    try {
                        PageFrameReduceJob.consumeQueue(queue, subSeq, heldRecord, heldCircuitBreaker, null);
                    } catch (Throwable th) {
                        workerFailure.set(th);
                    }
                });
                worker.start();
                Assert.assertTrue(isTaskHeld.await(20, TimeUnit.SECONDS));
                Assert.assertFalse(PageFrameReduceJob.consumeQueue(queue, subSeq, record, circuitBreaker, null));
                Assert.assertEquals(1, sequence.getReducedTaskCount());

                finishedCounts.clear();
                Assert.assertEquals(-1, sequence.next(2, false));
                Assert.assertEquals("[0]", finishedCounts.toString());

                isTaskReleased.countDown();
                worker.join();
                Assert.assertNull(workerFailure.get());
                // With one task in flight at most, the owner asks once more, for task 2, and the strategy now lets it
                // steal: both owners count two tasks finished by then.
                finishedCounts.clear();
                isStealAllowed.set(true);
                for (int i = 0; i < 4; i++) {
                    final long cursor = sequence.next(1, false);
                    Assert.assertTrue(cursor > -1);
                    sequence.collect(cursor, false);
                }
                Assert.assertEquals("[2]", finishedCounts.toString());
                sequence.await();
            } finally {
                isTaskReleased.countDown();
                if (worker != null) {
                    worker.join();
                }
                Misc.free(sequence);
                Misc.free(heldRecord);
                Misc.free(record);
                Misc.free(heldCircuitBreaker);
                Misc.free(circuitBreaker);
            }
        });
    }
}
