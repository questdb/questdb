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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AdaptiveWorkStealingStrategy;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class PageFrameSequenceTest extends AbstractCairoTest {
    // The probe table of the dispatchAhead() tests: 40 rows in one partition, ten frames of four rows,
    // whose frame f holds v from 4 * f + 1 to 4 * f + 4.
    private static final int AHEAD_FRAME_COUNT = 10;
    private static final int AHEAD_FRAME_ROWS = 4;
    private static final Log LOG = LogFactory.getLog(PageFrameSequenceTest.class);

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
    public void testCursorOverloadClosesTheCursorOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            createFramesTable();
            // The atom fails to initialize: as a stale table reference, which the sequence passes on
            // as is, and as any other failure, which it logs first.
            final AtomicReference<Supplier<RuntimeException>> initFailure = new AtomicReference<>();
            final StatefulAtom atom = new StatefulAtom() {
                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                    final Supplier<RuntimeException> failure = initFailure.get();
                    if (failure != null) {
                        throw failure.get();
                    }
                }
            };
            final SCSequence collectSubSeq = new SCSequence();
            try (
                    RecordCursorFactory factory = select("t");
                    PageFrameSequence<StatefulAtom> sequence = newFrameSequence(atom)
            ) {
                for (boolean isStaleReference : new boolean[]{true, false}) {
                    initFailure.set(isStaleReference
                            ? () -> TableReferenceOutOfDateException.of("t")
                            : () -> CairoException.nonCritical().put("injected init failure"));
                    final PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, ORDER_ASC);
                    Assert.assertEquals(1, engine.getBusyReaderCount());
                    final RuntimeException error = Assert.assertThrows(
                            RuntimeException.class,
                            () -> sequence.of(cursor, factory.getMetadata(), sqlExecutionContext, collectSubSeq)
                    );
                    Assert.assertEquals(isStaleReference, error instanceof TableReferenceOutOfDateException);
                    TestUtils.assertEquals(
                            isStaleReference
                                    ? "cached query plan cannot be used because table schema has changed [table=t]"
                                    : "injected init failure",
                            ((FlyweightMessageContainer) error).getFlyweightMessage()
                    );
                    // The sequence adopted the cursor, so the failure closed it and released its reader.
                    Assert.assertNull(sequence.getSymbolTableSource());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    sequence.reset();
                }

                // The sequence binds to the next cursor it is handed.
                initFailure.set(null);
                final StringSink frames = new StringSink();
                final StringSink rows = new StringSink();
                readFrames(sequence, factory, ORDER_ASC, true, collectSubSeq, null, frames, rows);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                TestUtils.assertEquals(queryRows("t"), rows);
            }
        });
    }

    @Test
    public void testCursorOverloadReadsTheFactoryOverloadFrames() throws Exception {
        assertMemoryLeak(() -> {
            createFramesTable();
            // Frames of seven rows at most, so that the native partitions split into many frames.
            sqlExecutionContext.changePageFrameSizes(7, 7);
            try (RecordCursorFactory factory = select("t")) {
                for (int order : new int[]{ORDER_ASC, ORDER_DESC}) {
                    final AtomicReference<SymbolTableSource> initSource = new AtomicReference<>();
                    final StatefulAtom atom = new StatefulAtom() {
                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            initSource.set(symbolTableSource);
                        }
                    };
                    final SCSequence collectSubSeq = new SCSequence();
                    try (PageFrameSequence<StatefulAtom> sequence = newFrameSequence(atom)) {
                        final StringSink factoryFrames = new StringSink();
                        final StringSink factoryRows = new StringSink();
                        readFrames(sequence, factory, order, false, collectSubSeq, initSource, factoryFrames, factoryRows);
                        final StringSink cursorFrames = new StringSink();
                        final StringSink cursorRows = new StringSink();
                        readFrames(sequence, factory, order, true, collectSubSeq, initSource, cursorFrames, cursorRows);
                        // Both overloads dispatch the same frames, with the same rows, in the same order.
                        TestUtils.assertEquals(factoryFrames, cursorFrames);
                        TestUtils.assertEquals(factoryRows, cursorRows);
                        // Their rows, in scan order, are the table's rows in the scan's order.
                        TestUtils.assertEquals(queryRows(order == ORDER_ASC ? "t" : "t ORDER BY ts DESC"), cursorRows);
                        // Two Parquet partitions of one row group each, and three native ones of
                        // 60 rows, each split into several frames.
                        Assert.assertEquals(2, count(cursorFrames, "parquet=true"));
                        Assert.assertTrue(cursorFrames.toString(), count(cursorFrames, "parquet=false") > 3);
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testCompletionTrackedDispatchAheadOnFullQueueReturnsWithoutStealing() throws Exception {
        // A completion-tracked sequence holding frame 0 over a 4-slot shard saturated with 4 foreign
        // tasks: dispatchStartTaskIndex - collectedTaskCount (1 - 0) < limit (4), so dispatchAhead(4)
        // reaches publishTask() == false and returns without incrementing dispatched frames or running
        // a task on the owner. Draining the foreign tasks lets next() finish the remaining frames.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (db, compiler, context) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(4, db.getConfiguration().getPageFrameReduceQueueCapacity());
            createAheadFramesTable(db, context);
            final AtomicInteger ownerRuns = new AtomicInteger();
            final AtomicInteger foreignRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = compiler.compile("f", context).getRecordCursorFactory();
                    RecordCursorFactory foreignFactory = compiler.compile("f", context).getRecordCursorFactory();
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(db, ownerRuns);
                    PageFrameSequence<StatefulAtom> foreign = newAheadFrameSequence(db, foreignRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                sequence.of(factory, context, null, ORDER_ASC);
                foreign.of(foreignFactory, context, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    foreign.prepareForDispatch();
                    Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getFrameCount());
                    final long cursor = nextFrame(sequence, 1, record, 0);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());

                    // Publish 4 foreign tasks to fill shard 0's 4-slot reduce queue.
                    foreign.dispatchAhead(4);
                    Assert.assertEquals(4, foreign.getDispatchedFrameCount());
                    Assert.assertEquals(0, foreignRuns.get());

                    // The window allows 3 more frames, but the queue is full: dispatchAhead(4)
                    // publishes nothing and steals nothing.
                    sequence.dispatchAhead(4);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());
                    Assert.assertTrue(sequence.isActive());

                    // Drain the foreign tasks to free the shard queue.
                    for (int f = 0; f < 4; f++) {
                        foreign.collect(nextFrame(foreign, 1, record, f), false);
                    }
                    foreign.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                    foreign.await();
                    foreign.reset();

                    // Now finish the remaining frames of sequence.
                    sequence.collect(cursor, false);
                    for (int f = 1; f < AHEAD_FRAME_COUNT; f++) {
                        sequence.collect(nextFrame(sequence, 4, record, f), false);
                    }
                    Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(AHEAD_FRAME_COUNT, ownerRuns.get());
                    Assert.assertEquals(0, sequence.getLocalReduceCount());
                } finally {
                    foreign.await();
                    foreign.reset();
                    sequence.await();
                    sequence.reset();
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testCompletionTrackedDispatchAheadSlotFailureLeavesShardUsable() throws Exception {
        // Result-slot allocation fails on the second slot during public dispatchAhead(4) while the
        // owner holds frame 0: the error propagates, dispatched count stays 1, and collect/await/reset
        // release all resources and leave the shard queue usable for a subsequent execution.
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        assertMemoryLeak(() -> TestUtils.execute(null, (db, compiler, context) -> {
            Assert.assertEquals(1, db.getMessageBus().getPageFrameReduceShardCount());
            Assert.assertEquals(4, db.getConfiguration().getPageFrameReduceQueueCapacity());
            createAheadFramesTable(db, context);
            final AtomicInteger instanceCount = new AtomicInteger();
            final AtomicInteger failingRuns = new AtomicInteger();
            final AtomicInteger followingRuns = new AtomicInteger();
            final CairoConfiguration dbConfig = db.getConfiguration();
            try (
                    RecordCursorFactory factory = compiler.compile("f", context).getRecordCursorFactory();
                    PageFrameSequence<StatefulAtom> failing = new PageFrameSequence<>(
                            db,
                            dbConfig,
                            db.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (workerId, _, task, _, _) -> {
                                if (workerId == -1) {
                                    failingRuns.incrementAndGet();
                                }
                                task.populateFrameMemory();
                                task.setFilteredRowCount(task.getFrameRowCount());
                            },
                            () -> {
                                if (instanceCount.incrementAndGet() == 2) {
                                    throw CairoException.nonCritical().put("injected slot failure");
                                }
                                return new PageFrameReduceTask(dbConfig, MemoryTag.NATIVE_OFFLOAD);
                            },
                            1,
                            PageFrameReduceTask.TYPE_HASH_JOIN
                    );
                    PageFrameSequence<StatefulAtom> following = newAheadFrameSequence(db, followingRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                failing.of(factory, context, null, ORDER_ASC);
                long heldCursor = -1;
                try {
                    failing.prepareForDispatch();
                    heldCursor = nextFrame(failing, 1, record, 0);
                    Assert.assertEquals(1, failing.getDispatchedFrameCount());
                    Assert.assertEquals(1, failingRuns.get());

                    final CairoException error = Assert.assertThrows(CairoException.class, () -> failing.dispatchAhead(4));
                    TestUtils.assertContains(error.getFlyweightMessage(), "injected slot failure");
                    Assert.assertEquals(1, failing.getDispatchedFrameCount());
                    Assert.assertEquals(1, failingRuns.get());
                } finally {
                    if (heldCursor > -1) {
                        failing.collect(heldCursor, true);
                    }
                    failing.await();
                    failing.reset();
                }

                // A fresh completion-tracked sequence uses the same shard cleanly.
                following.of(factory, context, null, ORDER_ASC);
                try {
                    following.prepareForDispatch();
                    for (int f = 0; f < AHEAD_FRAME_COUNT; f++) {
                        following.collect(nextFrame(following, 4, record, f), false);
                    }
                    Assert.assertEquals(AHEAD_FRAME_COUNT, following.getDispatchedFrameCount());
                    Assert.assertEquals(AHEAD_FRAME_COUNT, followingRuns.get());
                    Assert.assertEquals(0, following.getLocalReduceCount());
                } finally {
                    following.await();
                    following.reset();
                }
            }
            Assert.assertEquals(0, db.getBusyReaderCount());
        }, configuration, LOG));
    }

    @Test
    public void testCompletionTrackedDispatchAheadWithLanesPublishesIntoFreeLanes() throws Exception {
        // With laneCount > 0, completion-tracked dispatchAhead skips the laneCount == 0 fast-path
        // and still dispatches tasks into free lanes (and stages tasks behind busy lanes).
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger ownerRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (workerId, _, task, _, _) -> {
                                if (workerId == -1) {
                                    ownerRuns.incrementAndGet();
                                }
                                task.populateFrameMemory();
                                task.setFilteredRowCount(task.getFrameRowCount());
                            },
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            2,
                            PageFrameReduceTask.TYPE_GROUP_BY
                    );
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                sequence.setLaneCount(2);
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    final long cursor = nextFrame(sequence, 1, record, 0);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());

                    // Widening the limit to 2 publishes frame 1 on free lane 1 without running it.
                    sequence.dispatchAhead(2);
                    Assert.assertEquals(2, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());

                    sequence.collect(cursor, false);
                    for (int f = 1; f < AHEAD_FRAME_COUNT; f++) {
                        final long frameCursor = nextFrame(sequence, 2, record, f);
                        sequence.dispatchAhead(2);
                        Assert.assertEquals(Math.min(AHEAD_FRAME_COUNT, f + 2), sequence.getDispatchedFrameCount());
                        sequence.collect(frameCursor, false);
                    }
                    Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(AHEAD_FRAME_COUNT, ownerRuns.get());
                    Assert.assertEquals(0, sequence.getLocalReduceCount());
                } finally {
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testCompletionTrackedDispatchAheadWithLanesPublishesStagedTaskWhenWindowFull() throws Exception {
        // With laneCount = 2 and a full dispatch window of 4 (tasks 0..1 published, tasks 2..3
        // staged so dispatchStartTaskIndex == 4 == limit), reducing task 0 with laneRowBudget = 0
        // frees lane 0 without claiming task 2. A subsequent dispatchAhead(4) must bypass the
        // laneCount == 0 fast-path and publish owned staged task 2 to reducePubSeq.
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger reducedRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = new PageFrameSequence<>(
                            engine,
                            configuration,
                            engine.getMessageBus(),
                            new StatefulAtom() {
                            },
                            (_, _, task, _, _) -> {
                                reducedRuns.incrementAndGet();
                                task.populateFrameMemory();
                                task.setFilteredRowCount(task.getFrameRowCount());
                            },
                            () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                            2,
                            PageFrameReduceTask.TYPE_GROUP_BY
                    );
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    PageFrameMemoryRecord workerRecord = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
                    SqlExecutionCircuitBreakerWrapper circuitBreaker = new SqlExecutionCircuitBreakerWrapper(
                            engine,
                            configuration.getCircuitBreakerConfiguration()
                    )
            ) {
                sequence.setLaneCount(2);
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                PageFrameSequence.setLaneRowBudgetForTesting(0);
                try {
                    sequence.prepareForDispatch();
                    final int shard = sequence.getShard();
                    final MPSequence pubSeq = engine.getMessageBus().getPageFrameReducePubSeq(shard);
                    final MCSequence subSeq = engine.getMessageBus().getPageFrameReduceSubSeq(shard);
                    final RingQueue<PageFrameReduceTask> queue = engine.getMessageBus().getPageFrameReduceQueue(shard);

                    final long pubInitial = pubSeq.current();
                    sequence.dispatchAhead(4);
                    // dispatchAhead() publishes tasks 0 and 1 into free lanes 0 and 1 and stages tasks 2 and 3 behind them.
                    Assert.assertEquals(4, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(pubInitial + 2, pubSeq.current());
                    Assert.assertEquals(0, reducedRuns.get());

                    // Reduce task 0 with laneRowBudget = 0 so lane 0 frees without claiming staged task 2.
                    Assert.assertFalse(PageFrameReduceJob.consumeQueue(queue, subSeq, workerRecord, circuitBreaker, null));
                    Assert.assertEquals(1, reducedRuns.get());
                    Assert.assertEquals(pubInitial + 2, pubSeq.current());

                    // The dispatch window is full (dispatchStartTaskIndex == 4 == limit), yet dispatchAhead(4)
                    // must publish owned staged task 2 onto the freed lane 0.
                    sequence.dispatchAhead(4);
                    Assert.assertEquals(pubInitial + 3, pubSeq.current());
                    Assert.assertEquals(4, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, reducedRuns.get());

                    // Draining all frames completes every frame in order with zero local reductions.
                    for (int f = 0; f < AHEAD_FRAME_COUNT; f++) {
                        sequence.collect(nextFrame(sequence, 4, record, f), false);
                    }
                    Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(AHEAD_FRAME_COUNT, reducedRuns.get());
                    Assert.assertEquals(0, sequence.getLocalReduceCount());
                } finally {
                    PageFrameSequence.setLaneRowBudgetForTesting(-1);
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testCompletionTrackedDispatchAheadWithPublicationRefusedPublishesNothing() throws Exception {
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger ownerRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, ownerRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    final long cursor = nextFrame(sequence, 1, record, 0);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());

                    sequence.setPublicationRefusedForTesting(true);
                    sequence.dispatchAhead(16);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());
                    Assert.assertTrue(sequence.isActive());

                    sequence.setPublicationRefusedForTesting(false);
                    sequence.dispatchAhead(5);
                    Assert.assertEquals(5, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());

                    sequence.collect(cursor, false);
                    for (int f = 1; f < AHEAD_FRAME_COUNT; f++) {
                        sequence.collect(nextFrame(sequence, 5, record, f), false);
                    }
                    Assert.assertEquals(AHEAD_FRAME_COUNT, ownerRuns.get());
                } finally {
                    sequence.setPublicationRefusedForTesting(false);
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDispatchAheadOnCancelledSequencePublishesNothing() throws Exception {
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger ownerRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, ownerRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    final long cursor = nextFrame(sequence, 1, record, 0);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    sequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                    sequence.dispatchAhead(16);
                    Assert.assertEquals(1, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(1, ownerRuns.get());
                    sequence.collect(cursor, false);
                } finally {
                    sequence.await();
                    sequence.reset();
                }
                // The sequence binds to the next execution, which reads every frame.
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    for (int f = 0; f < AHEAD_FRAME_COUNT; f++) {
                        sequence.collect(nextFrame(sequence, 16, record, f), false);
                    }
                } finally {
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testDispatchAheadPublishesUpToTheLimit() throws Exception {
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger ownerRuns = new AtomicInteger();
            try (
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, ownerRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                sequence.of(factory, sqlExecutionContext, null, ORDER_ASC);
                try {
                    sequence.prepareForDispatch();
                    final long cursor = nextFrame(sequence, 3, record, 0);
                    Assert.assertEquals(3, sequence.getDispatchedFrameCount());
                    final int runs = ownerRuns.get();
                    // Frame 0, which the owner holds, and frames 1 and 2 are in flight: a limit of three
                    // frames, or fewer, publishes nothing.
                    sequence.dispatchAhead(3);
                    sequence.dispatchAhead(1);
                    Assert.assertEquals(3, sequence.getDispatchedFrameCount());
                    // A wider limit publishes the frames after them, up to it, and runs none of them.
                    sequence.dispatchAhead(5);
                    Assert.assertEquals(5, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(runs, ownerRuns.get());
                    sequence.collect(cursor, false);
                    // Every frame after it keeps five frames in flight, until no frame is left to
                    // publish.
                    for (int f = 1; f < AHEAD_FRAME_COUNT; f++) {
                        final long frameCursor = nextFrame(sequence, 5, record, f);
                        sequence.dispatchAhead(5);
                        Assert.assertEquals(Math.min(AHEAD_FRAME_COUNT, f + 5), sequence.getDispatchedFrameCount());
                        sequence.collect(frameCursor, false);
                    }
                    sequence.dispatchAhead(16);
                    Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getDispatchedFrameCount());
                    Assert.assertEquals(AHEAD_FRAME_COUNT, ownerRuns.get());
                } finally {
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testFramePerTaskKeepsFramesInFlightWithinTheLimit() throws Exception {
        // Two partitions of five frames each, which the cursor marks as the sub-frames of one
        // custom-decode window of their partition. A sequence joins each partition's frames into one
        // task, so a limit of two tasks lets all ten frames out; one that makes every frame a task of
        // its own keeps two frames out, as the parallel hash join's tuple ring needs. Either way the
        // owner reads every frame, in order, and reduces each once.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f2 AS (SELECT x v, timestamp_sequence('2024-01-01', 4_320_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(AHEAD_FRAME_ROWS, AHEAD_FRAME_ROWS);
            final long stateSize = PartitionFrameState.HEADER_BYTES + PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
            final long state = Unsafe.calloc(stateSize, MemoryTag.NATIVE_DEFAULT);
            try (
                    RecordCursorFactory factory = select("f2");
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                // One window, which holds a delta: its frames require materialization. The state's
                // header holds the summaries' address in its first cell and the window count in its
                // second.
                final long summaries = state + PartitionFrameState.HEADER_BYTES;
                Unsafe.putLong(state, summaries);
                Unsafe.putLong(state + Long.BYTES, 1);
                Unsafe.putLong(summaries + (long) PartitionFrameState.SUMMARY_FLAGS * Long.BYTES, PartitionFrameState.WINDOW_HAS_DELTA);
                Assert.assertTrue(PartitionFrameState.requiresMaterialization(state, 0));
                for (boolean isCompletionTracked : new boolean[]{false, true}) {
                    for (boolean isFramePerTask : new boolean[]{false, true}) {
                        final AtomicInteger ownerRuns = new AtomicInteger();
                        try (PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, ownerRuns, isFramePerTask)) {
                            final PageFrameCursor frameCursor = new WindowRunPageFrameCursor(
                                    factory.getPageFrameCursor(sqlExecutionContext, ORDER_ASC),
                                    state
                            );
                            sequence.of(frameCursor, factory.getMetadata(), sqlExecutionContext, isCompletionTracked ? null : new SCSequence());
                            try {
                                sequence.prepareForDispatch();
                                final int framesPerTask = isFramePerTask ? 1 : 5;
                                Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getFrameCount());
                                Assert.assertEquals(AHEAD_FRAME_COUNT / framesPerTask, sequence.getTaskCount());
                                Assert.assertEquals(framesPerTask, sequence.getTaskFrameCount(1));
                                Assert.assertEquals(framesPerTask, sequence.getTaskFirstFrame(1));
                                Assert.assertEquals(0, sequence.getDispatchedFrameCount());
                                // A limit of one task hands out the frames of the first one.
                                final long firstCursor = nextFrame(sequence, 1, record, 0);
                                Assert.assertEquals(framesPerTask, sequence.getDispatchedFrameCount());
                                if (isCompletionTracked) {
                                    sequence.dispatchAhead(1);
                                    Assert.assertEquals(framesPerTask, sequence.getDispatchedFrameCount());
                                    // A limit of two tasks hands out the frames of the next one too.
                                    sequence.dispatchAhead(2);
                                    Assert.assertEquals(2 * framesPerTask, sequence.getDispatchedFrameCount());
                                }
                                sequence.collect(firstCursor, false);
                                for (int f = 1; f < AHEAD_FRAME_COUNT; f++) {
                                    final long frameCursorId = nextFrame(sequence, 2, record, f);
                                    final int maxDispatched = Math.min(AHEAD_FRAME_COUNT, (f / framesPerTask + 2) * framesPerTask);
                                    if (isCompletionTracked) {
                                        sequence.dispatchAhead(2);
                                        // The frames of the task that holds frame f, and of the one after it.
                                        Assert.assertEquals(maxDispatched, sequence.getDispatchedFrameCount());
                                    } else {
                                        Assert.assertTrue(sequence.getDispatchedFrameCount() <= maxDispatched);
                                    }
                                    sequence.collect(frameCursorId, false);
                                }
                                Assert.assertEquals(AHEAD_FRAME_COUNT, sequence.getDispatchedFrameCount());
                                Assert.assertEquals(AHEAD_FRAME_COUNT, ownerRuns.get());
                            } finally {
                                sequence.await();
                                sequence.reset();
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(state, stateSize, MemoryTag.NATIVE_DEFAULT);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testRefreshStartTimeFollowsLaterArmsOnly() throws Exception {
        // The start that the tasks measure the timeout from moves up to the breaker's latest arm,
        // never back, and stays while no timer runs.
        final long start = 1_000_000;
        setCurrentMicros(start * 1_000);
        circuitBreakerConfiguration = newTestClockBreakerConfiguration();
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, null, null, -1, breaker);
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, new AtomicInteger())
            ) {
                breaker.resetTimer();
                sequence.of(factory, context, new SCSequence(), ORDER_ASC);
                try {
                    Assert.assertEquals(start, sequence.getStartTime());
                    setCurrentMicros((start + 10) * 1_000);
                    breaker.resetTimer();
                    sequence.refreshStartTime();
                    Assert.assertEquals(start + 10, sequence.getStartTime());
                    // The arm, not the time of the refresh.
                    setCurrentMicros((start + 50) * 1_000);
                    sequence.refreshStartTime();
                    Assert.assertEquals(start + 10, sequence.getStartTime());
                    setCurrentMicros((start - 5) * 1_000);
                    breaker.resetTimer();
                    sequence.refreshStartTime();
                    Assert.assertEquals(start + 10, sequence.getStartTime());
                    setCurrentMicros((start + 100) * 1_000);
                    breaker.unsetTimer();
                    sequence.refreshStartTime();
                    Assert.assertEquals(start + 10, sequence.getStartTime());
                    breaker.resetTimer();
                    breaker.cancel();
                    sequence.refreshStartTime();
                    Assert.assertEquals(start + 10, sequence.getStartTime());
                } finally {
                    sequence.await();
                    sequence.reset();
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testRefreshStartTimeLetsTaskOfLaterArmReduce() throws Exception {
        // The breaker re-arms twice the timeout after the sequence opened. A frame that the owner
        // reduces after a refresh measures the timeout from the arm and runs; one that it reduces
        // without a refresh measures it from the open and times the sequence out.
        final long start = 1_000_000;
        final long timeout = 60_000;
        circuitBreakerConfiguration = newTestClockBreakerConfiguration();
        assertMemoryLeak(() -> {
            createAheadFramesTable(engine, sqlExecutionContext);
            final AtomicInteger ownerRuns = new AtomicInteger();
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, null, null, -1, breaker);
                    RecordCursorFactory factory = select("f");
                    PageFrameSequence<StatefulAtom> sequence = newAheadFrameSequence(engine, ownerRuns);
                    PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)
            ) {
                context.changePageFrameSizes(AHEAD_FRAME_ROWS, AHEAD_FRAME_ROWS);
                Assert.assertEquals(timeout, breaker.getTimeout());
                for (boolean isRefreshed : new boolean[]{true, false}) {
                    ownerRuns.set(0);
                    setCurrentMicros(start * 1_000);
                    breaker.resetTimer();
                    sequence.of(factory, context, new SCSequence(), ORDER_ASC);
                    try {
                        sequence.prepareForDispatch();
                        setCurrentMicros((start + 2 * timeout) * 1_000);
                        breaker.resetTimer();
                        if (isRefreshed) {
                            sequence.refreshStartTime();
                            Assert.assertEquals(start + 2 * timeout, sequence.getStartTime());
                            sequence.collect(nextFrame(sequence, 1, record, 0), false);
                            Assert.assertTrue(sequence.isActive());
                            Assert.assertEquals(1, ownerRuns.get());
                        } else {
                            Assert.assertEquals(start, sequence.getStartTime());
                            long cursor;
                            while ((cursor = sequence.next(1, false)) == -1) {
                                Os.pause();
                            }
                            Assert.assertTrue(cursor > -1);
                            sequence.collect(cursor, false);
                            Assert.assertFalse(sequence.isActive());
                            Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_TIMEOUT, sequence.getCancelReason());
                            TestUtils.assertEquals("timeout, query aborted", sequence.buildInterruptionException().getFlyweightMessage());
                            Assert.assertEquals(0, ownerRuns.get());
                        }
                    } finally {
                        sequence.await();
                        sequence.reset();
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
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

    // Fetches the given frame with next() under the limit, and checks its rows.
    private static long nextFrame(PageFrameSequence<StatefulAtom> sequence, int dispatchLimit, PageFrameMemoryRecord record, int frameIndex) {
        long cursor;
        while ((cursor = sequence.next(dispatchLimit, false)) == -1) {
            Os.pause();
        }
        Assert.assertTrue(cursor > -1);
        final PageFrameReduceTask task = sequence.getTask(cursor);
        Assert.assertEquals(frameIndex, task.getFrameIndex());
        Assert.assertEquals(AHEAD_FRAME_ROWS, task.getFrameRowCount());
        record.of(sequence.getSymbolTableSource());
        record.init(task.getFrameMemory());
        for (int r = 0; r < AHEAD_FRAME_ROWS; r++) {
            record.setRowIndex(r);
            Assert.assertEquals((long) frameIndex * AHEAD_FRAME_ROWS + r + 1, record.getLong(0));
        }
        return cursor;
    }

    // A breaker configuration of the server's default query timeout, on the Cairo clock that the
    // test sets, which the frame sequences take their open time from.
    private static SqlExecutionCircuitBreakerConfiguration newTestClockBreakerConfiguration() {
        return new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public @NotNull MillisecondClock getClock() {
                return () -> testMicrosClock.getTicks() / 1_000;
            }

            @Override
            public long getQueryTimeout() {
                return 60_000;
            }
        };
    }

    private static int count(CharSequence text, String term) {
        int count = 0;
        for (int i = text.toString().indexOf(term); i > -1; i = text.toString().indexOf(term, i + 1)) {
            count++;
        }
        return count;
    }

    private static void printRow(Record record, StringSink sink) {
        sink.put(record.getInt(0)).put(',')
                .put(record.getSymA(1)).put(',')
                .put(record.getLong(2)).put(',')
                .put(record.getTimestamp(3)).put('\n');
    }

    private static void createAheadFramesTable(CairoEngine db, SqlExecutionContext context) throws SqlException {
        db.execute("CREATE TABLE f AS (SELECT x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY", context);
        context.changePageFrameSizes(AHEAD_FRAME_ROWS, AHEAD_FRAME_ROWS);
    }

    // A sequence over frames whose tasks only take the frame's memory, counting the tasks that the
    // owner ran, stolen or reduced locally: every task, without workers.
    private static PageFrameSequence<StatefulAtom> newAheadFrameSequence(CairoEngine db, AtomicInteger ownerRuns) {
        return newAheadFrameSequence(db, ownerRuns, false);
    }

    // The same, counting the frames that the owner reduced, and making every frame a task of its own
    // when asked.
    private static PageFrameSequence<StatefulAtom> newAheadFrameSequence(CairoEngine db, AtomicInteger ownerRuns, boolean isFramePerTask) {
        final CairoConfiguration dbConfiguration = db.getConfiguration();
        return new PageFrameSequence<>(
                db,
                dbConfiguration,
                db.getMessageBus(),
                new StatefulAtom() {
                },
                (workerId, _, task, _, _) -> {
                    if (workerId == -1) {
                        ownerRuns.incrementAndGet();
                    }
                    task.populateFrameMemory();
                    task.setFilteredRowCount(task.getFrameRowCount());
                },
                () -> new PageFrameReduceTask(dbConfiguration, MemoryTag.NATIVE_OFFLOAD),
                1,
                PageFrameReduceTask.TYPE_HASH_JOIN,
                isFramePerTask
        );
    }

    // 300 rows over five daily partitions, the first two of them Parquet.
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

    private void createFramesTable() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT (x % 11)::INT k, ('s' || (x % 5))::SYMBOL s, x v,
                        timestamp_sequence('2020-01-01', 1_440_000_000L) ts
                    FROM long_sequence(300)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-03'");
    }

    private PageFrameSequence<StatefulAtom> newFrameSequence(StatefulAtom atom) {
        return new PageFrameSequence<>(
                engine,
                configuration,
                engine.getMessageBus(),
                atom,
                (_, _, task, _, _) -> {
                    task.populateFrameMemory();
                    task.setFilteredRowCount(task.getFrameRowCount());
                },
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                1,
                PageFrameReduceTask.TYPE_HASH_JOIN
        );
    }

    private String queryRows(String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                printRow(record, sink);
            }
        }
        return sink.toString();
    }

    // Binds the sequence through one overload or the other and collects every frame: a header of
    // each frame into frames, and its rows in scan order, backwards within a frame of a backward
    // scan, into both frames and rows. When given initSource, which the atom's init() sets, checks
    // that the atom initialized over the bound cursor.
    private void readFrames(
            PageFrameSequence<StatefulAtom> sequence,
            RecordCursorFactory factory,
            int order,
            boolean isCursorOverload,
            SCSequence collectSubSeq,
            @Nullable AtomicReference<SymbolTableSource> initSource,
            StringSink frames,
            StringSink rows
    ) throws SqlException {
        if (isCursorOverload) {
            final PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, order);
            sequence.of(cursor, factory.getMetadata(), sqlExecutionContext, collectSubSeq);
            // The sequence adopted the cursor, which serves the frames' symbol tables.
            Assert.assertSame(cursor, sequence.getSymbolTableSource());
        } else {
            sequence.of(factory, sqlExecutionContext, collectSubSeq, order);
            Assert.assertNotNull(sequence.getSymbolTableSource());
        }
        if (initSource != null) {
            // The atom initialized over the cursor the sequence bound to.
            Assert.assertSame(sequence.getSymbolTableSource(), initSource.get());
        }
        try (PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
            sequence.prepareForDispatch();
            record.of(sequence.getSymbolTableSource());
            int frameIndex = 0;
            while (frameIndex < sequence.getFrameCount()) {
                final long cursor = sequence.next();
                if (cursor == -1) {
                    Os.pause();
                    continue;
                }
                Assert.assertTrue(cursor > -1);
                final PageFrameReduceTask task = sequence.getTask(cursor);
                Assert.assertEquals(PageFrameReduceTask.TYPE_HASH_JOIN, task.getTaskType());
                Assert.assertEquals(frameIndex, task.getFrameIndex());
                final long frameRows = task.getFrameRowCount();
                Assert.assertEquals(frameRows, task.getFilteredRowCount());
                frames.put('#').put(frameIndex).put(" rows=").put(frameRows)
                        .put(" parquet=").put(task.isParquetFrame()).put('\n');
                record.init(task.getFrameMemory());
                for (long i = 0; i < frameRows; i++) {
                    record.setRowIndex(order == ORDER_ASC ? i : frameRows - 1 - i);
                    printRow(record, frames);
                    printRow(record, rows);
                }
                sequence.collect(cursor, false);
                frameIndex++;
            }
        } finally {
            sequence.await();
            sequence.reset();
        }
    }

    // Hands over the base cursor's native frames as the sub-frames of window 0 of their partition,
    // under a partition frame state whose window requires materialization, so that a sequence joins
    // each partition's frames into one task. It reports no custom frames, so the address cache keeps
    // the frames' own page addresses, and the tasks read them as the native frames they are.
    private static final class WindowRunPageFrameCursor implements PageFrameCursor {
        private final PageFrameCursor base;
        private final WindowRunPageFrame frame = new WindowRunPageFrame();
        private final long state;

        private WindowRunPageFrameCursor(PageFrameCursor base, long state) {
            this.base = base;
            this.state = state;
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
            base.calculateSize(counter);
        }

        @Override
        public void close() {
            base.close();
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return base.getColumnMapping();
        }

        @Override
        public long getRemainingRowsInInterval() {
            return base.getRemainingRowsInInterval();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return base.getSymbolTable(columnIndex);
        }

        @Override
        public boolean isExternal() {
            return base.isExternal();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return base.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            final PageFrame baseFrame = base.next(skipTarget);
            if (baseFrame == null) {
                return null;
            }
            frame.of(baseFrame, state);
            return frame;
        }

        @Override
        public void releaseOpenPartitions() {
            base.releaseOpenPartitions();
        }

        @Override
        public void setPageFrameMaxRows(long maxRows) {
            base.setPageFrameMaxRows(maxRows);
        }

        @Override
        public void setScanProfile(ReaderScanProfile profile) {
            base.setScanProfile(profile);
        }

        @Override
        public long size() {
            return base.size();
        }

        @Override
        public boolean supportsSizeCalculation() {
            return base.supportsSizeCalculation();
        }

        @Override
        public void toTop() {
            base.toTop();
        }
    }

    private static final class WindowRunPageFrame implements PageFrame {
        private PageFrame base;
        private long state;

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return base.getAuxPageAddress(columnIndex);
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return base.getAuxPageSize(columnIndex);
        }

        @Override
        public int getColumnCount() {
            return base.getColumnCount();
        }

        @Override
        public byte getFormat() {
            return base.getFormat();
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return base.getIndexReader(columnIndex, direction);
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return base.getPageAddress(columnIndex);
        }

        @Override
        public long getPageSize(int columnIndex) {
            return base.getPageSize(columnIndex);
        }

        @Override
        public long getPageTop(int columnIndex) {
            return base.getPageTop(columnIndex);
        }

        @Override
        public ParquetDecoder getParquetDecoder() {
            return base.getParquetDecoder();
        }

        @Override
        public int getParquetRowGroup() {
            return 0;
        }

        @Override
        public int getParquetRowGroupHi() {
            return base.getParquetRowGroupHi();
        }

        @Override
        public int getParquetRowGroupLo() {
            return base.getParquetRowGroupLo();
        }

        @Override
        public long getPartitionFrameState() {
            return state;
        }

        @Override
        public long getPartitionHi() {
            return base.getPartitionHi();
        }

        @Override
        public int getPartitionIndex() {
            return base.getPartitionIndex();
        }

        @Override
        public long getPartitionLo() {
            return base.getPartitionLo();
        }

        private void of(PageFrame base, long state) {
            this.base = base;
            this.state = state;
        }
    }
}
