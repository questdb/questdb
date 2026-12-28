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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchLease;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.HandedOutInput;
import io.questdb.griffin.batch.HandedOutRows;
import io.questdb.griffin.batch.HeldWork;
import io.questdb.griffin.batch.LateRows;
import io.questdb.griffin.batch.MemoryTurns;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.join.JoinTestHooks;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.functions.table.WaitWalTableFunctionFactory;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * White-box test verifiers for batch runtime, scheduler, shared-rows, gather, buffer pool, and memory invariants.
 */
public final class BatchWhiteBoxVerifiers {
    private BatchWhiteBoxVerifiers() {
    }

    /**
     * Verifies that {@code BatchExecution.RowView.resumeOpen} closes {@code reusableOpen} on completion.
     */
    public static void assertReusableOpenClosed(RecordCursorFactory factory) {
        if (!BatchTestHooks.isReusableOpenClosed(factory)) {
            throw new AssertionError("BatchExecution.reusableOpen was not closed after resumeOpen() completed");
        }
    }

    /**
     * Verifies that a 1-driver {@code BuildSide.SMALLER} join instantiates {@code SerialJoinSides}
     * directly without any {@code FanOutInput} or {@code JoinSides} segment wrapping.
     */
    public static void assertSerialJoinSidesWithoutFanOut(RecordCursorFactory factory) {
        final BatchPipeline root = BatchTestHooks.extractRootPipeline(factory);
        final AtomicBoolean isFoundSerialSides = new AtomicBoolean();
        walkSourceForSerialJoinSides(root, isFoundSerialSides);
        if (!isFoundSerialSides.get()) {
            throw new AssertionError("expected SerialJoinSides in 1-driver BuildSide.SMALLER plan");
        }
    }

    /**
     * Verifies that when {@link BatchDriver} throws out of {@code letGoOfPagesFor()} (via {@code forgetPages()}) during
     * {@code QueryPendingException} handling, {@code BatchDriver.Task.run()} closes the captured {@link TaskWait},
     * releases decode page reservations, transitions the task to {@code DONE}, and propagates the failure without hanging.
     */
    public static void verifyBatchDriverLetGoOfPagesFault(CairoEngine engine, SqlExecutionContext context) throws Exception {
        for (boolean isAlwaysFailForget : new boolean[]{false, true}) {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final AtomicInteger waitCloseCount = new AtomicInteger();
            final AtomicBoolean isFailForget = new AtomicBoolean(true);
            final AtomicBoolean isClaimedOnce = new AtomicBoolean();
            final SegmentInput input = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                    isClaimedOnce.set(false);
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        @Override
                        public void beginOpen(BatchOpen open) {
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            return phase == 0 && isClaimedOnce.compareAndSet(false, true);
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public void forgetPages() {
                            if (isAlwaysFailForget || isFailForget.compareAndSet(true, false)) {
                                throw new RuntimeException("injected forgetPages fault");
                            }
                        }

                        @Override
                        public @Nullable BatchView next() {
                            final TaskWait.Sink sink = TaskWait.current();
                            if (sink != null) {
                                sink.accept(new TaskWait() {
                                    @Override
                                    public void arm(Runnable wake) {
                                        wake.run();
                                    }

                                    @Override
                                    public void close() {
                                        waitCloseCount.incrementAndGet();
                                    }

                                    @Override
                                    public int getReason() {
                                        return FiberWaitCoordinator.REASON_PROGRESS;
                                    }
                                });
                            }
                            throw QueryPendingException.INSTANCE;
                        }

                        @Override
                        public long pendingPageBytes(int rows) {
                            return 4096;
                        }

                        @Override
                        public int pendingWindowRows() {
                            return 2048;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return failure;
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void stop() {
                }
            };
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
            stages.add(new ObjList<>());
            final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final MemoryTracker prevTracker = context.getMemoryTracker();
            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1L, MemoryTrackerWorkload.QUERY);
            context.setMemoryTracker(tracker);
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    open.finish();
                }
                boolean isThrew = false;
                try {
                    segment.next();
                } catch (RuntimeException e) {
                    if (!e.getMessage().contains("injected forgetPages fault")) {
                        throw e;
                    }
                    isThrew = true;
                }
                if (!isThrew) {
                    throw new AssertionError("expected injected forgetPages fault to propagate");
                }
                if (waitCloseCount.get() != 1) {
                    throw new AssertionError("expected TaskWait to close once, got " + waitCloseCount.get());
                }
                if (!BatchTestHooks.isDriverTaskEnded(segment, 0)) {
                    throw new AssertionError("expected driver task to transition to DONE");
                }
                if (BatchTestHooks.getDriverPageAccount(segment.getDriverForTesting(0)).getBytes() != 0) {
                    throw new AssertionError("expected decode page reservation to be 0, got "
                            + BatchTestHooks.getDriverPageAccount(segment.getDriverForTesting(0)).getBytes());
                }
                final Throwable releaseFailure = segment.release(null);
                if (isAlwaysFailForget && releaseFailure != null && !releaseFailure.getMessage().contains("injected forgetPages fault")) {
                    CairoException.rethrowCleanupFailure(releaseFailure);
                } else if (!isAlwaysFailForget) {
                    CairoException.rethrowCleanupFailure(releaseFailure);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                segment.close();
                context.setMemoryTracker(prevTracker);
                Misc.free(tracker);
            }
        }
    }

    /**
     * Verifies that {@code BatchDriver.stopAlone} never races with an active {@code BatchDriver.nextAlone} call,
     * skips half-opened drivers before {@code finishOpen()}, and releases all reserved decode pages once via
     * {@code BatchDriver.nextAlone}'s Dekker exit check when {@link DriverSegment#stop()} runs concurrently.
     */
    public static void verifyBatchDriverStopAloneRace(CairoEngine engine, SqlExecutionContext context, MemoryTracker limitedTracker) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        final CountDownLatch inNext = new CountDownLatch(1);
        final CountDownLatch allowNext = new CountDownLatch(1);
        final AtomicBoolean isInNext = new AtomicBoolean();
        final AtomicBoolean isFailFirstOpen = new AtomicBoolean(true);
        final AtomicBoolean hasConcurrentForget = new AtomicBoolean();
        final AtomicInteger forgetCount = new AtomicInteger();
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private boolean isClaimed;
                    private boolean isDecoded;

                    @Override
                    public void beginOpen(BatchOpen open) {
                        if (isFailFirstOpen.compareAndSet(true, false)) {
                            throw CairoException.nonCritical().put("half-open-fail");
                        }
                        isClaimed = false;
                        isDecoded = false;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (isClaimed) {
                            return false;
                        }
                        isClaimed = true;
                        isDecoded = false;
                        return true;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public void forgetPages() {
                        if (isInNext.get()) {
                            hasConcurrentForget.set(true);
                        }
                        forgetCount.incrementAndGet();
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (isDecoded) {
                            return null;
                        }
                        isInNext.set(true);
                        try {
                            inNext.countDown();
                            awaitLatch(allowNext, "allowNext stopAlone race");
                        } finally {
                            isInNext.set(false);
                        }
                        isDecoded = true;
                        return null;
                    }

                    @Override
                    public long pendingPageBytes(int rows) {
                        return 65_536L;
                    }

                    @Override
                    public int pendingWindowRows() {
                        return isDecoded ? 0 : 1;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final MemoryTracker prevTracker = context.getMemoryTracker();
        context.setMemoryTracker(limitedTracker);
        try {
            boolean hasThrownHalfOpen = false;
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            } catch (CairoException ex) {
                hasThrownHalfOpen = true;
            }
            if (!hasThrownHalfOpen) {
                throw new AssertionError("expected half-open failure");
            }
            segment.stop();
            if (forgetCount.get() != 0) {
                throw new AssertionError("stopAlone() touched half-opened driver [forgetCount=" + forgetCount.get() + ']');
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
            forgetCount.set(0);

            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            final AtomicReference<Throwable> threadErr = new AtomicReference<>();
            final Thread consumer = new Thread(() -> {
                try {
                    segment.next();
                } catch (Throwable th) {
                    threadErr.compareAndSet(null, th);
                }
            }, "stop-alone-race-consumer");
            consumer.start();
            try {
                awaitLatch(inNext, "inNext stopAlone race");
                segment.stop();
                if (hasConcurrentForget.get()) {
                    throw new AssertionError("stopAlone() called forgetPages() concurrently with nextAlone()");
                }
            } finally {
                allowNext.countDown();
                consumer.join(20_000);
            }
            if (consumer.isAlive()) {
                throw new AssertionError("consumer thread hung");
            }
            rethrowIfPresent(threadErr.get());
            if (hasConcurrentForget.get()) {
                throw new AssertionError("concurrent forgetPages() detected");
            }
            final BatchDriver driver0 = segment.getDriverForTesting(0);
            if (BatchTestHooks.getDriverPageAccount(driver0).getBytes() != 0 || limitedTracker.getBudget().getDecodePageBytes() != 0) {
                throw new AssertionError("decode pages leaked after concurrent stopAlone [driver="
                        + BatchTestHooks.getDriverPageAccount(driver0).getBytes()
                        + ", budget=" + limitedTracker.getBudget().getDecodePageBytes() + ']');
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            context.setMemoryTracker(prevTracker);
            segment.close();
        }
    }

    /**
     * Verifies that {@code BatchOpen.resume(TaskWait.Sink)} closes the captured {@link TaskWait} when
     * {@code sink.accept(wait)} throws so no wait registration leaks.
     */
    public static void verifyBatchOpenResumeSinkFailure(SqlExecutionContext context) throws SqlException {
        final AtomicInteger closeCount = new AtomicInteger();
        final TaskWait wait = new TaskWait() {
            @Override
            public void arm(Runnable wake) {
            }

            @Override
            public void close() {
                closeCount.incrementAndGet();
            }

            @Override
            public int getReason() {
                return FiberWaitCoordinator.REASON_PROGRESS;
            }
        };
        try (BatchOpen open = new BatchOpen(context)) {
            open.await(o -> {
                o.accept(wait);
                throw QueryPendingException.INSTANCE;
            });
            if (!open.isPending()) {
                throw new AssertionError("expected open to be pending");
            }
            boolean isThrew = false;
            try {
                BatchTestHooks.resumeBatchOpen(open, w -> {
                    throw new IllegalStateException("injected sink fault");
                });
            } catch (IllegalStateException e) {
                if (!"injected sink fault".equals(e.getMessage())) {
                    throw e;
                }
                isThrew = true;
            }
            if (!isThrew) {
                throw new AssertionError("expected sink fault to propagate");
            }
            if (closeCount.get() != 1) {
                throw new AssertionError("expected wait to close once on sink fault, got " + closeCount.get());
            }
        }
        if (closeCount.get() != 1) {
            throw new AssertionError("expected no double-close on open.close(), got " + closeCount.get());
        }
    }

    /**
     * Verifies that throwing {@code clear()} inside {@code BufferPool.LocalCache} never orphans
     * allocations, oversized columns bypass local caching, and OOM during {@code BufferPool.takeColumn} /
     * {@code BufferPool.takeMapping} spent reopen returns allocations to {@code shelf.spent} rather than
     * {@code shelf.free}.
     */
    public static void verifyBufferPoolLocalCacheAndSpentReopenFaults() {
        final BufferPool pool = new BufferPool();
        final BatchTestHooks.BufferLocalCacheAccess cache = BatchTestHooks.newBufferLocalCache();
        try {
            pool.open((MemoryTracker) null);
            cache.open(null);

            final NativeOutputs outputs = pool.takeOutputs(NativeOutputs.Kind.VALUES);
            final BufferOwner throwingSource = new BufferOwner() {
                @Override
                public @Nullable Throwable free(@Nullable Throwable failure) {
                    throw new RuntimeException("injected LocalCache clear failure");
                }

                @Override
                public long getCapacity() {
                    return 64;
                }

                @Override
                public @Nullable MemoryTracker getMemoryTracker() {
                    return null;
                }
            };
            throwingSource.acquire();
            outputs.setSource(throwingSource);
            BatchTestHooks.retainOutputsAllocation(outputs);
            CairoException.rethrowCleanupFailure(BatchTestHooks.releaseOutputsAllocation(outputs, null));
            CairoException.rethrowCleanupFailure(throwingSource.release(null));

            final Throwable err = cache.releaseOutputs(outputs, null);
            if (err == null || !err.getMessage().contains("injected LocalCache clear failure")) {
                throw new AssertionError("expected injected LocalCache clear failure, got " + err);
            }
            // Oversized column (> 1 MiB) must bypass LocalCache and return directly to BufferPool
            final ColumnBuffer big = BatchTestHooks.takePoolColumn(pool, ColumnType.LONG, 200_000);
            for (int i = 0; i < 200_000; i++) {
                big.appendLong(i);
            }
            CairoException.rethrowCleanupFailure(cache.releaseColumn(big, null));
            if (cache.takeColumn(ColumnType.LONG) != null) {
                throw new AssertionError("oversized column buffer was cached in LocalCache");
            }
            CairoException.rethrowCleanupFailure(cache.flush(null));
            CairoException.rethrowCleanupFailure(pool.release(null));

            // Spent reopen OOM in takeColumn() and takeMapping() returns allocations to shelf.spent (not shelf.free)
            final TestLimitedTracker generous = new TestLimitedTracker(16L << 20);
            final TestLimitedTracker tiny = new TestLimitedTracker(64);
            try {
                pool.open(generous);
                final ColumnBuffer col = BatchTestHooks.takePoolColumn(pool, ColumnType.LONG, 2048);
                final BatchMapping map = BatchTestHooks.takePoolMapping(pool, 2048);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseColumnAllocation(col, null));
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseMappingAllocation(map, null));
                CairoException.rethrowCleanupFailure(pool.release(null));

                pool.open(tiny);
                // 1) Spent BatchMapping reopen throws OOM in setCapacity(rows) and must return to shelf.spent, NOT shelf.free!
                boolean isMapOom = false;
                try {
                    BatchTestHooks.takePoolMapping(pool, 2048);
                } catch (CairoException e) {
                    isMapOom = e.isOutOfMemory();
                }
                if (!isMapOom) {
                    throw new AssertionError("expected OOM on spent BatchMapping reopen");
                }
                // 2) Failed reopen on a spent ColumnAllocation (via markFailedReopen) must likewise return to shelf.spent.
                final ColumnBuffer reopenedTiny = BatchTestHooks.takePoolColumn(pool, ColumnType.LONG, 2048);
                boolean isColOom = false;
                try {
                    reopenedTiny.appendLong(1L);
                } catch (CairoException e) {
                    isColOom = e.isOutOfMemory();
                }
                if (!isColOom) {
                    throw new AssertionError("expected OOM growing reopened ColumnBuffer under tiny tracker");
                }
                BatchTestHooks.markColumnFailedReopen(reopenedTiny);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseColumnAllocation(reopenedTiny, null));
                boolean isSecondMapOom = false;
                try {
                    BatchTestHooks.takePoolMapping(pool, 2048);
                } catch (CairoException e) {
                    isSecondMapOom = e.isOutOfMemory();
                }
                if (!isSecondMapOom) {
                    throw new AssertionError("failed-reopen BatchMapping was recycled onto shelf.free instead of shelf.spent");
                }
                CairoException.rethrowCleanupFailure(pool.release(null));
                pool.open(generous);
                final ColumnBuffer reopenedCol = BatchTestHooks.takePoolColumn(pool, ColumnType.LONG, 2048);
                final BatchMapping reopenedMap = BatchTestHooks.takePoolMapping(pool, 2048);
                if (BatchTestHooks.columnMemoryTracker(reopenedCol) != generous) {
                    throw new AssertionError("reopened column bound to wrong MemoryTracker");
                }
                if (reopenedMap.getCapacity() < 2048) {
                    throw new AssertionError("reopened mapping has insufficient capacity: " + reopenedMap.getCapacity());
                }
                reopenedCol.appendLong(42L);
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseColumnAllocation(reopenedCol, null));
                CairoException.rethrowCleanupFailure(BatchTestHooks.releaseMappingAllocation(reopenedMap, null));
                CairoException.rethrowCleanupFailure(pool.release(null));
            } finally {
                generous.close();
                tiny.close();
            }
        } finally {
            CairoException.rethrowCleanupFailure(pool.release(null));
        }
    }

    /**
     * Verifies that cross-thread {@code BufferOwner.unpin(Throwable)} detaches the unpinning thread's Resource Group
     * carrier delta before calling {@link MemoryTracker#releaseRetained()}, both while the query tracker is open and
     * when two distinct worker threads unpin after the query owner closes the tracker.
     */
    public static void verifyCrossThreadResourceGroupUnpin() throws Exception {
        for (int scenario = 0; scenario < 2; scenario++) {
            final long groupBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            final long processBlock = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            Vect.memset(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Vect.memset(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
            Unsafe.putLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 1L << 20);
            Unsafe.putLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, 2L << 20);
            final TestResourceGroupTracker tracker = new TestResourceGroupTracker(groupBlock, processBlock);
            final ExecutionMemory memory = new ExecutionMemory(null);
            try {
                memory.setNext();
                memory.begin(tracker);
                final int ownerCount = scenario == 0 ? 1 : 2;
                final ObjList<TestPinnedOwner> owners = new ObjList<>(ownerCount);
                final ObjList<QuietCloseable> pins = new ObjList<>(ownerCount);
                for (int i = 0; i < ownerCount; i++) {
                    final TestPinnedOwner owner = new TestPinnedOwner(memory, tracker);
                    owners.add(owner);
                    memory.add(owner);
                    final QuietCloseable pin = owner.pin();
                    if (pin == null) {
                        throw new AssertionError("expected pin to succeed");
                    }
                    pins.add(pin);
                    CairoException.rethrowCleanupFailure(owner.release(null));
                }
                CairoException.rethrowCleanupFailure(memory.end(true, null));
                MemoryTracker.detachResourceMemoryCurrentThread();
                if (scenario == 1) {
                    tracker.close();
                    if (tracker.isResourceClosed()) {
                        throw new AssertionError("tracker closed while pins remained");
                    }
                }
                final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
                if (scenario == 0) {
                    final Thread worker = new Thread(() -> {
                        try {
                            pins.getQuick(0).close();
                        } catch (Throwable th) {
                            workerFailure.compareAndSet(null, th);
                        }
                    }, "rg-unpin-worker-0");
                    worker.start();
                    worker.join(20_000);
                    if (worker.isAlive()) {
                        throw new AssertionError("worker 0 hung");
                    }
                    rethrowIfPresent(workerFailure.get());
                    tracker.close();
                } else {
                    final CountDownLatch firstDone = new CountDownLatch(1);
                    final Thread worker1 = new Thread(() -> {
                        try {
                            pins.getQuick(0).close();
                        } catch (Throwable th) {
                            workerFailure.compareAndSet(null, th);
                        } finally {
                            firstDone.countDown();
                        }
                    }, "rg-unpin-worker-1");
                    final Thread worker2 = new Thread(() -> {
                        try {
                            if (!firstDone.await(20, TimeUnit.SECONDS)) {
                                throw new AssertionError("worker 1 did not finish");
                            }
                            pins.getQuick(1).close();
                        } catch (Throwable th) {
                            workerFailure.compareAndSet(null, th);
                        }
                    }, "rg-unpin-worker-2");
                    worker1.start();
                    worker2.start();
                    worker1.join(20_000);
                    worker2.join(20_000);
                    if (worker1.isAlive() || worker2.isAlive()) {
                        throw new AssertionError("unpin workers hung");
                    }
                    rethrowIfPresent(workerFailure.get());
                }
                if (!tracker.isResourceClosed()) {
                    throw new AssertionError("resource tracker was not closed in scenario " + scenario);
                }
                final long groupUsed = Unsafe.getLongVolatile(groupBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET);
                final long processUsed = Unsafe.getLongVolatile(processBlock + Unsafe.MEMORY_TRACKER_USED_OFFSET);
                if (groupUsed != 0 || processUsed != 0) {
                    throw new AssertionError("non-zero RG usage after unpin [scenario=" + scenario
                            + ", groupUsed=" + groupUsed + ", processUsed=" + processUsed + ']');
                }
            } finally {
                memory.close();
                tracker.forceDestroy();
                Unsafe.free(processBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
                Unsafe.free(groupBlock, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
            }
        }
    }

    /**
     * Verifies that when {@code CursorBatchSource} suspends on {@link QueryPendingException} inside pushed-down
     * {@code filter.init()}, resuming reuses the already-open cursor without leaking it or duplicating symbol tables.
     */
    public static void verifyCursorBatchSourceFilterSuspend(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("k", ColumnType.INT));
        meta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));

        final AtomicInteger openCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();
        final AtomicInteger filterInitCount = new AtomicInteger();
        final ObjList<String> symbols = new ObjList<>(5);
        symbols.add("a");
        symbols.add("b");
        symbols.add("c");
        symbols.add("d");
        symbols.add("e");

        final RecordCursorFactory factory = new AbstractRecordCursorFactory(meta) {
            @Override
            public RecordCursor getCursor(SqlExecutionContext executionContext) {
                openCount.incrementAndGet();
                return new RecordCursor() {
                    private int row = -1;
                    private final Record rec = new Record() {
                        @Override
                        public int getInt(int col) {
                            return row;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return symbols.getQuick(row);
                        }

                        @Override
                        public CharSequence getSymB(int col) {
                            return symbols.getQuick(row);
                        }
                    };
                    private final SymbolTable symTable = new SymbolTable() {
                        @Override
                        public CharSequence valueBOf(int key) {
                            return key >= 0 && key < symbols.size() ? symbols.getQuick(key) : null;
                        }

                        @Override
                        public CharSequence valueOf(int key) {
                            return key >= 0 && key < symbols.size() ? symbols.getQuick(key) : null;
                        }
                    };

                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                    }

                    @Override
                    public Record getRecord() {
                        return rec;
                    }

                    @Override
                    public Record getRecordB() {
                        return rec;
                    }

                    @Override
                    public SymbolTable getSymbolTable(int columnIndex) {
                        return columnIndex == 1 ? symTable : null;
                    }

                    @Override
                    public boolean hasNext() {
                        return ++row < symbols.size();
                    }

                    @Override
                    public SymbolTable newSymbolTable(int columnIndex) {
                        return getSymbolTable(columnIndex);
                    }

                    @Override
                    public long preComputedStateSize() {
                        return 0;
                    }

                    @Override
                    public void recordAt(Record record, long atRowId) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public long size() {
                        return symbols.size();
                    }

                    @Override
                    public void toTop() {
                        row = -1;
                    }
                };
            }

            @Override
            public boolean recordCursorSupportsRandomAccess() {
                return false;
            }
        };

        final Function filter = new BooleanFunction() {
            @Override
            public boolean getBool(Record rec) {
                return (rec.getInt(0) & 1) == 0;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                if (filterInitCount.incrementAndGet() == 1) {
                    final TaskWait.Sink sink = TaskWait.current();
                    if (sink != null) {
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                    }
                    throw QueryPendingException.INSTANCE;
                }
                if (symbolTableSource.getSymbolTable(1) == null) {
                    throw new AssertionError("expected symbol table for column 1 during filter.init()");
                }
            }
        };

        final IntList columnIndexes = new IntList();
        columnIndexes.add(0);
        columnIndexes.add(1);

        try (BatchSource source = BatchTestHooks.newFilteredCursorBatchSource(factory, columnIndexes, filter);
             BatchOpen open = new BatchOpen(context)) {
            source.beginOpen(open);
            if (!open.isPending()) {
                throw new AssertionError("expected BatchOpen to suspend on first filter.init()");
            }
            if (openCount.get() != 1) {
                throw new AssertionError("expected 1 cursor open before resume, got " + openCount.get());
            }
            open.finish();
            if (openCount.get() != 1) {
                throw new AssertionError("resume reopened cursor: openCount=" + openCount.get());
            }
            if (filterInitCount.get() != 2) {
                throw new AssertionError("expected 2 filter.init() calls, got " + filterInitCount.get());
            }
            if (source.getSymbolTable(1) == null) {
                throw new AssertionError("expected non-null symbol table for column 1");
            }
            int kept = 0;
            BatchView view;
            while ((view = source.next()) != null) {
                for (int r = 0, n = view.getRowCount(); r < n; r++) {
                    final int k = Unsafe.getInt(view.getColumn(0).fixedAddress(r, 2));
                    if (k != kept * 2) {
                        throw new AssertionError("unexpected filtered value k=" + k + " at index " + kept);
                    }
                    kept++;
                }
            }
            if (kept != 3) {
                throw new AssertionError("expected 3 kept rows (0, 2, 4), got " + kept);
            }
            CairoException.rethrowCleanupFailure(source.release(null));
        }
        if (closeCount.get() != 1) {
            throw new AssertionError("expected 1 cursor close (no leak), got " + closeCount.get());
        }
    }

    /**
     * Verifies that {@code OrderedGather.release} and {@code ReadyGather.release} wait for a concurrent
     * {@link SegmentDelivery#stop} drainer to finish returning leases outside the monitor so no lease is still being
     * returned after {@code release()} returns.
     */
    public static void verifyGatherConcurrentStopAndReleaseDrain(CairoEngine engine, SqlExecutionContext context) throws Exception {
        for (boolean isOrdered : new boolean[]{true, false}) {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final SegmentInput emptyInput = new SegmentInput() {
                @Override
                public void beginOpen(BatchOpen open) {
                }

                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public void close() {
                }

                @Override
                public DriverSource newDriverSource(int driver) {
                    return new DriverSource() {
                        @Override
                        public void beginOpen(BatchOpen open) {
                        }

                        @Override
                        public boolean claimNext(int phase, int maxRows) {
                            return false;
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public @Nullable BatchView next() {
                            return null;
                        }

                        @Override
                        public @Nullable Throwable release(@Nullable Throwable failure) {
                            return failure;
                        }
                    };
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    return failure;
                }

                @Override
                public long reportedSize() {
                    return -1;
                }

                @Override
                public void stop() {
                }
            };
            final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
            stages.add(new ObjList<>());
            stages.add(new ObjList<>());
            final SegmentRows segRows = new SegmentRows(emptyInput, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
            final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
            final BatchLease lease = new BatchLease(segment.getDriverForTesting(0), 1);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    segment.beginOpen(open);
                    open.finish();
                }
                final SegmentDelivery gather = BatchTestHooks.newGatherForStandaloneScheduler(isOrdered, 2, 8, segRows);
                final CountDownLatch inDrain = new CountDownLatch(1);
                final CountDownLatch allowDrain = new CountDownLatch(1);
                final AtomicInteger freeCount = new AtomicInteger();
                final BufferOwner blockingOwner = new BufferOwner() {
                    @Override
                    public @Nullable Throwable free(@Nullable Throwable failure) {
                        freeCount.incrementAndGet();
                        inDrain.countDown();
                        awaitLatch(allowDrain, "allowDrain ordered=" + isOrdered);
                        return failure;
                    }

                    @Override
                    public long getCapacity() {
                        return 64;
                    }

                    @Override
                    public @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }
                };
                blockingOwner.acquire();
                BatchTestHooks.setLeaseOrdinal(lease, 0);
                lease.getView().setRowCount(1);
                lease.getStorageOwners().add(blockingOwner);
                blockingOwner.retain();
                CairoException.rethrowCleanupFailure(blockingOwner.release(null));

                final int published = gather.publish(lease);
                if (published != SegmentDelivery.PUBLISH_ACCEPTED_HEAD && published != SegmentDelivery.PUBLISH_ACCEPTED) {
                    throw new AssertionError("expected publish accepted, got " + published);
                }

                final AtomicReference<Throwable> t1Err = new AtomicReference<>();
                final AtomicReference<Throwable> t2Err = new AtomicReference<>();
                final AtomicBoolean isReleaseReturned = new AtomicBoolean();
                final Thread t1 = new Thread(() -> {
                    try {
                        gather.stop();
                    } catch (Throwable th) {
                        t1Err.compareAndSet(null, th);
                    }
                }, "gather-stop-" + isOrdered);
                final Thread t2 = new Thread(() -> {
                    try {
                        CairoException.rethrowCleanupFailure(gather.release(null));
                        isReleaseReturned.set(true);
                    } catch (Throwable th) {
                        t2Err.compareAndSet(null, th);
                    }
                }, "gather-release-" + isOrdered);
                t1.start();
                awaitLatch(inDrain, "inDrain ordered=" + isOrdered);
                t2.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (t2.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                if (isReleaseReturned.get()) {
                    throw new AssertionError("gather.release() returned before concurrent stop() drain completed [ordered=" + isOrdered + ']');
                }
                allowDrain.countDown();
                t1.join(20_000);
                t2.join(20_000);
                rethrowIfPresent(t1Err.get());
                rethrowIfPresent(t2Err.get());
                if (!isReleaseReturned.get()) {
                    throw new AssertionError("gather.release() did not complete [ordered=" + isOrdered + ']');
                }
                if (freeCount.get() != 1) {
                    throw new AssertionError("expected owner freed exactly once, got " + freeCount.get());
                }
                final BatchLease back = BatchTestHooks.takeFreeLease(segment.getDriverForTesting(0));
                if (back != lease) {
                    throw new AssertionError("expected lease returned to driver 0 [ordered=" + isOrdered + ']');
                }
                CairoException.rethrowCleanupFailure(segment.release(null));
            } finally {
                lease.close();
                segment.close();
            }
        }
    }

    /**
     * Verifies that {@code GuardedSource} returns {@code null} from {@code getFrameScan()},
     * {@code SCAN_DIRECTION_OTHER} when branches disagree on direction (or shared direction when they agree), and
     * conservative {@code filtered && unfiltered} from {@code retainsNativePages()} before open.
     */
    public static void verifyGuardedSourceMetadata() {
        final BatchSource fwdRetaining = new BatchSource() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public void close() {
            }

            @Override
            public int getScanDirection() {
                return RecordCursorFactory.SCAN_DIRECTION_FORWARD;
            }

            @Override
            public @Nullable BatchView next() {
                return null;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public boolean retainsNativePages() {
                return true;
            }
        };
        final BatchSource bwdNonRetaining = new BatchSource() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public void close() {
            }

            @Override
            public int getScanDirection() {
                return RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
            }

            @Override
            public @Nullable BatchView next() {
                return null;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public boolean retainsNativePages() {
                return false;
            }
        };
        final BatchSource mixed = BatchTestHooks.newGuardedSource(fwdRetaining, bwdNonRetaining);
        if (mixed.getFrameScan() != null) {
            throw new AssertionError("GuardedSource.getFrameScan() must return null");
        }
        if (mixed.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_OTHER) {
            throw new AssertionError("expected SCAN_DIRECTION_OTHER for disagreeing branches, got " + mixed.getScanDirection());
        }
        if (mixed.retainsNativePages()) {
            throw new AssertionError("expected conservative retainsNativePages() == false before open");
        }
        final BatchSource same = BatchTestHooks.newGuardedSource(fwdRetaining, fwdRetaining);
        if (same.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
            throw new AssertionError("expected SCAN_DIRECTION_FORWARD for matching branches, got " + same.getScanDirection());
        }
        if (!same.retainsNativePages()) {
            throw new AssertionError("expected retainsNativePages() == true when both branches retain");
        }
    }

    /**
     * Verifies that a {@link DriverSegment} reading from {@link HandedOutInput} without preparations still emits
     * {@link LateRows} registered at step -1 (such as {@code StreamGroups}'s final bucket) on every execution.
     */
    public static void verifyHandedOutInputStreamGroupByWithoutPreparations(
            CairoConfiguration configuration,
            SqlExecutionContext context
    ) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("v", ColumnType.LONG));

        final HandedOutRows handed = new HandedOutRows();

        final SegmentInput producerInput = new SegmentInput() {
            private boolean isConsumed;

            @Override
            public void beginOpen(BatchOpen open) {
                isConsumed = false;
            }

            @Override
            public long calculateSize() {
                return 2;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private final BatchView view = new BatchView(1, 4);
                    private boolean isSent;

                    @Override
                    public void beginOpen(BatchOpen open) {
                        view.open(open.getExecutionContext().getMemoryTracker());
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (isConsumed) {
                            return false;
                        }
                        isConsumed = true;
                        isSent = false;
                        return true;
                    }

                    @Override
                    public void close() {
                        Misc.free(view);
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (isSent) {
                            return null;
                        }
                        isSent = true;
                        final ColumnBuffer buf = view.getBuffer(0, ColumnType.LONG);
                        buf.clear();
                        buf.appendLong(10L);
                        buf.appendLong(20L);
                        buf.publish(view.getColumn(0), null);
                        view.setRowCount(2);
                        return view;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return view.release(failure);
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return 2;
            }

            @Override
            public void stop() {
            }
        };

        final ObjList<ObjList<BatchOperator>> producerStages = new ObjList<>(1);
        final ObjList<BatchOperator> pDriver0 = new ObjList<>(1);
        pDriver0.add(BatchTestHooks.newHandOut(handed, 0, 1));
        producerStages.add(pDriver0);
        final SegmentRows producerRows = new SegmentRows(
                producerInput,
                producerStages,
                BatchTestHooks.chainTraitsOf(pDriver0, pDriver0.size()),
                new SegmentSpec(),
                null
        );
        final DriverSegment producer = new DriverSegment(
                configuration,
                producerRows,
                meta,
                BatchDelivery.ordered("handed producer"),
                false
        );
        handed.setSegment(producer);

        final long[] heldSum = new long[1];
        final BatchOperator accumulatingStage = new BatchOperator() {
            @Override
            public void beginOpen(SymbolTableSource upstream, long rowBound, BatchOpen open) {
            }

            @Override
            public void close() {
            }

            @Override
            public Progress execute(BatchView input, BatchView output) {
                final ColumnView col = input.getColumn(0);
                for (int i = 0, n = input.getRowCount(); i < n; i++) {
                    heldSum[0] += Unsafe.getLong(col.getDataAddress() + (long) i * Long.BYTES);
                }
                output.setRowCount(0);
                return Progress.NEED_INPUT;
            }

            @Override
            public Progress finish(BatchView output) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }

            @Override
            public int getColumnCount() {
                return 1;
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                throw new UnsupportedOperationException();
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }
        };

        final LateRows lastBucketLateRows = new LateRows() {
            @Override
            public Reader newReader(int driver) {
                return new Reader() {
                    private boolean isClaimed;
                    private boolean isEmitted;

                    @Override
                    public boolean claimNext() {
                        if (isClaimed) {
                            return false;
                        }
                        isClaimed = true;
                        isEmitted = false;
                        return true;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public int getEntryStage() {
                        return 1;
                    }

                    @Override
                    public boolean next(BatchView output) {
                        if (isEmitted) {
                            output.setRowCount(0);
                            return false;
                        }
                        isEmitted = true;
                        final ColumnBuffer buf = output.getBuffer(0, ColumnType.LONG);
                        buf.clear();
                        buf.appendLong(heldSum[0]);
                        buf.publish(output.getColumn(0), null);
                        output.setRowCount(1);
                        return true;
                    }

                    @Override
                    public void open(BatchOpen open) {
                        isClaimed = false;
                        isEmitted = false;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public void open(SqlExecutionContext executionContext) {
            }
        };

        final IntList colIndexes = new IntList(1);
        colIndexes.add(0);
        final HandedOutInput consumerInput = new HandedOutInput(handed, meta, colIndexes);
        final ObjList<ObjList<BatchOperator>> consumerStages = new ObjList<>(1);
        final ObjList<BatchOperator> cDriver0 = new ObjList<>(1);
        cDriver0.add(accumulatingStage);
        consumerStages.add(cDriver0);
        final SegmentSpec consumerSpec = new SegmentSpec();
        consumerSpec.addLateRows(lastBucketLateRows, 1, -1);
        final SegmentRows consumerRows = new SegmentRows(
                consumerInput,
                consumerStages,
                BatchTestHooks.chainTraitsOf(cDriver0, cDriver0.size()),
                consumerSpec,
                null
        );
        try (DriverSegment consumer = new DriverSegment(
                configuration,
                consumerRows,
                meta,
                BatchDelivery.ordered("handed consumer"),
                false
        )) {
            if (BatchTestHooks.hasPreparations(consumer)) {
                throw new AssertionError("expected consumer segment to have zero preparations");
            }
            for (int run = 0; run < 2; run++) {
                heldSum[0] = 0;
                final BatchOpen open = new BatchOpen(context);
                try {
                    consumer.beginOpen(open);
                    open.finish();
                    long emittedRows = 0;
                    long emittedSum = 0;
                    BatchView batch;
                    while ((batch = consumer.next()) != null) {
                        final ColumnView col = batch.getColumn(0);
                        for (int i = 0, n = batch.getRowCount(); i < n; i++) {
                            emittedRows++;
                            emittedSum += Unsafe.getLong(col.getDataAddress() + (long) i * Long.BYTES);
                        }
                    }
                    if (emittedRows != 1 || emittedSum != 30L) {
                        throw new AssertionError("HandedOutInput dropped final LateRows(step=-1) bucket on run " + run
                                + ": rows=" + emittedRows + ", sum=" + emittedSum);
                    }
                } finally {
                    CairoException.rethrowCleanupFailure(consumer.release(Misc.freeBestEffort(null, open)));
                }
            }
        }
    }

    /**
     * Verifies {@link HeldWork} LIFO release order, reference-identity deduplication, and cleanup error folding.
     */
    public static void verifyHeldWorkLifo() {
        final HeldWork held = new HeldWork();
        final IntList releasedOrder = new IntList();
        final HeldWork.Held item1 = failure -> {
            releasedOrder.add(1);
            return failure;
        };
        final HeldWork.Held item2 = failure -> {
            releasedOrder.add(2);
            throw new RuntimeException("cleanup-boom");
        };
        final HeldWork.Held item3 = failure -> {
            releasedOrder.add(3);
            return failure;
        };
        final HeldWork prev = BatchTestHooks.enterHeldWork(held);
        try {
            HeldWork.hold(item1);
            HeldWork.hold(item2);
            HeldWork.hold(item2); // duplicate ignored by identity, preserves order
            HeldWork.hold(item3);
            if (!BatchTestHooks.hasHeldWork(held)) {
                throw new AssertionError("expected held items");
            }
        } finally {
            BatchTestHooks.enterHeldWork(prev);
        }
        final Throwable folded = BatchTestHooks.letGoHeldWork(held, null);
        if (folded == null || !"cleanup-boom".equals(folded.getMessage())) {
            throw new AssertionError("expected cleanup-boom, got " + folded);
        }
        if (BatchTestHooks.hasHeldWork(held)) {
            throw new AssertionError("expected held to be empty after letGo");
        }
        if (releasedOrder.size() != 3 || releasedOrder.getQuick(0) != 3
                || releasedOrder.getQuick(1) != 2 || releasedOrder.getQuick(2) != 1) {
            throw new AssertionError("expected LIFO order [3, 2, 1], got " + releasedOrder);
        }
    }

    /**
     * Verifies that calling {@link MemoryTurns#open()} for a late holder while an active holder is inside an
     * OOM-serialized exclusive step does not reset {@code isShort} or {@code stepCount} and does not deadlock.
     */
    public static void verifyMemoryTurnsConcurrentOpenNoReset(SqlExecutionContext context) throws Exception {
        final MemoryTurns turns = new MemoryTurns();
        final MemoryTurns.Holder h0 = new MemoryTurns.Holder() {
            @Override
            public boolean freeMemory(boolean isEnded) {
                return true;
            }

            @Override
            public int getMorsel() {
                return 0;
            }
        };
        final MemoryTurns.Holder h1 = new MemoryTurns.Holder() {
            @Override
            public boolean freeMemory(boolean isEnded) {
                return true;
            }

            @Override
            public int getMorsel() {
                return 1;
            }
        };
        turns.add(h0);
        turns.add(h1);

        final ProgressWait w0 = turns.newWait();
        final ProgressWait w1 = turns.newWait();
        w0.of(context);
        w1.of(context);
        try {
            turns.open();
            turns.begin(h0, w0);
            turns.end(h0, true);
            final boolean isAlone0 = turns.begin(h0, w0);
            if (!isAlone0) {
                throw new AssertionError("expected holder 0 to run exclusively after OOM");
            }

            final CountDownLatch h1Opened = new CountDownLatch(1);
            final CountDownLatch h1Entered = new CountDownLatch(1);
            final AtomicBoolean isH1SawAlone = new AtomicBoolean();
            final AtomicReference<Throwable> workerError = new AtomicReference<>();

            final Thread lateDriver = new Thread(() -> {
                try {
                    turns.open();
                    h1Opened.countDown();
                    final boolean isAlone1 = turns.begin(h1, w1);
                    isH1SawAlone.set(isAlone1);
                    h1Entered.countDown();
                    turns.end(h1, false);
                    turns.release();
                } catch (Throwable th) {
                    workerError.set(th);
                    h1Opened.countDown();
                    h1Entered.countDown();
                }
            }, "memory-turns-late-driver");
            lateDriver.start();

            if (!h1Opened.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("late driver did not call turns.open()");
            }
            turns.end(h0, false);
            turns.release();

            if (!h1Entered.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("late driver deadlocked waiting for MemoryTurns");
            }
            lateDriver.join(10_000);
            if (workerError.get() != null) {
                throw new AssertionError("late driver failed", workerError.get());
            }
            if (!isH1SawAlone.get()) {
                throw new AssertionError("late turns.open() clobbered isShort; holder 1 did not observe serialized mode");
            }

            turns.open();
            final boolean isNextAlone = turns.begin(h0, w0);
            turns.end(h0, false);
            turns.release();
            if (isNextAlone) {
                throw new AssertionError("MemoryTurns did not reset isShort after all holders released");
            }
        } finally {
            w0.close();
            w1.close();
        }
    }

    /**
     * Verifies {@code MorselScheduler} cache-line padding layout, 1/4 window hysteresis, bounded waking,
     * {@code !canClaimAhead} single-head waking, {@code endInput()} wakeups, and fast-path claim failure handling.
     */
    public static void verifyMorselSchedulerBoundedWindowWakeupsAndFastPathFailure(
            CairoEngine engine,
            SqlExecutionContext context
    ) throws Exception {
        final long[] offsets = BatchTestHooks.morselSchedulerFieldOffsets();
        final long endOffset = offsets[0];
        final long hasInputEndedOffset = offsets[1];
        final long isClaimingOffset = offsets[2];
        final long pendingClaimOffset = offsets[3];
        final long nextOffset = offsets[4];
        if (endOffset < 128L || hasInputEndedOffset < 128L) {
            throw new AssertionError(
                    "read-mostly fields share header cache line [endOffset=" + endOffset
                            + ", hasInputEndedOffset=" + hasInputEndedOffset + ']'
            );
        }
        if (isClaimingOffset - endOffset < 128L || isClaimingOffset - hasInputEndedOffset < 128L
                || pendingClaimOffset - endOffset < 128L || pendingClaimOffset - hasInputEndedOffset < 128L) {
            throw new AssertionError(
                    "claim-hot fields share read-mostly cache line [endOffset=" + endOffset
                            + ", hasInputEndedOffset=" + hasInputEndedOffset
                            + ", isClaimingOffset=" + isClaimingOffset
                            + ", pendingClaimOffset=" + pendingClaimOffset + ']'
            );
        }
        if (nextOffset - isClaimingOffset < 128L || nextOffset - pendingClaimOffset < 128L) {
            throw new AssertionError(
                    "scheduler fields share claim-hot cache line [isClaimingOffset=" + isClaimingOffset
                            + ", pendingClaimOffset=" + pendingClaimOffset
                            + ", nextOffset=" + nextOffset + ']'
            );
        }

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        final int driverCount = 8;
        final AtomicInteger remainingMorsels = new AtomicInteger(100);
        final AtomicBoolean isFastClaim = new AtomicBoolean(true);
        final AtomicInteger failOnClaim = new AtomicInteger(-1);
        final AtomicInteger claimCounter = new AtomicInteger();
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean canClaimAtOnce(int phase) {
                        return isFastClaim.get();
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        final int call = claimCounter.getAndIncrement();
                        if (failOnClaim.get() == call) {
                            throw CairoException.nonCritical().put("fast claim boom");
                        }
                        return remainingMorsels.getAndDecrement() > 0;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        return null;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            stages.add(new ObjList<>());
        }
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            BatchTestHooks.unbindSegment(segment);
            final AtomicBoolean canClaimAhead = new AtomicBoolean(true);
            final AtomicInteger claimWindow = new AtomicInteger(16);
            final SegmentDelivery delivery = BatchTestHooks.newHeadlessDelivery(
                    segment, canClaimAhead::get, claimWindow::get, driverCount
            );
            final ObjList<BatchDriver> drivers = new ObjList<>(driverCount);
            for (int i = 0; i < driverCount; i++) {
                drivers.add(segment.getDriverForTesting(i));
            }

            // Part A: 1/4 window hysteresis + bounded waking + wokenNext anti-storm.
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            for (int i = 0; i < driverCount; i++) {
                BatchTestHooks.renewDriverTask(drivers.getQuick(i));
                BatchTestHooks.wakeDriverIfParked(segment, i);
            }
            for (int m = 0; m < 16; m++) {
                final int ord = BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
                if (ord != m) {
                    throw new AssertionError("expected ordinal " + m + ", got " + ord);
                }
            }
            for (int i = 0; i < driverCount; i++) {
                final int outcome = BatchTestHooks.claimDriverMorsel(segment, i, 2048);
                if (!BatchTestHooks.isClaimWaitOutcome(outcome) || BatchTestHooks.isDriverTaskBusy(segment, i)) {
                    throw new AssertionError("expected driver " + i + " parked in windowWaiters");
                }
            }
            for (int c = 1; c <= 3; c++) {
                wakeups.clear();
                BatchTestHooks.resumeSchedulerClaims(segment, c, wakeups);
                if (wakeups.size() != 0) {
                    throw new AssertionError("expected 0 wakeups below 1/4 window [consumed=" + c + ", woke=" + wakeups.size() + ']');
                }
            }
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 4, wakeups);
            if (wakeups.size() != 4) {
                throw new AssertionError("expected 4 wakeups at 1/4 window, got " + wakeups.size());
            }
            for (int i = 0; i < 4; i++) {
                if (wakeups.getQuick(i) != drivers.getQuick(i)) {
                    throw new AssertionError("expected FIFO wakeup order at index " + i);
                }
            }
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 4, wakeups);
            BatchTestHooks.resumeSchedulerClaims(segment, 5, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("wokenNext failed to suppress duplicate wakeups, got " + wakeups.size());
            }
            canClaimAhead.set(false);
            BatchTestHooks.wakeDriverWithoutLaunch(segment, 0);
            if (!BatchTestHooks.isClaimWaitOutcome(BatchTestHooks.claimDriverMorsel(segment, 0, 2048))) {
                throw new AssertionError("expected re-parked driver 0 to wait when !canClaimAhead");
            }
            canClaimAhead.set(true);
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 7, wakeups);
            if (wakeups.size() != 4) {
                throw new AssertionError("expected 4 wakeups after park() decremented wokenNext, got " + wakeups.size());
            }
            wakeups.clear();
            BatchTestHooks.completeScheduler(segment, 8, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("complete() must respect wokenNext and 1/4 window hysteresis, got " + wakeups.size());
            }
            wakeups.clear();
            BatchTestHooks.completeScheduler(segment, 11, wakeups);
            if (wakeups.size() != 1 || wakeups.getQuick(0) != drivers.getQuick(0)) {
                throw new AssertionError("expected complete(11) to wake remaining re-parked driver 0, got " + wakeups.size());
            }

            // Part B: !canClaimAhead() wakes at most 1 driver when consumer catches up to next.
            canClaimAhead.set(false);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                BatchTestHooks.renewDriverTask(drivers.getQuick(i));
                BatchTestHooks.wakeDriverIfParked(segment, i);
            }
            if (BatchTestHooks.claimDriverMorsel(segment, 0, 2048) != 0) {
                throw new AssertionError("expected head ordinal 0");
            }
            for (int i = 0; i < 4; i++) {
                if (!BatchTestHooks.isClaimWaitOutcome(BatchTestHooks.claimDriverMorsel(segment, i, 2048))) {
                    throw new AssertionError("expected driver " + i + " parked while !canClaimAhead");
                }
            }
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 0, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("expected 0 wakeups before head consumed");
            }
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 1, wakeups);
            if (wakeups.size() != 1 || wakeups.getQuick(0) != drivers.getQuick(0)) {
                throw new AssertionError("expected exactly 1 head wakeup when !canClaimAhead, got " + wakeups.size());
            }
            wakeups.clear();
            BatchTestHooks.resumeSchedulerClaims(segment, 1, wakeups);
            if (wakeups.size() != 0) {
                throw new AssertionError("expected 0 duplicate head wakeups before driver 0 claims");
            }

            // Part C: endInput() wakes all parked windowWaiters immediately regardless of window fill.
            canClaimAhead.set(true);
            claimWindow.set(1);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                BatchTestHooks.renewDriverTask(drivers.getQuick(i));
                BatchTestHooks.wakeDriverIfParked(segment, i);
            }
            if (BatchTestHooks.claimDriverMorsel(segment, 0, 2048) != 0) {
                throw new AssertionError("expected ordinal 0");
            }
            for (int i = 1; i < 4; i++) {
                if (!BatchTestHooks.isClaimWaitOutcome(BatchTestHooks.claimDriverMorsel(segment, i, 2048))) {
                    throw new AssertionError("expected driver " + i + " parked in windowWaiters");
                }
            }
            BatchTestHooks.endSchedulerInput(segment);
            for (int i = 1; i < 4; i++) {
                if (!BatchTestHooks.isDriverTaskBusy(segment, i)) {
                    throw new AssertionError("endInput() must wake parked windowWaiter " + i);
                }
            }

            // Part D (C3): fast-path claim exception records failure, sets end=next, wakes all waiters, and respects endInput(ordinal).
            claimWindow.set(1);
            remainingMorsels.set(10);
            isFastClaim.set(true);
            claimCounter.set(0);
            failOnClaim.set(1);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            for (int i = 0; i < 4; i++) {
                BatchTestHooks.renewDriverTask(drivers.getQuick(i));
                BatchTestHooks.wakeDriverIfParked(segment, i);
            }
            if (BatchTestHooks.claimDriverMorsel(segment, 0, 2048) != 0) {
                throw new AssertionError("expected ordinal 0 before fast-path failure");
            }
            for (int i = 1; i < 4; i++) {
                if (!BatchTestHooks.isClaimWaitOutcome(BatchTestHooks.claimDriverMorsel(segment, i, 2048))) {
                    throw new AssertionError("expected driver " + i + " parked while window=1 full");
                }
            }
            BatchTestHooks.resumeSchedulerClaims(segment, 1, wakeups);
            if (wakeups.size() != 1) {
                throw new AssertionError("expected 1 wakeup for window=1, got " + wakeups.size());
            }
            final int failOutcome = BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            if (!BatchTestHooks.isClaimExhaustedOutcome(failOutcome)) {
                throw new AssertionError("expected EXHAUSTED on fast-path failure, got " + failOutcome);
            }
            if (BatchTestHooks.schedulerEnd(segment) != 1) {
                throw new AssertionError("expected end=1 after fast-path failure at ordinal 1, got " + BatchTestHooks.schedulerEnd(segment));
            }
            if (BatchTestHooks.schedulerFailedMorsel(segment) != 1) {
                throw new AssertionError("expected failedMorsel=1, got " + BatchTestHooks.schedulerFailedMorsel(segment));
            }
            for (int i = 2; i < 4; i++) {
                if (!BatchTestHooks.isDriverTaskBusy(segment, i)) {
                    throw new AssertionError("fast-path claim failure must wake remaining windowWaiter " + i);
                }
            }
            boolean hasThrown = false;
            try {
                BatchTestHooks.schedulerThrowIfFailed(segment);
            } catch (CairoException e) {
                hasThrown = e.getFlyweightMessage().toString().contains("fast claim boom");
            }
            if (!hasThrown) {
                throw new AssertionError("expected fast claim boom from throwIfFailed()");
            }
            BatchTestHooks.endSchedulerInput(segment, 1);
            if (BatchTestHooks.schedulerFailedMorsel(segment) != -1) {
                throw new AssertionError("endInput(1) must clear failure recorded at ordinal 1");
            }
        } finally {
            CairoException.rethrowCleanupFailure(segment.release(null));
            Misc.free(segment);
        }
    }

    /**
     * Verifies that {@code MorselScheduler.complete(int, ObjList)} drains {@code claimWaiters} when empty-head
     * retirement unblocks the claim window while {@code !isClaiming}, and that {@code claimOnce()} wakes a waiting
     * claimer across {@code PHASE_ENDED} onto an open next phase.
     */
    public static void verifyMorselSchedulerCompleteAndPhaseEndedClaimWakeups(CairoEngine engine, SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final AtomicReference<CountDownLatch> inClaimRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releaseClaimRef = new AtomicReference<>();
        final AtomicReference<CountDownLatch> inPhase1Ref = new AtomicReference<>();
        final AtomicReference<CountDownLatch> releasePhase1Ref = new AtomicReference<>();
        final AtomicBoolean isBlockClaim = new AtomicBoolean();
        final AtomicBoolean isBlockPhase1 = new AtomicBoolean();
        final AtomicInteger phase0Morsels = new AtomicInteger();
        final AtomicInteger phase1Morsels = new AtomicInteger();
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public int getPhaseCount() {
                return 2;
            }

            @Override
            public boolean needsPreparation(int phase) {
                return false;
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (isBlockClaim.compareAndSet(true, false)) {
                            inClaimRef.get().countDown();
                            awaitLatch(releaseClaimRef.get(), "releaseClaim");
                        }
                        if (phase == 0) {
                            return phase0Morsels.getAndDecrement() > 0;
                        }
                        if (phase == 1 && isBlockPhase1.compareAndSet(true, false)) {
                            inPhase1Ref.get().countDown();
                            awaitLatch(releasePhase1Ref.get(), "releasePhase1");
                        }
                        return phase == 1 && phase1Morsels.getAndDecrement() > 0;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        return null;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
        stages.add(new ObjList<>());
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            BatchTestHooks.unbindSegment(segment);
            final SegmentDelivery windowOneDelivery = BatchTestHooks.newHeadlessDelivery(segment, () -> true, () -> 1, 2);
            final BatchDriver d0 = segment.getDriverForTesting(0);
            final BatchDriver d1 = segment.getDriverForTesting(1);

            // Case 1: complete(consumed, wakeups) must drain claimWaiters stranded when window filled during claim.
            {
                final CountDownLatch inClaim = new CountDownLatch(1);
                final CountDownLatch releaseClaim = new CountDownLatch(1);
                inClaimRef.set(inClaim);
                releaseClaimRef.set(releaseClaim);
                phase0Morsels.set(2);
                phase1Morsels.set(0);
                isBlockClaim.set(true);
                BatchTestHooks.resetSegmentScheduler(segment, windowOneDelivery, segRows);
                BatchTestHooks.openSchedulerPhases(segment, 2, wakeups);
                wakeups.clear();
                BatchTestHooks.renewDriverTask(d0);
                BatchTestHooks.renewDriverTask(d1);
                BatchTestHooks.wakeDriverIfParked(segment, 1);
                final AtomicInteger d0Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicReference<Throwable> tErr = new AtomicReference<>();
                final Thread holder = new Thread(() -> {
                    try {
                        d0Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 0, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-complete-holder");
                final Thread waiter = new Thread(() -> {
                    try {
                        awaitLatch(inClaim, "inClaim");
                        d1Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 1, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-complete-waiter");
                holder.start();
                waiter.start();
                waiter.join(20_000);
                if (waiter.isAlive() || !BatchTestHooks.isClaimWaitOutcome(d1Outcome.get()) || BatchTestHooks.isDriverTaskBusy(segment, 1)) {
                    releaseClaim.countDown();
                    throw new AssertionError("expected d1 parked in claimWaiters [outcome=" + d1Outcome.get()
                            + ", busy=" + BatchTestHooks.isDriverTaskBusy(segment, 1) + ']');
                }
                releaseClaim.countDown();
                holder.join(20_000);
                rethrowIfPresent(tErr.get());
                if (d0Outcome.get() != 0) {
                    throw new AssertionError("expected d0 to claim ordinal 0, got " + d0Outcome.get());
                }
                if (BatchTestHooks.isDriverTaskBusy(segment, 1)) {
                    throw new AssertionError("expected d1 still parked while window is full");
                }
                wakeups.clear();
                BatchTestHooks.completeScheduler(segment, 1, wakeups);
                if (wakeups.size() != 1 || wakeups.getQuick(0) != d1) {
                    throw new AssertionError("expected complete(1, wakeups) to drain claimWaiter d1, got size=" + wakeups.size());
                }
                BatchTestHooks.wakeDriver(d1);
                if (!BatchTestHooks.isDriverTaskBusy(segment, 1) || BatchTestHooks.claimDriverMorsel(segment, 1, 2048) != 1) {
                    throw new AssertionError("expected woken d1 to claim ordinal 1");
                }
            }

            // Case 2: PHASE_ENDED into an open next phase must wake a parked claimWaiter before the holder claims phase 1.
            {
                final CountDownLatch inClaim = new CountDownLatch(1);
                final CountDownLatch releaseClaim = new CountDownLatch(1);
                final CountDownLatch inPhase1 = new CountDownLatch(1);
                final CountDownLatch releasePhase1 = new CountDownLatch(1);
                inClaimRef.set(inClaim);
                releaseClaimRef.set(releaseClaim);
                inPhase1Ref.set(inPhase1);
                releasePhase1Ref.set(releasePhase1);
                phase0Morsels.set(0);
                phase1Morsels.set(2);
                isBlockClaim.set(true);
                isBlockPhase1.set(true);
                final SegmentDelivery openWindowDelivery = BatchTestHooks.newReadyGatherForSegment(segment, false, 2);
                BatchTestHooks.resetSegmentScheduler(segment, openWindowDelivery, segRows);
                BatchTestHooks.openSchedulerPhases(segment, 2, wakeups);
                wakeups.clear();
                BatchTestHooks.renewDriverTask(d0);
                BatchTestHooks.renewDriverTask(d1);
                BatchTestHooks.wakeDriverIfParked(segment, 1);
                final AtomicInteger d0Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
                final AtomicReference<Throwable> tErr = new AtomicReference<>();
                final Thread holder = new Thread(() -> {
                    try {
                        d0Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 0, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-phase-ended-holder");
                final Thread waiter = new Thread(() -> {
                    try {
                        awaitLatch(inClaim, "inClaim");
                        d1Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 1, 2048));
                    } catch (Throwable th) {
                        tErr.compareAndSet(null, th);
                    }
                }, "scheduler-phase-ended-waiter");
                holder.start();
                waiter.start();
                waiter.join(20_000);
                if (waiter.isAlive() || !BatchTestHooks.isClaimWaitOutcome(d1Outcome.get()) || BatchTestHooks.isDriverTaskBusy(segment, 1)) {
                    releaseClaim.countDown();
                    releasePhase1.countDown();
                    throw new AssertionError("expected d1 parked in claimWaiters [outcome=" + d1Outcome.get()
                            + ", busy=" + BatchTestHooks.isDriverTaskBusy(segment, 1) + ']');
                }
                releaseClaim.countDown();
                awaitLatch(inPhase1, "inPhase1");
                final boolean isWokenBeforePhase1Claim = BatchTestHooks.isDriverTaskBusy(segment, 1);
                releasePhase1.countDown();
                holder.join(20_000);
                rethrowIfPresent(tErr.get());
                if (!isWokenBeforePhase1Claim) {
                    throw new AssertionError("expected claimWaiter d1 to be woken on PHASE_ENDED before phase 1 claim completed");
                }
                if (d0Outcome.get() != 0) {
                    throw new AssertionError("expected d0 to cross PHASE_ENDED and claim ordinal 0, got " + d0Outcome.get());
                }
                if (BatchTestHooks.claimDriverMorsel(segment, 1, 2048) != 1) {
                    throw new AssertionError("expected woken d1 to claim ordinal 1 in phase 1");
                }
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            segment.close();
        }
    }

    /**
     * Verifies that {@code MorselScheduler.openPhases} and {@code MorselScheduler.stop} never widen {@code end}
     * past {@code fail()} or {@code endInput(int)}, and {@code claimWaiters} / {@code windowWaiters} wake on
     * {@code endInput()}, {@code fail()}, and phase exhaustion.
     */
    public static void verifyMorselSchedulerMonotonicityAndWakeups(CairoEngine engine, SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final CountDownLatch inClaim = new CountDownLatch(1);
        final CountDownLatch releaseClaim = new CountDownLatch(1);
        final AtomicBoolean isBlockClaim = new AtomicBoolean();
        final AtomicBoolean isFailOnNextClaim = new AtomicBoolean();
        final AtomicInteger remainingMorsels = new AtomicInteger(4);
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public int getPhaseCount() {
                return 2;
            }

            @Override
            public boolean needsPreparation(int phase) {
                return phase == 1;
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (isBlockClaim.compareAndSet(true, false)) {
                            inClaim.countDown();
                            awaitLatch(releaseClaim, "releaseClaim");
                        }
                        if (isFailOnNextClaim.get()) {
                            return false;
                        }
                        return phase == 0 && remainingMorsels.getAndDecrement() > 0;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        return null;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
        stages.add(new ObjList<>());
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final ObjList<BatchDriver> wakeups = new ObjList<>();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                open.finish();
            }
            BatchTestHooks.unbindSegment(segment);
            final SegmentDelivery delivery = BatchTestHooks.newReadyGatherForSegment(segment, false, 2);
            final BatchDriver d0 = segment.getDriverForTesting(0);
            final BatchDriver d1 = segment.getDriverForTesting(1);
            BatchTestHooks.renewDriverTask(d0);
            BatchTestHooks.renewDriverTask(d1);

            // C7a: fail() shrinks end to ordinal+1; openPhases() and stop() must never widen end back to next.
            remainingMorsels.set(4);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            final int m0 = BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            final int m1 = BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            final int m2 = BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            if (m0 != 0 || m1 != 1 || m2 != 2) {
                throw new AssertionError("unexpected morsels: " + m0 + ',' + m1 + ',' + m2);
            }
            BatchTestHooks.failScheduler(segment, 1, new RuntimeException("morsel-1-error"));
            if (BatchTestHooks.schedulerEnd(segment) != 2) {
                throw new AssertionError("expected end=2 after fail(1), got " + BatchTestHooks.schedulerEnd(segment));
            }
            BatchTestHooks.openSchedulerPhases(segment, BatchTestHooks.schedulerPhase(segment), wakeups);
            if (BatchTestHooks.schedulerEnd(segment) != 2) {
                throw new AssertionError("openPhases widened end past fail(): " + BatchTestHooks.schedulerEnd(segment));
            }
            BatchTestHooks.stopScheduler(segment);
            if (BatchTestHooks.schedulerEnd(segment) != 2) {
                throw new AssertionError("stop() widened end past fail(): " + BatchTestHooks.schedulerEnd(segment));
            }

            // C7b: endInput(1) shrinks end to 1; openPhases() must never widen end back to next=3.
            remainingMorsels.set(4);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
            BatchTestHooks.endSchedulerInput(segment, 1);
            if (BatchTestHooks.schedulerEnd(segment) != 1) {
                throw new AssertionError("expected end=1 after endInput(1), got " + BatchTestHooks.schedulerEnd(segment));
            }
            BatchTestHooks.openSchedulerPhases(segment, BatchTestHooks.schedulerPhase(segment), wakeups);
            if (BatchTestHooks.schedulerEnd(segment) != 1 || BatchTestHooks.schedulerNeedsMorsel(segment, 1)) {
                throw new AssertionError("openPhases widened end past endInput(1): " + BatchTestHooks.schedulerEnd(segment));
            }

            // Verify claimWaiters park while d0 holds claim and wake when d0 exhausts phase or endInput() runs.
            remainingMorsels.set(0);
            isFailOnNextClaim.set(true);
            isBlockClaim.set(true);
            BatchTestHooks.resetSegmentScheduler(segment, delivery, segRows);
            BatchTestHooks.openSchedulerPhases(segment, 1, wakeups);
            wakeups.clear();
            BatchTestHooks.renewDriverTask(d0);
            BatchTestHooks.renewDriverTask(d1);
            BatchTestHooks.wakeDriverIfParked(segment, 1);
            final AtomicInteger d1Outcome = new AtomicInteger(Integer.MIN_VALUE);
            final AtomicReference<Throwable> tErr = new AtomicReference<>();
            final Thread holder = new Thread(() -> {
                try {
                    BatchTestHooks.claimDriverMorsel(segment, 0, 2048);
                } catch (Throwable th) {
                    tErr.compareAndSet(null, th);
                }
            }, "scheduler-claim-holder");
            final Thread waiter = new Thread(() -> {
                try {
                    awaitLatch(inClaim, "inClaim");
                    d1Outcome.set(BatchTestHooks.claimDriverMorsel(segment, 1, 2048));
                } catch (Throwable th) {
                    tErr.compareAndSet(null, th);
                }
            }, "scheduler-claim-waiter");
            holder.start();
            waiter.start();
            waiter.join(20_000);
            if (waiter.isAlive()) {
                releaseClaim.countDown();
                throw new AssertionError("waiter did not park cleanly");
            }
            if (!BatchTestHooks.isClaimWaitOutcome(d1Outcome.get())) {
                releaseClaim.countDown();
                throw new AssertionError("expected d1 to park with WAIT, got " + d1Outcome.get());
            }
            if (BatchTestHooks.isDriverTaskBusy(segment, 1)) {
                releaseClaim.countDown();
                throw new AssertionError("expected d1 task to be IDLE while parked");
            }
            BatchTestHooks.endSchedulerInput(segment);
            releaseClaim.countDown();
            holder.join(20_000);
            rethrowIfPresent(tErr.get());
            if (!BatchTestHooks.isDriverTaskBusy(segment, 1)) {
                throw new AssertionError("claimWaiter d1 was not woken on exhaustion/endInput");
            }
            if (!BatchTestHooks.isClaimExhaustedOutcome(BatchTestHooks.claimDriverMorsel(segment, 1, 2048))) {
                throw new AssertionError("expected EXHAUSTED after wakeup");
            }
            CairoException.rethrowCleanupFailure(segment.release(null));
        } finally {
            segment.close();
        }
    }

    /**
     * Verifies that a single-driver {@code ReadyGather} parked via {@code BatchDriver.parkPublishedKeepingPages()}
     * under a query memory limit evicts its held decode pages and re-parks cleanly when a second segment registers
     * later and calls {@link QueryBudget#evictParkedPages()}.
     */
    public static void verifyReadyGatherEvictsParkedPagesForLaterSegment(CairoEngine engine, SqlExecutionContext context) throws Exception {
        verifyReadyGatherEvictionCase(engine, context, true, false, false);
        verifyReadyGatherEvictionCase(engine, context, false, false, false);
        verifyReadyGatherEvictionCase(engine, context, false, true, false);
        verifyReadyGatherEvictionCase(engine, context, false, false, true);
    }

    /**
     * Verifies that {@code SharedRows.finish} while {@code isProducing} defers {@code leaveProducer()} and
     * {@code releaseRowsOnce()} to {@code endProducing()} while stopping the producer immediately for the last reader,
     * {@code SharedInput.stop} synchronizes through {@code SharedRows.stopIfIncomplete}, and unopened guarded readers
     * do not leak {@code unfinishedReaders}.
     */
    public static void verifySharedRowsFinishWhileProducingAndStopRace(SqlExecutionContext context) throws Exception {
        // Case A: sole reader finishes while producing -> producer.stop() runs immediately; releaseRows runs once in endProducing().
        {
            final CountDownLatch inProduce = new CountDownLatch(1);
            final CountDownLatch allowProduceEnd = new CountDownLatch(1);
            final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> {
                inProduce.countDown();
                awaitLatch(allowProduceEnd, "allowProduceEnd");
            });
            final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    r1.beginOpen(open);
                    open.finish();
                }
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread producerThread = new Thread(() -> {
                    try {
                        r1.complete();
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    }
                }, "shared-rows-sole");
                producerThread.start();
                awaitLatch(inProduce, "inProduce");
                CairoException.rethrowCleanupFailure(rows.finish(r1, null));
                if (rows.getProducerStopCount() != 1) {
                    throw new AssertionError("expected immediate producer stop, got " + rows.getProducerStopCount());
                }
                if (rows.getReleaseRowsCount() != 0) {
                    throw new AssertionError("releaseRows ran while isProducing was true");
                }
                allowProduceEnd.countDown();
                producerThread.join(20_000);
                rethrowIfPresent(failure.get());
                if (rows.getReleaseRowsCount() != 1) {
                    throw new AssertionError("expected releaseRows once after endProducing, got " + rows.getReleaseRowsCount());
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
                if (rows.getReleaseRowsCount() != 1) {
                    throw new AssertionError("releaseRows ran twice after release");
                }
            } finally {
                r1.close();
            }
        }

        // Case B: r1 finishes while producing and fails/pends while r2 waits -> r2 takes over and completes cleanly.
        {
            final CountDownLatch inProduce = new CountDownLatch(1);
            final CountDownLatch r1Finished = new CountDownLatch(1);
            final AtomicInteger attempts = new AtomicInteger();
            final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> {
                if (attempts.getAndIncrement() == 0) {
                    inProduce.countDown();
                    awaitLatch(r1Finished, "r1Finished");
                    throw QueryPendingException.INSTANCE;
                }
            });
            final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
            final BatchTestHooks.SharedReaderHandle r2 = rows.newReader();
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    r1.beginOpen(open);
                    r2.beginOpen(open);
                    open.finish();
                }
                final AtomicReference<Throwable> r1Err = new AtomicReference<>();
                final AtomicReference<Throwable> r2Err = new AtomicReference<>();
                final Thread t1 = new Thread(() -> {
                    try {
                        r1.complete();
                    } catch (QueryPendingException ignored) {
                        // expected
                    } catch (Throwable th) {
                        r1Err.compareAndSet(null, th);
                    }
                }, "shared-rows-handoff-1");
                final Thread t2 = new Thread(() -> {
                    try {
                        r2.complete();
                    } catch (Throwable th) {
                        r2Err.compareAndSet(null, th);
                    }
                }, "shared-rows-handoff-2");
                t1.start();
                awaitLatch(inProduce, "inProduce handoff");
                t2.start();
                CairoException.rethrowCleanupFailure(rows.finish(r1, null));
                if (rows.getProducerStopCount() != 0) {
                    throw new AssertionError("producer stopped while r2 still unfinished");
                }
                r1Finished.countDown();
                t1.join(20_000);
                t2.join(20_000);
                rethrowIfPresent(r1Err.get());
                rethrowIfPresent(r2Err.get());
                if (attempts.get() != 2 || !r2.isComplete()) {
                    throw new AssertionError("r2 did not take over production [attempts=" + attempts.get() + ']');
                }
                if (rows.getReleaseRowsCount() != 0) {
                    throw new AssertionError("rows released while r2 still reads");
                }
                r2.stop();
                if (rows.getReleaseRowsCount() != 0) {
                    throw new AssertionError("stopIfIncomplete released rows for completed reader");
                }
                r2.finishRead();
                if (rows.getReleaseRowsCount() != 1) {
                    throw new AssertionError("expected releaseRows once after r2 finished, got " + rows.getReleaseRowsCount());
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
                CairoException.rethrowCleanupFailure(r2.release(null));
            } finally {
                r1.close();
                r2.close();
            }
        }

        // Case C: 3 readers registered, only 1 opens (GuardedInput unchosen branches) -> release happens on that 1 reader.
        {
            final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> {
            });
            final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
            final BatchTestHooks.SharedReaderHandle r2 = rows.newReader();
            final BatchTestHooks.SharedReaderHandle r3 = rows.newReader();
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    r1.beginOpen(open);
                    open.finish();
                }
                r1.complete();
                r1.finishRead();
                if (rows.getReleaseRowsCount() != 1) {
                    throw new AssertionError("unopened guarded readers leaked unfinishedReaders [releaseRows=" + rows.getReleaseRowsCount() + ']');
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
            } finally {
                r1.close();
                r2.close();
                r3.close();
            }
        }

        // Case D: r2 waits while r1 produces; r1 completes and finishes; r2 completes and then stops before finishRead().
        for (int iter = 0; iter < 50; iter++) {
            final CyclicBarrier barrier = new CyclicBarrier(2);
            final CountDownLatch inProduce = new CountDownLatch(1);
            final CountDownLatch allowProduceEnd = new CountDownLatch(1);
            final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> {
                inProduce.countDown();
                awaitLatch(allowProduceEnd, "allowProduceEnd caseD");
            });
            final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
            final BatchTestHooks.SharedReaderHandle r2 = rows.newReader();
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    r1.beginOpen(open);
                    r2.beginOpen(open);
                    open.finish();
                }
                final AtomicReference<Throwable> err1 = new AtomicReference<>();
                final AtomicReference<Throwable> err2 = new AtomicReference<>();
                final Thread t1 = new Thread(() -> {
                    try {
                        r1.complete();
                    } catch (Throwable th) {
                        err1.compareAndSet(null, th);
                    }
                }, "shared-rows-caseD-1");
                final Thread t2 = new Thread(() -> {
                    try {
                        barrier.await(20, TimeUnit.SECONDS);
                        r2.complete();
                    } catch (Throwable th) {
                        err2.compareAndSet(null, th);
                    }
                }, "shared-rows-caseD-2");
                t1.start();
                t2.start();
                awaitLatch(inProduce, "inProduce caseD");
                barrier.await(20, TimeUnit.SECONDS);
                allowProduceEnd.countDown();
                t1.join(20_000);
                t2.join(20_000);
                rethrowIfPresent(err1.get());
                rethrowIfPresent(err2.get());
                if (!r1.isComplete() || !r2.isComplete()) {
                    throw new AssertionError("reader missed markComplete [iter=" + iter
                            + ", r1=" + r1.isComplete() + ", r2=" + r2.isComplete() + ']');
                }
                r1.finishRead();
                if (rows.getReleaseRowsCount() != 0) {
                    throw new AssertionError("rows released while r2 still reads");
                }
                r2.stop();
                if (rows.getReleaseRowsCount() != 0) {
                    throw new AssertionError("stopIfIncomplete released rows while r2 was reading [iter=" + iter + ']');
                }
                r2.finishRead();
                if (rows.getReleaseRowsCount() != 1) {
                    throw new AssertionError("expected releaseRows once after r2 finished, got " + rows.getReleaseRowsCount());
                }
                CairoException.rethrowCleanupFailure(r1.release(null));
                CairoException.rethrowCleanupFailure(r2.release(null));
            } finally {
                r1.close();
                r2.close();
            }
        }
    }

    /**
     * Verifies that {@code SharedRows.beginProducing} waits while {@code isLettingGo} is true instead of returning
     * {@code BEGIN_COMPLETE} prematurely while nested held resources are still releasing outside the monitor.
     */
    public static void verifySharedRowsLettingGoWaits(SqlExecutionContext context) throws Exception {
        final CountDownLatch inLetGo = new CountDownLatch(1);
        final CountDownLatch allowLetGo = new CountDownLatch(1);
        final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> HeldWork.hold(failure -> {
            inLetGo.countDown();
            awaitLatch(allowLetGo, "allowLetGo");
            return failure;
        }));
        final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
        final BatchTestHooks.SharedReaderHandle r2 = rows.newReader();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                r1.beginOpen(open);
                r2.beginOpen(open);
                open.finish();
            }
            final AtomicReference<Throwable> err1 = new AtomicReference<>();
            final AtomicReference<Throwable> err2 = new AtomicReference<>();
            final AtomicBoolean isR2Returned = new AtomicBoolean();
            final Thread t1 = new Thread(() -> {
                try {
                    r1.complete();
                } catch (Throwable th) {
                    err1.compareAndSet(null, th);
                }
            }, "shared-rows-letgo-1");
            final Thread t2 = new Thread(() -> {
                try {
                    r2.complete();
                    isR2Returned.set(true);
                } catch (Throwable th) {
                    err2.compareAndSet(null, th);
                }
            }, "shared-rows-letgo-2");
            t1.start();
            try {
                awaitLatch(inLetGo, "inLetGo");
                t2.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (t2.getState() != Thread.State.WAITING && t2.getState() != Thread.State.TIMED_WAITING
                        && !isR2Returned.get() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                if (isR2Returned.get()) {
                    throw new AssertionError("r2 observed BEGIN_COMPLETE while t1 was still in isLettingGo");
                }
            } finally {
                allowLetGo.countDown();
                t1.join(20_000);
                t2.join(20_000);
            }
            if (t1.isAlive() || t2.isAlive()) {
                throw new AssertionError("shared-rows-letgo helper threads hung");
            }
            rethrowIfPresent(err1.get());
            rethrowIfPresent(err2.get());
            if (!isR2Returned.get() || !r1.isComplete() || !r2.isComplete()) {
                throw new AssertionError("r2 did not complete cleanly after isLettingGo ended");
            }
            r1.finishRead();
            r2.finishRead();
            CairoException.rethrowCleanupFailure(r1.release(null));
            CairoException.rethrowCleanupFailure(r2.release(null));
        } finally {
            r1.close();
            r2.close();
        }
    }

    /**
     * Verifies that {@code SharedRows.finish} and {@code SharedRows.stopIfIncomplete} always invoke
     * {@code getProducer().stop()} outside the {@code SharedRows} monitor, both while producing and while idle.
     */
    public static void verifySharedRowsStopsProducerOutsideMonitor(SqlExecutionContext context) {
        for (int mode = 0; mode < 4; mode++) {
            final boolean isWhileProducing = (mode & 1) != 0;
            final boolean isUseFinish = (mode & 2) != 0;
            final ObjList<BatchTestHooks.SharedReaderHandle> readerHolder = new ObjList<>(1);
            final AtomicReference<BatchTestHooks.SharedRowsHarness> rowsRef = new AtomicReference<>();
            final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(() -> {
                if (isWhileProducing) {
                    if (isUseFinish) {
                        CairoException.rethrowCleanupFailure(rowsRef.get().finish(readerHolder.getQuick(0), null));
                    } else {
                        rowsRef.get().stopIfIncomplete(readerHolder.getQuick(0));
                    }
                }
            });
            rowsRef.set(rows);
            final BatchTestHooks.SharedReaderHandle reader = rows.newReader();
            readerHolder.add(reader);
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    reader.beginOpen(open);
                    open.finish();
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                if (isWhileProducing) {
                    rows.completeWithWait(reader, context);
                } else if (isUseFinish) {
                    CairoException.rethrowCleanupFailure(rows.finish(reader, null));
                } else {
                    rows.stopIfIncomplete(reader);
                }
                if (rows.getProducerStopCount() != 1) {
                    throw new AssertionError("expected producer.stop() called once [mode=" + mode + ", calls=" + rows.getProducerStopCount() + ']');
                }
                if (rows.hasProducerHeldMonitor()) {
                    throw new AssertionError("producer.stop() was called while holding SharedRows monitor [mode=" + mode + ']');
                }
            } finally {
                reader.close();
            }
        }
    }

    /**
     * Verifies that when a {@code SharedRows} producer suspends on {@link WaitWalFunction} under a stopped outer
     * segment's supplemental cancellation signal, yielding the producer closes the saved wait via {@link HeldWork}
     * so a surviving reader resumes cleanly without throwing a spurious {@code CairoException.queryCancelled()}.
     */
    public static void verifySharedRowsYieldReleasesWaitWal(
            SqlExecutionContext context,
            CharSequence walTableName,
            Runnable drainWal
    ) throws Exception {
        final ObjList<Function> args = new ObjList<>(1);
        args.add(new StrConstant(walTableName));
        final IntList argPositions = new IntList(1);
        argPositions.add(0);
        final WaitWalFunction waitWal = (WaitWalFunction) new WaitWalTableFunctionFactory().newInstance(
                0, args, argPositions, context.getCairoEngine().getConfiguration(), context
        );
        final WaitWalFunction.Target target = new WaitWalFunction.Target();
        waitWal.enableSavedWait(target);
        waitWal.init(null, context);

        final BatchTestHooks.SharedRowsHarness rows = BatchTestHooks.newSharedRowsHarness(waitWal::getBool);
        final BatchTestHooks.SharedReaderHandle r1 = rows.newReader();
        final BatchTestHooks.SharedReaderHandle r2 = rows.newReader();
        final AtomicReference<TaskWait> captured = new AtomicReference<>();
        final TaskWait.Sink sink = captured::set;
        final FiberCancellationSignal segmentAStop = new FiberCancellationSignal();
        final long segmentAGen = segmentAStop.reopen();
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                r1.beginOpen(open);
                r2.beginOpen(open);
                open.finish();
            }

            final TaskWait.Scope waitScope = TaskWait.scope();
            final TaskWait.Sink prevSink = waitScope.enter(sink);
            SuspensionScope.enterSupplementalCancellationSignal(segmentAStop, segmentAGen);
            boolean hasSuspendedR1 = false;
            try {
                r1.complete();
            } catch (QueryPendingException pending) {
                hasSuspendedR1 = true;
            } finally {
                SuspensionScope.enterSupplementalCancellationSignal(null, 0);
                waitScope.enter(prevSink);
            }
            if (!hasSuspendedR1 || captured.get() == null) {
                throw new AssertionError("expected r1 to suspend on WaitWalFunction");
            }

            segmentAStop.cancel();
            captured.set(null);
            r1.stop();

            final TaskWait.Sink prevSink2 = waitScope.enter(sink);
            boolean hasSuspendedR2 = false;
            try {
                r2.complete();
            } catch (QueryPendingException pending) {
                hasSuspendedR2 = true;
            } finally {
                waitScope.enter(prevSink2);
            }
            if (!hasSuspendedR2 || captured.get() == null) {
                throw new AssertionError("expected r2 to re-suspend cleanly on WaitWalFunction after r1 yielded");
            }

            drainWal.run();
            captured.set(null);
            final TaskWait.Sink prevSink3 = waitScope.enter(sink);
            try {
                r2.complete();
            } finally {
                waitScope.enter(prevSink3);
            }
            if (!r2.isComplete()) {
                throw new AssertionError("expected r2 to complete after WAL drain");
            }
            r2.finishRead();
            CairoException.rethrowCleanupFailure(r1.release(null));
            CairoException.rethrowCleanupFailure(r2.release(null));
        } finally {
            r1.close();
            r2.close();
            waitWal.close();
        }
    }

    /**
     * Verifies that a worker driver task yielding on morsel completion signals owner progress and stays READY.
     */
    public static void verifyWorkerDriverYieldSignalsOwner(
            CairoEngine engine,
            SqlExecutionContext context,
            AtomicLong clockTicks
    ) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger morselsRemaining = new AtomicInteger(3);
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return -1;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private boolean isClaimed;

                    @Override
                    public void beginOpen(BatchOpen open) {
                    }

                    @Override
                    public boolean canClaimAtOnce(int phase) {
                        return true;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        if (morselsRemaining.getAndDecrement() > 0) {
                            isClaimed = true;
                            return true;
                        }
                        return false;
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (isClaimed) {
                            isClaimed = false;
                            clockTicks.addAndGet(BatchTestHooks.sliceNanos() + 1L);
                        }
                        return null;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return failure;
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return -1;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(2);
        stages.add(new ObjList<>());
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final BatchTestHooks hooks = engine.getBatchTestHooks();
        hooks.setSmallDataShared(true);
        boolean isOpen = false;
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                isOpen = true;
                open.finish();
            }
            BatchTestHooks.openSegmentPhases(segment);
            BatchTestHooks.runSegmentOnOwner(segment);
            final BatchDriver workerDriver = segment.getDriverForTesting(1);
            BatchTestHooks.renewDriverTask(workerDriver);
            BatchTestHooks.wakeDriverWithoutLaunch(segment, 1);
            final long versionBefore = BatchTestHooks.getProgressVersion(segment);
            if (!BatchTestHooks.tryRunDriverTask(segment, 1, false)) {
                throw new AssertionError("expected worker driver task to run");
            }
            final long versionAfter = BatchTestHooks.getProgressVersion(segment);
            if (versionAfter - versionBefore < 2L) {
                throw new AssertionError(
                        "expected worker driver YIELDED to signal owner progress [before="
                                + versionBefore + ", after=" + versionAfter + ']'
                );
            }
            if (!BatchTestHooks.isDriverTaskBusy(segment, 1) || BatchTestHooks.isDriverTaskEnded(segment, 1)) {
                throw new AssertionError("expected yielded worker driver to stay READY");
            }
        } finally {
            hooks.setSmallDataShared(false);
            if (isOpen) {
                segment.stop();
                CairoException.rethrowCleanupFailure(segment.release(null));
            }
            Misc.free(segment);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String name) {
        try {
            if (!latch.await(20, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for " + name);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static long readLong(ColumnView column, int row) {
        return Unsafe.getLong(column.getDataAddress() + (column.physicalRow(row) << 3));
    }

    private static void rethrowIfPresent(@Nullable Throwable th) throws Exception {
        if (th instanceof Exception e) {
            throw e;
        }
        if (th instanceof Error e) {
            throw e;
        }
        if (th != null) {
            throw new RuntimeException(th);
        }
    }

    private static void verifyReadyGatherEvictionCase(
            CairoEngine engine,
            SqlExecutionContext context,
            boolean isWorkerDispatched,
            boolean isPreWokenToReady,
            boolean isDelayedAbaEviction
    ) throws Exception {
        final long limitBytes = 4L * 1024 * 1024;
        final long pageBytes = 1_500_000L;
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger batchesProduced = new AtomicInteger();
        final AtomicInteger claimedMorsels = new AtomicInteger();
        final CountDownLatch parkedLatch = new CountDownLatch(1);
        final CountDownLatch segBWoken = new CountDownLatch(1);
        final SegmentInput input = new SegmentInput() {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public long calculateSize() {
                return isWorkerDispatched ? -1 : 4;
            }

            @Override
            public void close() {
            }

            @Override
            public DriverSource newDriverSource(int driver) {
                return new DriverSource() {
                    private final BatchView view = new BatchView(1, 1);
                    private int batchInMorsel;
                    private boolean isWindowPending;
                    private int morsel = -1;

                    @Override
                    public void beginOpen(BatchOpen open) {
                        view.open(open.getExecutionContext().getMemoryTracker());
                        morsel = -1;
                        batchInMorsel = 0;
                        isWindowPending = false;
                    }

                    @Override
                    public boolean claimNext(int phase, int maxRows) {
                        final int next = claimedMorsels.getAndIncrement();
                        if (next >= 2) {
                            return false;
                        }
                        morsel = next;
                        batchInMorsel = 0;
                        isWindowPending = true;
                        return true;
                    }

                    @Override
                    public void close() {
                        Misc.free(view);
                    }

                    @Override
                    public int getBatchRows() {
                        return 1;
                    }

                    @Override
                    public void limitWindow(int rows) {
                    }

                    @Override
                    public boolean looksUpFrames() {
                        return !isWorkerDispatched;
                    }

                    @Override
                    public @Nullable BatchView next() {
                        if (batchInMorsel >= 2) {
                            return null;
                        }
                        isWindowPending = false;
                        final ColumnBuffer col = view.getBuffer(0, ColumnType.LONG);
                        col.clear();
                        col.appendLong((long) morsel * 10 + batchInMorsel);
                        col.publish(view.getColumn(0), null);
                        view.getColumn(0).markLasting();
                        view.setRowCount(1);
                        batchInMorsel++;
                        batchesProduced.incrementAndGet();
                        return view;
                    }

                    @Override
                    public long pendingPageBytes(int windowRows) {
                        return pageBytes;
                    }

                    @Override
                    public int pendingWindowRows() {
                        return isWindowPending ? 1 : 0;
                    }

                    @Override
                    public @Nullable Throwable release(@Nullable Throwable failure) {
                        return view.release(failure);
                    }
                };
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long reportedSize() {
                return isWorkerDispatched ? -1 : 4;
            }

            @Override
            public void stop() {
            }
        };
        final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
        stages.add(new ObjList<>());
        final SegmentRows segRows = new SegmentRows(input, stages, BatchTestHooks.emptyChainTraits(), new SegmentSpec(), null);
        final DriverSegment segment = new DriverSegment(engine.getConfiguration(), segRows, metadata, BatchDelivery.RESULT, false);
        final MemoryTracker prevTracker = context.getMemoryTracker();
        final TestLimitedTracker tracker = new TestLimitedTracker(limitBytes);
        final BatchTestHooks hooks = engine.getBatchTestHooks();
        final QueryBudget.Handle segBHandle = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
        final QueryBudget.CapacityWaiter segBWaiter = new QueryBudget.CapacityWaiter() {
            @Override
            public boolean isWaitingForDecodePages() {
                return segBWoken.getCount() > 0;
            }

            @Override
            public boolean onCapacityReleased() {
                if (tracker.getBudget().availableDecodePageBytes(true) >= pageBytes) {
                    segBWoken.countDown();
                    return false;
                }
                return true;
            }
        };
        boolean isSegBRegistered = false;
        boolean isSegBHeld = false;
        boolean isSegmentOpen = false;
        context.setMemoryTracker(tracker);
        hooks.setSmallDataShared(isWorkerDispatched);
        hooks.setGatherWaitObserver(count -> {
            if (count > 0) {
                parkedLatch.countDown();
            }
        });
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                segment.beginOpen(open);
                isSegmentOpen = true;
                open.finish();
            }
            if (BatchTestHooks.isSegmentAlone(segment)) {
                throw new AssertionError("expected ReadyGather task path, not alone open [isWorkerDispatched=" + isWorkerDispatched + ']');
            }
            if (BatchTestHooks.hasSegmentWorkers(segment) != isWorkerDispatched) {
                throw new AssertionError("unexpected segment.hasWorkers() [expected=" + isWorkerDispatched
                        + ", actual=" + BatchTestHooks.hasSegmentWorkers(segment) + ']');
            }
            final BatchView first = segment.next();
            if (first == null || first.getRowCount() != 1) {
                throw new AssertionError("expected first batch of 1 row");
            }
            final long[] drained = new long[4];
            int count = 0;
            drained[count++] = readLong(first.getColumn(0), 0);
            awaitLatch(parkedLatch, "segment A parked in ReadyGather holding decode pages");
            final QueryBudget budget = tracker.getBudget();
            if (budget.getDecodePageBytes() != pageBytes) {
                throw new AssertionError("expected segment A to keep decode pages while alone [expected=" + pageBytes
                        + ", actual=" + budget.getDecodePageBytes() + ']');
            }
            if (batchesProduced.get() != 1) {
                throw new AssertionError("expected segment A to park after 1 batch [produced=" + batchesProduced.get() + ']');
            }
            if (isDelayedAbaEviction) {
                BatchTestHooks.evictDriverInPlace(segment, 0);
                if (budget.getDecodePageBytes() != 0) {
                    throw new AssertionError("expected 0 decode page bytes after delayed ABA eviction [actual=" + budget.getDecodePageBytes() + ']');
                }
                if (batchesProduced.get() != 1) {
                    throw new AssertionError("expected segment A to stay parked at leaseLimit=1 after delayed ABA eviction [produced=" + batchesProduced.get() + ']');
                }
            } else {
                if (isPreWokenToReady) {
                    if (!BatchTestHooks.wakeDriverIfParked(segment, 0)) {
                        throw new AssertionError("expected owner-only driver task to wake from parked state to READY");
                    }
                }
                budget.register(segBHandle);
                isSegBRegistered = true;
                if (budget.reserveDecodePages(segBHandle, pageBytes, false, true, true, segBWaiter)) {
                    throw new AssertionError("expected segment B decode reservation to block while segment A holds pages");
                }
                budget.evictParkedPages();
                awaitLatch(segBWoken, "ReadyGather.evictParkedPages() wakes segment A to release pages for segment B");
                if (budget.getDecodePageBytes() != 0) {
                    throw new AssertionError("expected 0 decode page bytes after eviction [actual=" + budget.getDecodePageBytes() + ']');
                }
                if (!budget.reserveDecodePages(segBHandle, pageBytes, false, true, true, null)) {
                    throw new AssertionError("expected segment B decode reservation to succeed after eviction");
                }
                isSegBHeld = true;
                if (batchesProduced.get() != 1) {
                    throw new AssertionError("expected segment A to stay parked at leaseLimit=1 [produced=" + batchesProduced.get() + ']');
                }
                if (budget.releaseDecodePages(segBHandle, pageBytes)) {
                    budget.wakeCapacityWaiters();
                }
                isSegBHeld = false;
                budget.unregister(segBHandle);
                isSegBRegistered = false;
            }

            BatchView batch;
            while ((batch = segment.next()) != null) {
                for (int r = 0, n = batch.getRowCount(); r < n; r++) {
                    if (count >= drained.length) {
                        throw new AssertionError("unexpected extra rows beyond 4");
                    }
                    drained[count++] = readLong(batch.getColumn(0), r);
                }
            }
            if (count != 4 || drained[0] != 0 || drained[1] != 1 || drained[2] != 10 || drained[3] != 11) {
                throw new AssertionError("unexpected drained rows: count=" + count + ", values=["
                        + drained[0] + ',' + drained[1] + ',' + drained[2] + ',' + drained[3] + ']');
            }
        } finally {
            hooks.setGatherWaitObserver(null);
            hooks.setSmallDataShared(false);
            Throwable cleanup = null;
            if (isSegBHeld) {
                try {
                    if (tracker.getBudget().releaseDecodePages(segBHandle, pageBytes)) {
                        tracker.getBudget().wakeCapacityWaiters();
                    }
                } catch (Throwable th) {
                    cleanup = Misc.foldCleanupFailure(cleanup, th);
                }
            }
            if (isSegBRegistered) {
                try {
                    tracker.getBudget().cancelCapacityWait(segBWaiter);
                    tracker.getBudget().unregister(segBHandle);
                } catch (Throwable th) {
                    cleanup = Misc.foldCleanupFailure(cleanup, th);
                }
            }
            if (isSegmentOpen) {
                segment.stop();
                cleanup = segment.release(cleanup);
            }
            Misc.free(segment);
            tracker.getBudget().reset();
            context.setMemoryTracker(prevTracker);
            Misc.free(tracker);
            CairoException.rethrowCleanupFailure(cleanup);
        }
    }

    private static void walkSourceForSerialJoinSides(BatchSource source, AtomicBoolean isFoundSerialSides) {
        if (source instanceof BatchPipeline pipeline) {
            walkSourceForSerialJoinSides(BatchTestHooks.pipelineSource(pipeline), isFoundSerialSides);
        } else if (source instanceof DriverSegment segment) {
            final SegmentInput input = BatchTestHooks.segmentInput(segment);
            if (BatchTestHooks.isFanOutInput(input)) {
                throw new AssertionError("unexpected FanOutInput in 1-driver BuildSide.SMALLER plan");
            }
            if (JoinTestHooks.isJoinSidesInput(input)) {
                throw new AssertionError("unexpected JoinSides in 1-driver BuildSide.SMALLER plan");
            }
        } else if (JoinTestHooks.isSerialJoinSidesSource(source)) {
            isFoundSerialSides.set(true);
        }
    }

    private static final class TestLimitedTracker extends MemoryTracker {
        private TestLimitedTracker(long limit) {
            Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
        }

        @Override
        public void close() {
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        @Override
        public long getQueryId() {
            return 1L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.QUERY;
        }
    }

    private static final class TestPinnedOwner extends BufferOwner implements ExecutionMemory.Kept {
        private static final long ALLOC_BYTES = 4096;
        private final ExecutionMemory memory;
        private long address;
        private ExecutionMemory.PinnedMemory pinned;
        private MemoryTracker tracker;

        private TestPinnedOwner(ExecutionMemory memory, MemoryTracker tracker) {
            this.memory = memory;
            this.tracker = tracker;
            this.address = memory.calloc(ALLOC_BYTES);
            acquire();
        }

        @Override
        public void destroy() {
            if (address != 0) {
                address = memory.free(address, ALLOC_BYTES);
                memory.remove(this);
            }
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            final ExecutionMemory.PinnedMemory p = pinned;
            pinned = null;
            try {
                if (address != 0) {
                    if (p != null) {
                        address = p.free(address, ALLOC_BYTES);
                    } else {
                        address = memory.free(address, ALLOC_BYTES);
                    }
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            } finally {
                if (p != null) {
                    try {
                        p.release();
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
                tracker = null;
            }
            return failure;
        }

        @Override
        public long getCapacity() {
            return ALLOC_BYTES;
        }

        @Override
        public @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }

        @Override
        public boolean isPinned() {
            return !isUnreferenced();
        }

        @Override
        public boolean leave(ExecutionMemory.PinnedMemory pinned) {
            if (isUnreferenced()) {
                return false;
            }
            pinned.retain();
            this.pinned = pinned;
            return true;
        }

        @Override
        public void renew() {
        }
    }

    private static final class TestResourceGroupTracker extends MemoryTracker {
        private boolean isOwnerReleased;
        private boolean isResourceClosed;
        private int references = 1;

        private TestResourceGroupTracker(long groupBlock, long processBlock) {
            configureResourceMemory(groupBlock, processBlock);
        }

        @Override
        public synchronized void close() {
            if (!isOwnerReleased) {
                isOwnerReleased = true;
                releaseRef();
            }
        }

        @Override
        public long getQueryId() {
            return 42L;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.QUERY;
        }

        @Override
        public synchronized void releaseRetained() {
            if (references <= (isOwnerReleased ? 0 : 1)) {
                throw new IllegalStateException("no retained reference");
            }
            releaseRef();
        }

        @Override
        public synchronized boolean tryRetain() {
            if (references == 0) {
                return false;
            }
            references++;
            return true;
        }

        private synchronized void forceDestroy() {
            if (!isResourceClosed) {
                try {
                    closeResourceMemory();
                } finally {
                    clearResourceMemory();
                    isResourceClosed = true;
                }
            }
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        private synchronized boolean isResourceClosed() {
            return isResourceClosed;
        }

        private void releaseRef() {
            if (--references == 0) {
                try {
                    closeResourceMemory();
                } finally {
                    clearResourceMemory();
                    isResourceClosed = true;
                }
            }
        }
    }
}
